use std::future::{pending, poll_fn};
use std::ops::ControlFlow;
use std::pin::pin;
use std::task::Poll;
use std::time::Duration;

use bytes::Bytes;
use pyo3::pybacked::PyBackedStr;
use tokio::sync::mpsc::error::TryRecvError;
use tokio::sync::watch;
use tokio::time::{Instant as TokioInstant, sleep_until};

use crate::bridge::{
    PayloadBytes, WEBSOCKET_OUTBOUND_QUEUE_CAPACITY, WebSocketInboundMessage,
    WebSocketInboundTrySendError, WebSocketOutboundEvent,
};
use crate::config::WebSocketKeepAlive;
use crate::error::{ErrorExt as _, FailureDomain, H2CornError, WebSocketError};
use crate::http::types::BytesStr;
use crate::runtime::{ShutdownKind, ShutdownState};
use crate::websocket::app::RunningWebSocketApp;
use crate::websocket::codec::{DecodedFrame, DecodedPeerClose, WebSocketCodec, encode_frame_into};
use crate::websocket::deflate::{
    PerMessageDeflateDisabled, PerMessageDeflateEnabled, PerMessageDeflateMode,
};
use crate::websocket::session::{
    AcceptedSessionConfig, AcceptedWebSocketState, AcceptedWebSocketTransport,
    EncodedWebSocketFrame, FrameFlushMode, TransportRead, shutdown_close_code,
};
use crate::websocket::{WebSocketCloseCode, close_code};

/// Frames coalesced into one vectored write before the session looks at
/// anything else. Matches the outbound channel capacity, so one full snapshot
/// still leaves in a single write.
const MAX_OUTBOUND_BATCH_FRAMES: usize = WEBSOCKET_OUTBOUND_QUEUE_CAPACITY;
/// Payload bytes coalesced into one batch, matching the HTTP/2 fair-write
/// quantum so a session cannot hold more outbound data than a stream may.
const MAX_OUTBOUND_BATCH_BYTES: usize = 64 * 1024;

/// Why a batch stopped: the queue ran dry, or the fairness quantum was reached
/// with work still waiting.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum OutboundBatchEnd {
    Drained,
    Capped,
}

pub(super) struct AcceptedSessionOutcome {
    pub(super) state: AcceptedWebSocketState,
    pub(super) rx_bytes: u64,
    pub(super) tx_bytes: u64,
    pub(super) result: Result<(), H2CornError>,
}

enum AcceptedOutboundEvent {
    SendText(PyBackedStr),
    SendBytes(PayloadBytes),
    Close {
        code: WebSocketCloseCode,
        reason: Option<PyBackedStr>,
    },
}

impl AcceptedOutboundEvent {
    fn payload_len(&self) -> usize {
        match self {
            Self::SendText(text) => text.len(),
            Self::SendBytes(bytes) => bytes.len(),
            // A close frame ends the batch anyway.
            Self::Close { .. } => 0,
        }
    }
}

/// Where the keepalive is in its cycle.
///
/// One ping is outstanding at a time, so at most one timer exists at a time.
/// Holding "when to ping next" and "when the pong is overdue" as two
/// independent instants let the next ping re-arm the deadline the previous one
/// was being judged by: with the interval shorter than the timeout — the
/// obvious reading of those two knobs — a peer that never answered was never
/// timed out, because the deadline moved forward with every ping.
enum PingPhase {
    /// Nothing outstanding; `None` means the next ping has no representable timer.
    Idle { next_ping: Option<TokioInstant> },
    /// A ping is outstanding; `None` means its timeout has no representable timer.
    AwaitingPong { deadline: Option<TokioInstant> },
}

/// Keepalive schedule for one accepted session. Constructed only when
/// `WebSocketKeepAlive` is configured, so interval-off cannot leave a
/// free-floating timeout behind.
struct PingState {
    phase: PingPhase,
    interval: Duration,
    timeout: Option<Duration>,
}

impl PingState {
    fn new(keep_alive: WebSocketKeepAlive, now: TokioInstant) -> Self {
        Self {
            phase: PingPhase::Idle {
                next_ping: now.checked_add(keep_alive.interval),
            },
            interval: keep_alive.interval,
            timeout: keep_alive.timeout,
        }
    }

    const fn ping_at(&self) -> Option<TokioInstant> {
        match self.phase {
            PingPhase::Idle { next_ping } => next_ping,
            PingPhase::AwaitingPong { .. } => None,
        }
    }

    const fn pong_at(&self) -> Option<TokioInstant> {
        match self.phase {
            PingPhase::AwaitingPong { deadline } => deadline,
            PingPhase::Idle { .. } => None,
        }
    }

    /// Without a timeout there is no way to tell an outstanding ping from an
    /// answered one, so the schedule simply continues.
    fn on_ping_sent(&mut self, now: TokioInstant) {
        self.phase = match self.timeout {
            Some(timeout) => PingPhase::AwaitingPong {
                deadline: now.checked_add(timeout),
            },
            None => PingPhase::Idle {
                next_ping: now.checked_add(self.interval),
            },
        };
    }

    /// Any pong answers the outstanding ping — h2corn's pings carry no payload
    /// to match against, and a peer that is talking is a peer that is alive.
    /// An unsolicited pong does not postpone the next keepalive.
    fn on_pong(&mut self, now: TokioInstant) {
        if matches!(self.phase, PingPhase::AwaitingPong { .. }) {
            self.phase = PingPhase::Idle {
                next_ping: now.checked_add(self.interval),
            };
        }
    }
}

/// The accepted-session driver: owns the codec, compression state, ping
/// schedule, close state, and byte counters for one websocket session, so
/// the event handlers are methods instead of free functions threading
/// borrow-bundle structs.
struct AcceptedSession<'a, T, M: PerMessageDeflateMode> {
    transport: &'a mut T,
    running_app: &'a mut RunningWebSocketApp,
    shutdown: watch::Receiver<ShutdownState>,
    codec: WebSocketCodec,
    inflater: M::Inflater,
    state: AcceptedWebSocketState,
    rx_bytes: u64,
    tx_bytes: u64,
    ping: Option<PingState>,
    /// One decoded message waits for byte capacity. While it does, the
    /// session retains transport input and does not decode past it: retaining
    /// more would turn the byte budget into an unbounded data queue, while
    /// discarding would violate ordered delivery. Local outbound, shutdown,
    /// and keepalive events remain independently selectable.
    pending_inbound: Option<WebSocketInboundMessage>,
}

impl<'a, T, M> AcceptedSession<'a, T, M>
where
    T: AcceptedWebSocketTransport,
    M: PerMessageDeflateMode,
{
    fn new(
        transport: &'a mut T,
        running_app: &'a mut RunningWebSocketApp,
        config: AcceptedSessionConfig,
    ) -> Self {
        let codec = transport.websocket_codec(config.max_message_size);
        Self {
            transport,
            running_app,
            shutdown: config.shutdown,
            codec,
            inflater: M::new_inflater(),
            state: AcceptedWebSocketState::default(),
            rx_bytes: 0,
            tx_bytes: 0,
            ping: config
                .keep_alive
                .map(|keep_alive| PingState::new(keep_alive, TokioInstant::now())),
            pending_inbound: None,
        }
    }

    async fn run(mut self) -> Result<AcceptedSessionOutcome, H2CornError> {
        // The handshake consumes the one inline event. If a channel receive
        // raced it, that already-dequeued event comes before every later one.
        if let Some(first) = self.running_app.deferred.take() {
            let first = parse_accepted_outbound_event(first)?;
            if let ControlFlow::Break(result) = self.process_outbound_batch(Some(first)).await? {
                return Ok(self.outcome(result));
            }
        }
        let result = loop {
            if let ControlFlow::Break(result) = self.drain_decoded_frames().await? {
                break result;
            }
            self.release_consumed_input();
            if let ControlFlow::Break(result) = self.wait_session_event().await? {
                break result;
            }
        };

        Ok(self.outcome(result))
    }

    fn outcome(self, result: Result<(), H2CornError>) -> AcceptedSessionOutcome {
        AcceptedSessionOutcome {
            state: self.state,
            rx_bytes: self.rx_bytes,
            tx_bytes: self.tx_bytes,
            result,
        }
    }

    async fn wait_session_event(
        &mut self,
    ) -> Result<ControlFlow<Result<(), H2CornError>>, H2CornError> {
        let next_ping = self.ping.as_ref().and_then(PingState::ping_at);
        let pong_deadline = self.ping.as_ref().and_then(PingState::pong_at);
        let ping_sleep = sleep_until_or_pending(next_ping);
        let pong_timeout = sleep_until_or_pending(pong_deadline);
        let pending_inbound_len = self
            .pending_inbound
            .as_ref()
            .map(WebSocketInboundMessage::len);
        // Only the backpressure case needs the sender, so only it pays the
        // refcount traffic; cloning unconditionally cost an atomic pair per
        // message for a branch that is normally not taken.
        let pending_waiter = pending_inbound_len.map(|len| (self.running_app.recv_tx.clone(), len));
        let pending_capacity = async move {
            match pending_waiter {
                Some((tx, len)) => tx.acquire_bytes(len).await,
                None => pending::<Result<_, ()>>().await,
            }
        };

        tokio::select! {
            biased;
            () = self.running_app.task.join_store(), if !self.running_app.task.is_joined() => {
                self.finish_after_app().await
            }
            () = ping_sleep, if next_ping.is_some() => {
                self.send_ping_and_arm_timeout().await?;
                Ok(ControlFlow::Continue(()))
            },
            () = pong_timeout, if pong_deadline.is_some() => {
                // A long inline write may have delayed processing of an
                // already-arrived Pong. Give ready input one bounded turn.
                if let ControlFlow::Break(result) = self.read_ready_input().await? {
                    return Ok(ControlFlow::Break(result));
                }
                if self.ping.as_ref().and_then(PingState::pong_at).is_none() {
                    return Ok(ControlFlow::Continue(()));
                }
                self.abort_for_ping_timeout();
                Ok(ControlFlow::Break(Ok(())))
            },
            changed = self.shutdown.changed() => {
                let shutdown_kind = changed.ok().and_then(|()| self.shutdown.borrow().kind());
                if let Some(kind) = shutdown_kind {
                    self.initiate_server_shutdown(kind)?;
                    Ok(ControlFlow::Break(Ok(())))
                } else {
                    Ok(ControlFlow::Continue(()))
                }
            },
            outbound_event = self.running_app.send_rx.recv() => {
                if let Some(outbound_event) = outbound_event {
                    let first = parse_accepted_outbound_event(outbound_event)?;
                    return match self.process_outbound_batch(Some(first)).await? {
                        ControlFlow::Break(result) => Ok(ControlFlow::Break(result)),
                        ControlFlow::Continue(OutboundBatchEnd::Drained)
                            if self.running_app.send_rx.is_empty() => Ok(ControlFlow::Continue(())),
                        ControlFlow::Continue(_) => self.read_ready_input().await,
                    };
                }
                // All senders are gone, which means the application is on its
                // way out — the same end as its task completing, reached by
                // whichever the select observed first.
                self.finish_after_app().await
            },
            permit = pending_capacity, if pending_inbound_len.is_some() => {
                let message = self.pending_inbound.take().expect("capacity wait requires a pending message");
                let frame_kind = message.frame_kind();
                self.running_app.recv_tx.send_reserved(message, permit.map_err(|()| {
                    WebSocketError::receive_channel_closed(frame_kind).into_error()
                })?).map_err(|_| {
                    WebSocketError::receive_channel_closed(frame_kind).into_error()
                })?;
                Ok(ControlFlow::Continue(()))
            }
            read = self.transport.read_into_codec(&mut self.codec), if pending_inbound_len.is_none() => {
                self.handle_transport_read(read?).await
            }
        }
    }

    /// One bounded input turn between busy output batches. A ready producer
    /// must not starve a returned byte permit, a peer Close or a Pong behind
    /// several reads. Never wait here or read past a backpressured message.
    async fn read_ready_input(
        &mut self,
    ) -> Result<ControlFlow<Result<(), H2CornError>>, H2CornError> {
        // A partial frame can span many segments without publishing any
        // messages. Sixteen ordinary 4 KiB H1 reads match a 64 KiB batch.
        const MAX_INPUT_STEPS: usize = 16;
        for _ in 0..MAX_INPUT_STEPS {
            if let Some(message) = self.pending_inbound.take() {
                self.queue_inbound(message)?;
                if self.pending_inbound.is_some() {
                    break;
                }
                if let ControlFlow::Break(result) =
                    self.handle_transport_read(TransportRead::Progress).await?
                {
                    return Ok(ControlFlow::Break(result));
                }
                continue;
            }
            let read = poll_fn(|cx| {
                let mut read = pin!(self.transport.read_into_codec(&mut self.codec));
                Poll::Ready(read.as_mut().poll(cx))
            })
            .await;
            let Poll::Ready(event) = read else { break };
            if let ControlFlow::Break(result) = self.handle_transport_read(event?).await? {
                return Ok(ControlFlow::Break(result));
            }
        }
        Ok(ControlFlow::Continue(()))
    }

    /// Drain the first event and ready channel messages. Flush once per batch.
    ///
    /// Bounded on both frames and payload bytes: every receive frees a
    /// channel slot the application can refill at once, so without a bound one
    /// batch could in principle grow while the producer keeps up, holding
    /// every encoded frame in memory and delaying reads, pings and shutdown.
    /// Whatever is left forms the next batch, matching the HTTP/2 fair-write
    /// quantum.
    async fn process_outbound_batch(
        &mut self,
        first: Option<AcceptedOutboundEvent>,
    ) -> Result<ControlFlow<Result<(), H2CornError>, OutboundBatchEnd>, H2CornError> {
        let mut next = first;
        let mut frames = 0_usize;
        let mut payload_bytes = 0_usize;

        let end = loop {
            if frames >= MAX_OUTBOUND_BATCH_FRAMES || payload_bytes >= MAX_OUTBOUND_BATCH_BYTES {
                break OutboundBatchEnd::Capped;
            }
            let outbound = if let Some(outbound) = next.take() {
                outbound
            } else {
                match self.running_app.send_rx.try_recv() {
                    Ok(outbound) => parse_accepted_outbound_event(outbound)?,
                    Err(TryRecvError::Empty | TryRecvError::Disconnected) => {
                        break OutboundBatchEnd::Drained;
                    },
                }
            };

            if frames > 0 && matches!(outbound, AcceptedOutboundEvent::Close { .. }) {
                self.transport.flush_buffered_frames().await?;
            }

            frames = frames
                .checked_add(1)
                .expect("outbound batch frame count is bounded by the fairness quantum");
            payload_bytes = payload_bytes.saturating_add(outbound.payload_len());
            if let ControlFlow::Break(result) = self.handle_outbound(outbound).await? {
                return Ok(ControlFlow::Break(result));
            }
        };

        if frames > 0 {
            self.transport.flush_buffered_frames().await?;
        }
        Ok(ControlFlow::Continue(end))
    }

    /// End the session when the application exits or drops its sender.
    ///
    /// Either event may be observed first in `select!`; both drain queued
    /// outbound frames, surface the app result, and send a normal close frame.
    async fn finish_after_app(
        &mut self,
    ) -> Result<ControlFlow<Result<(), H2CornError>>, H2CornError> {
        // Messages sent in the same instant as the app returned are still
        // queued; they go onto the wire before the result is acted on.
        if let ControlFlow::Break(result) = self.drain_outbound().await? {
            return Ok(ControlFlow::Break(result));
        }
        if !self.running_app.task.is_joined() {
            self.running_app.task.join_store().await;
        }
        let app_result = self.running_app.task.take_outcome().unwrap_or(Ok(()));
        if !self.state.close_started() {
            self.state.queue_close_if_open(close_code::NORMAL, "")?;
        }
        // Return the application outcome inside the completed session rather
        // than through this method's error channel. The caller must always
        // run transport finalization, task settlement, and access logging
        // after a session has accepted the WebSocket handshake.
        Ok(ControlFlow::Break(app_result))
    }

    /// Write everything the application queued, past the fairness quantum.
    ///
    /// Used only where nothing can produce more and no later batch will run:
    /// there a single bounded batch does not defer the rest, it discards it.
    async fn drain_outbound(
        &mut self,
    ) -> Result<ControlFlow<Result<(), H2CornError>>, H2CornError> {
        loop {
            match self.process_outbound_batch(None).await? {
                ControlFlow::Break(result) => return Ok(ControlFlow::Break(result)),
                ControlFlow::Continue(OutboundBatchEnd::Capped) => {},
                ControlFlow::Continue(OutboundBatchEnd::Drained) => {
                    return Ok(ControlFlow::Continue(()));
                },
            }
        }
    }

    async fn handle_outbound(
        &mut self,
        outbound: AcceptedOutboundEvent,
    ) -> Result<ControlFlow<Result<(), H2CornError>>, H2CornError> {
        match outbound {
            AcceptedOutboundEvent::SendText(text) => {
                self.tx_bytes = self.tx_bytes.saturating_add(text.len() as u64);
                self.send_message_frame(crate::websocket::DataOpcode::Text, text.into())
                    .await?;
                Ok(ControlFlow::Continue(()))
            },
            AcceptedOutboundEvent::SendBytes(data) => {
                self.tx_bytes = self.tx_bytes.saturating_add(data.len() as u64);
                self.send_message_frame(crate::websocket::DataOpcode::Binary, data)
                    .await?;
                Ok(ControlFlow::Continue(()))
            },
            AcceptedOutboundEvent::Close { code, reason } => {
                let reason = reason.as_ref().map_or("", AsRef::as_ref);
                if let Err(err) = self.state.queue_close_if_open(code, reason) {
                    return self.fail_session(err);
                }
                self.running_app.disconnect(code, BytesStr::from(reason));
                Ok(ControlFlow::Break(Ok(())))
            },
        }
    }

    /// Send one application message, text or binary.
    ///
    /// The payload owns its bytes, so an uncompressed message is written from
    /// the application's own buffer with no copy — text included, which used
    /// to take a separate path that copied every message into the frame
    /// buffer. Compression produces new bytes and those are owned in turn.
    async fn send_message_frame(
        &mut self,
        opcode: crate::websocket::DataOpcode,
        payload: PayloadBytes,
    ) -> Result<(), H2CornError> {
        let compressed: Option<Bytes> = M::compress(payload.as_ref())
            .map_err(|_| WebSocketError::CompressionFailed.into_error())?;
        let (payload, compressed) =
            compressed.map_or((payload, false), |compressed| (compressed.into(), true));
        send_segmented_frame(
            self.transport,
            opcode.frame_opcode(),
            payload,
            FrameFlushMode::Buffered,
            compressed,
        )
        .await
    }

    async fn send_ping_and_arm_timeout(&mut self) -> Result<(), H2CornError> {
        send_encoded_frame(
            self.transport,
            crate::websocket::FrameOpcode::Ping,
            &[],
            FrameFlushMode::Immediate,
            false,
        )
        .await?;
        if let Some(ping) = &mut self.ping {
            ping.on_ping_sent(TokioInstant::now());
        }
        Ok(())
    }

    fn abort_for_ping_timeout(&mut self) {
        self.state.mark_peer_reset(close_code::ABNORMAL_CLOSURE);
        self.running_app.disconnect(
            close_code::ABNORMAL_CLOSURE,
            BytesStr::from_static("ping timeout"),
        );
        self.running_app.task.abort();
    }

    fn initiate_server_shutdown(&mut self, kind: ShutdownKind) -> Result<(), H2CornError> {
        self.terminate_session(shutdown_close_code(kind), None, |state, code| {
            state.queue_close_if_open(code, "")
        })
    }

    /// Advance close state, stop accepting app sends and publish terminal
    /// disconnect. Publication is synchronous so a full inbound data queue
    /// cannot block peer Close, ping timeout, or transport end.
    fn terminate_session(
        &mut self,
        code: WebSocketCloseCode,
        reason: Option<BytesStr>,
        update_state: impl FnOnce(
            &mut AcceptedWebSocketState,
            WebSocketCloseCode,
        ) -> Result<(), H2CornError>,
    ) -> Result<(), H2CornError> {
        update_state(&mut self.state, code)?;
        self.running_app
            .disconnect(code, reason.unwrap_or_default());
        Ok(())
    }

    async fn drain_decoded_frames(
        &mut self,
    ) -> Result<ControlFlow<Result<(), H2CornError>>, H2CornError> {
        // `run` enters here before waiting for another event, and a transport
        // read also enters here directly. Both paths must honor the same
        // stalled data-plane boundary rather than decoding the next frame in
        // the already-buffered input segment.
        if self.pending_inbound.is_some() {
            return Ok(ControlFlow::Continue(()));
        }

        loop {
            let frame = match self
                .codec
                .decode_next_with_inflater::<M>(&mut self.inflater)
            {
                Ok(Some(frame)) => frame,
                Ok(None) => return Ok(ControlFlow::Continue(())),
                Err(error) => {
                    self.terminate_session(error.close_code(), None, |state, code| {
                        state.queue_close_if_open(code, "")
                    })?;
                    self.running_app.task.abort();
                    return Ok(ControlFlow::Break(WebSocketError::Protocol(error).err()));
                },
            };

            if let ControlFlow::Break(result) = self.handle_decoded_frame(frame).await? {
                return Ok(ControlFlow::Break(result));
            }
            if self.pending_inbound.is_some() {
                // This message consumed the last byte ownership. Do not
                // decode a later frame or read more transport input until the
                // application releases capacity and this message is queued.
                return Ok(ControlFlow::Continue(()));
            }
        }
    }

    async fn handle_transport_read(
        &mut self,
        read: TransportRead,
    ) -> Result<ControlFlow<Result<(), H2CornError>>, H2CornError> {
        match read {
            TransportRead::Progress => {
                let result = self.drain_decoded_frames().await?;
                if matches!(result, ControlFlow::Continue(())) {
                    self.release_consumed_input();
                }
                Ok(result)
            },
            TransportRead::PeerGone => {
                let code = close_code::NO_STATUS_RECEIVED;
                self.terminate_session(code, None, |state, code| {
                    state.mark_peer_gone(code);
                    Ok(())
                })?;
                Ok(ControlFlow::Break(Ok(())))
            },
            TransportRead::PeerReset { reason } => {
                let code = close_code::ABNORMAL_CLOSURE;
                self.terminate_session(code, Some(reason), |state, code| {
                    state.mark_peer_reset(code);
                    Ok(())
                })?;
                Ok(ControlFlow::Break(Ok(())))
            },
        }
    }

    async fn handle_decoded_frame(
        &mut self,
        frame: DecodedFrame,
    ) -> Result<ControlFlow<Result<(), H2CornError>>, H2CornError> {
        match frame {
            DecodedFrame::Text(text) => {
                self.rx_bytes = self.rx_bytes.saturating_add(text.len() as u64);
                self.queue_inbound(WebSocketInboundMessage::Text(text))?;
                Ok(ControlFlow::Continue(()))
            },
            DecodedFrame::Binary(data) => {
                self.rx_bytes = self.rx_bytes.saturating_add(data.len() as u64);
                self.queue_inbound(WebSocketInboundMessage::Bytes(data))?;
                Ok(ControlFlow::Continue(()))
            },
            DecodedFrame::Ping(payload) => {
                send_encoded_frame(
                    self.transport,
                    crate::websocket::FrameOpcode::Pong,
                    payload.as_ref(),
                    FrameFlushMode::Immediate,
                    false,
                )
                .await?;
                Ok(ControlFlow::Continue(()))
            },
            DecodedFrame::Pong => {
                if let Some(ping) = &mut self.ping {
                    ping.on_pong(TokioInstant::now());
                }
                Ok(ControlFlow::Continue(()))
            },
            DecodedFrame::Close(DecodedPeerClose::Coded { code, reason }) => {
                self.terminate_session(code.get(), reason, |state, code| {
                    state.queue_close_if_open(code, "")
                })?;
                Ok(ControlFlow::Break(Ok(())))
            },
            DecodedFrame::Close(DecodedPeerClose::Empty) => {
                self.state.queue_empty_close_if_open();
                self.running_app
                    .disconnect(close_code::NO_STATUS_RECEIVED, BytesStr::default());
                Ok(ControlFlow::Break(Ok(())))
            },
        }
    }

    fn queue_inbound(&mut self, message: WebSocketInboundMessage) -> Result<(), H2CornError> {
        let kind = message.frame_kind();
        match self.running_app.recv_tx.try_send(message) {
            Ok(()) => Ok(()),
            Err(WebSocketInboundTrySendError::Full(message)) => {
                debug_assert!(self.pending_inbound.is_none());
                self.pending_inbound = Some(message);
                Ok(())
            },
            Err(WebSocketInboundTrySendError::Closed) => {
                WebSocketError::receive_channel_closed(kind).err()
            },
        }
    }

    fn release_consumed_input(&mut self) {
        if self.pending_inbound.is_none() {
            self.transport.release_consumed_input();
        }
    }

    fn fail_session(
        &mut self,
        err: impl Into<H2CornError>,
    ) -> Result<ControlFlow<Result<(), H2CornError>>, H2CornError> {
        let err = err.into();
        self.running_app.close_outbound();
        let close_code = match err.failure_domain() {
            FailureDomain::PeerProtocol => Some(close_code::PROTOCOL_ERROR),
            FailureDomain::AppContract | FailureDomain::InternalInvariant => {
                Some(close_code::INTERNAL_ERROR)
            },
            // No wire remains for a close frame after a transport failure, and
            // configuration is not a peer-visible websocket condition.
            FailureDomain::Configuration | FailureDomain::TransportIo => None,
        };
        if let Some(close_code) = close_code {
            self.state.queue_close_if_open(close_code, "")?;
        }
        self.running_app.task.abort();
        Ok(ControlFlow::Break(Err(err)))
    }
}

fn parse_accepted_outbound_event(
    event: WebSocketOutboundEvent,
) -> Result<AcceptedOutboundEvent, H2CornError> {
    match event {
        WebSocketOutboundEvent::SendText(text) => Ok(AcceptedOutboundEvent::SendText(text)),
        WebSocketOutboundEvent::SendBytes(data) => Ok(AcceptedOutboundEvent::SendBytes(data)),
        WebSocketOutboundEvent::Close { code, reason } => {
            Ok(AcceptedOutboundEvent::Close { code, reason })
        },
        unexpected @ (WebSocketOutboundEvent::Accept { .. }
        | WebSocketOutboundEvent::HttpResponseStart { .. }
        | WebSocketOutboundEvent::HttpResponseBody { .. }) => {
            WebSocketError::unexpected_outbound_event_after_accept(unexpected.message_type()).err()
        },
    }
}

async fn send_encoded_frame<T>(
    transport: &mut T,
    opcode: crate::websocket::FrameOpcode,
    payload: &[u8],
    flush: FrameFlushMode,
    compressed: bool,
) -> Result<(), H2CornError>
where
    T: AcceptedWebSocketTransport,
{
    let frame = {
        let frame_buf = transport.frame_buf();
        encode_frame_into(opcode, payload, compressed, frame_buf);
        frame_buf.split().freeze()
    };
    transport
        .send_frame(EncodedWebSocketFrame::Contiguous(frame), flush)
        .await
}

async fn send_segmented_frame<T>(
    transport: &mut T,
    opcode: crate::websocket::FrameOpcode,
    payload: PayloadBytes,
    flush: FrameFlushMode,
    compressed: bool,
) -> Result<(), H2CornError>
where
    T: AcceptedWebSocketTransport,
{
    transport
        .send_frame(
            EncodedWebSocketFrame::segmented(opcode, payload, compressed),
            flush,
        )
        .await
}

pub(super) async fn run_accepted_session<T>(
    transport: &mut T,
    running_app: &mut RunningWebSocketApp,
    config: AcceptedSessionConfig,
) -> Result<AcceptedSessionOutcome, H2CornError>
where
    T: AcceptedWebSocketTransport,
{
    if config.per_message_deflate {
        AcceptedSession::<T, PerMessageDeflateEnabled>::new(transport, running_app, config)
            .run()
            .await
    } else {
        AcceptedSession::<T, PerMessageDeflateDisabled>::new(transport, running_app, config)
            .run()
            .await
    }
}

async fn sleep_until_or_pending(deadline: Option<TokioInstant>) {
    if let Some(deadline) = deadline {
        sleep_until(deadline).await;
    } else {
        pending::<()>().await;
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use tokio::time::Instant;

    use super::{PingPhase, PingState};
    use crate::config::WebSocketKeepAlive;

    fn instant_without_one_second_of_headroom(base: Instant) -> Instant {
        let mut fits = 0_u64;
        let mut overflows = u64::MAX;
        while fits.abs_diff(overflows) > 1 {
            let candidate = fits.midpoint(overflows);
            if base.checked_add(Duration::from_secs(candidate)).is_some() {
                fits = candidate;
            } else {
                overflows = candidate;
            }
        }
        base.checked_add(Duration::from_secs(fits))
            .expect("last whole-second instant fits")
    }

    #[test]
    fn finite_ping_timeout_and_pong_rearm_keep_their_deadlines() {
        let now = Instant::now();
        let interval = Duration::from_secs(3);
        let timeout = Duration::from_secs(7);
        let mut ping = PingState::new(
            WebSocketKeepAlive {
                interval,
                timeout: Some(timeout),
            },
            now,
        );

        let first_ping = now.checked_add(interval).expect("test ping interval fits");
        assert_eq!(ping.ping_at(), Some(first_ping));
        assert_eq!(ping.pong_at(), None);

        ping.on_ping_sent(first_ping);
        let pong_deadline = first_ping.checked_add(timeout).expect("test timeout fits");
        assert_eq!(ping.ping_at(), None);
        assert_eq!(ping.pong_at(), Some(pong_deadline));

        let reply_at = first_ping
            .checked_add(Duration::from_secs(2))
            .expect("test reply instant fits");
        ping.on_pong(reply_at);
        assert_eq!(
            ping.ping_at(),
            Some(
                reply_at
                    .checked_add(interval)
                    .expect("rearmed interval fits")
            )
        );
        assert_eq!(ping.pong_at(), None);
    }

    #[test]
    fn unrepresentable_ping_and_pong_deadlines_leave_no_timer() {
        let now = Instant::now();
        let later = instant_without_one_second_of_headroom(now);
        let timeout = Duration::from_secs(1);
        assert!(now.checked_add(timeout).is_some());
        assert!(later.checked_add(timeout).is_none());

        let idle = PingState::new(
            WebSocketKeepAlive {
                interval: timeout,
                timeout: None,
            },
            later,
        );
        assert_eq!(idle.ping_at(), None);

        let mut awaiting_pong = PingState::new(
            WebSocketKeepAlive {
                interval: Duration::from_secs(1),
                timeout: Some(timeout),
            },
            now,
        );
        awaiting_pong.on_ping_sent(later);
        assert!(matches!(awaiting_pong.phase, PingPhase::AwaitingPong {
            deadline: None
        }));
        assert_eq!(awaiting_pong.ping_at(), None);
        assert_eq!(awaiting_pong.pong_at(), None);

        awaiting_pong.on_pong(later);
        assert!(matches!(awaiting_pong.phase, PingPhase::Idle {
            next_ping: None
        }));
    }
}
