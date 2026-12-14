mod accepted;
mod handshake;

use std::mem;
use std::num::NonZeroUsize;
use std::sync::Arc;
use std::time::Instant;

use bytes::{Bytes, BytesMut};
use tokio::sync::watch;

use crate::async_util::{CloseBudget, with_optional_timeout};
use crate::bridge::{PayloadBytes, RequestInputShared, WEBSOCKET_INBOUND_BYTE_CAPACITY};
use crate::config::WebSocketKeepAlive;
use crate::error::{ErrorExt as _, H2CornError, WebSocketError};
use crate::http::response::HttpResponseTransport;
use crate::http::types::{BytesStr, HttpStatusCode, ResponseHeaders, status_code};
use crate::log::WebSocketAccessLogState;
use crate::runtime::{RequestAdmission, RequestContext, ShutdownKind, ShutdownState};
use crate::websocket::app::start_websocket_app;
use crate::websocket::codec::{
    EncodedFrameHeader, FrameOpcode, MAX_CLOSE_REASON_LEN, ValidCloseCode, WebSocketCodec,
    encode_close_frame_into, encode_frame_header,
};
use crate::websocket::session::accepted::{
    AcceptedSessionOutcome, complete_close_handshake, run_accepted_session,
};
use crate::websocket::session::handshake::{
    HandshakeEvent, drive_denial_response, fail_handshake, receive_handshake_event,
};
use crate::websocket::{
    PERMESSAGE_DEFLATE_RESPONSE, WebSocketCloseCode, WebSocketRequestMeta, close_code,
};

#[derive(Debug, Default)]
pub(crate) struct AcceptedWebSocketState {
    close: CloseLifecycle,
}

#[derive(Debug, Default)]
enum CloseLifecycle {
    #[default]
    Open,
    Queued {
        frame: PendingClose,
        reported_code: WebSocketCloseCode,
        intent: CloseIntent,
    },
    Sent(WebSocketCloseCode),
    Ended(TransportEnd),
}

/// No WebSocket Close can be sent. A local timeout and a peer reset
/// report the same ASGI code, but only the former still needs a wire reset.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum TransportEnd {
    PeerGone,
    PeerReset,
    PingTimeout,
}

impl TransportEnd {
    const fn code(self) -> WebSocketCloseCode {
        match self {
            Self::PeerGone => close_code::NO_STATUS_RECEIVED,
            Self::PeerReset | Self::PingTimeout => close_code::ABNORMAL_CLOSURE,
        }
    }
}

/// A local Close starts the handshake, even with an application-supplied
/// error code. A reply or a framing failure ends it without another read.
#[derive(Debug)]
enum CloseIntent {
    Initiate,
    Final,
}

#[derive(Debug)]
pub(crate) enum PendingClose {
    Empty,
    Coded {
        code: ValidCloseCode,
        reason: Box<str>,
    },
}

impl PendingClose {
    fn new(code: WebSocketCloseCode, reason: &str) -> Result<Self, H2CornError> {
        if reason.len() > MAX_CLOSE_REASON_LEN {
            return WebSocketError::CloseReasonTooLong.err();
        }
        Ok(Self::Coded {
            code: code.try_into()?,
            reason: reason.into(),
        })
    }
}

impl AcceptedWebSocketState {
    const fn close_code(&self) -> WebSocketCloseCode {
        match &self.close {
            CloseLifecycle::Open => close_code::NO_STATUS_RECEIVED,
            CloseLifecycle::Queued { reported_code, .. } => *reported_code,
            CloseLifecycle::Sent(code) => *code,
            CloseLifecycle::Ended(end) => end.code(),
        }
    }

    fn queue_close_if_open(
        &mut self,
        code: WebSocketCloseCode,
        reason: &str,
        intent: CloseIntent,
    ) -> Result<(), H2CornError> {
        if let CloseLifecycle::Queued { reported_code, .. } | CloseLifecycle::Sent(reported_code) =
            &mut self.close
        {
            let _: ValidCloseCode = code.try_into()?;
            *reported_code = code;
            return Ok(());
        }
        // `PendingClose::new` validates both the code and the reason.
        let frame = PendingClose::new(code, reason)?;
        self.close = CloseLifecycle::Queued {
            reported_code: code,
            frame,
            intent,
        };
        Ok(())
    }

    pub(crate) fn take_pending_close(&mut self) -> Option<PendingClose> {
        match mem::replace(&mut self.close, CloseLifecycle::Open) {
            CloseLifecycle::Queued {
                frame,
                reported_code,
                ..
            } => {
                self.close = CloseLifecycle::Sent(reported_code);
                Some(frame)
            },
            lifecycle @ (CloseLifecycle::Open
            | CloseLifecycle::Sent(_)
            | CloseLifecycle::Ended(_)) => {
                self.close = lifecycle;
                None
            },
        }
    }

    pub(super) fn queue_empty_close_if_open(&mut self) {
        if matches!(self.close, CloseLifecycle::Open) {
            self.close = CloseLifecycle::Queued {
                frame: PendingClose::Empty,
                reported_code: close_code::NO_STATUS_RECEIVED,
                intent: CloseIntent::Final,
            };
        }
    }

    pub(crate) const fn has_queued_close(&self) -> bool {
        matches!(self.close, CloseLifecycle::Queued { .. })
    }

    const fn initiates_close(&self) -> bool {
        matches!(self.close, CloseLifecycle::Queued {
            intent: CloseIntent::Initiate,
            ..
        })
    }

    pub(crate) const fn transport_end(&self) -> Option<TransportEnd> {
        match self.close {
            CloseLifecycle::Ended(end) => Some(end),
            CloseLifecycle::Open | CloseLifecycle::Queued { .. } | CloseLifecycle::Sent(_) => None,
        }
    }

    fn end_transport(&mut self, end: TransportEnd) -> WebSocketCloseCode {
        self.close = CloseLifecycle::Ended(end);
        end.code()
    }
}

#[derive(Debug)]
pub(crate) enum TransportRead {
    Progress,
    PeerGone,
    PeerReset { reason: BytesStr },
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum FrameFlushMode {
    Buffered,
    Immediate,
}

#[derive(Debug)]
pub(crate) enum EncodedWebSocketFrame {
    Contiguous(Bytes),
    Segmented {
        header: EncodedFrameHeader,
        payload: PayloadBytes,
    },
}

impl EncodedWebSocketFrame {
    pub(crate) fn segmented(opcode: FrameOpcode, payload: PayloadBytes, compressed: bool) -> Self {
        let header = encode_frame_header(opcode, payload.len(), compressed);
        Self::Segmented { header, payload }
    }

    pub(crate) fn segments(&self) -> (&[u8], Option<&[u8]>) {
        match self {
            Self::Contiguous(frame) => (frame.as_ref(), None),
            Self::Segmented { header, payload } => (header.as_slice(), Some(payload.as_ref())),
        }
    }
}

pub(crate) trait WebSocketHandshakeTransport: HttpResponseTransport {
    fn accept_status(&self) -> HttpStatusCode;

    /// A multiplexed transport handles peer loss at its connection owner.
    fn watch_handshake_peer(&mut self) -> impl Future<Output = std::io::Error> + Send {
        std::future::pending()
    }

    async fn send_empty_response(&mut self, status: HttpStatusCode) -> Result<(), H2CornError>;

    async fn send_internal_error_response(&mut self) -> Result<(), H2CornError> {
        self.send_empty_response(status_code::INTERNAL_SERVER_ERROR)
            .await
    }

    async fn send_accept(
        &mut self,
        subprotocol: Option<&str>,
        headers: ResponseHeaders,
        per_message_deflate: bool,
    ) -> Result<(), H2CornError>;

    async fn send_forbidden_response(&mut self) -> Result<(), H2CornError> {
        self.send_empty_response(status_code::FORBIDDEN).await
    }
}

pub(crate) trait AcceptedWebSocketTransport {
    fn websocket_codec(&mut self, max_message_size: Option<NonZeroUsize>) -> WebSocketCodec;

    async fn send_frame(
        &mut self,
        frame: EncodedWebSocketFrame,
        flush: FrameFlushMode,
    ) -> Result<(), H2CornError>;

    async fn flush_buffered_frames(&mut self) -> Result<(), H2CornError> {
        Ok(())
    }

    fn frame_buf(&mut self) -> &mut BytesMut;

    async fn read_into_codec(
        &mut self,
        codec: &mut WebSocketCodec,
    ) -> Result<TransportRead, H2CornError>;

    /// HTTP/2 hands over a previously buffered DATA batch. The session
    /// bounds parsing; a socket transport must also cap its final read.
    async fn read_closing_input(
        &mut self,
        codec: &mut WebSocketCodec,
        _remaining: usize,
    ) -> Result<TransportRead, H2CornError> {
        self.read_into_codec(codec).await
    }

    /// Return transport input ownership once data is queued or the last
    /// reader is gone and the data discarded. HTTP/1 has no explicit credit;
    /// HTTP/2 retains it to make a stalled ASGI receiver exert real flow
    /// control instead of moving an unbounded backlog into this session.
    fn release_consumed_input(&mut self) {}

    async fn finish_session(
        &mut self,
        state: &mut AcceptedWebSocketState,
    ) -> Result<(), H2CornError>;

    /// The local Close has already been flushed. End this stream without
    /// a second Close, spending only the remainder of the handshake budget.
    async fn end_after_close(&mut self, budget: CloseBudget) -> Result<(), H2CornError>;
}

pub(crate) struct WebSocketContext {
    pub(crate) request: Box<RequestContext>,
    pub(crate) admission: RequestAdmission,
    pub(crate) meta: WebSocketRequestMeta,
    /// Only long-lived sessions watch for shutdown, so the receiver travels
    /// with the WebSocket upgrade instead of riding on every request context.
    pub(crate) shutdown: watch::Receiver<ShutdownState>,
    pub(crate) receive_signal: Option<Arc<RequestInputShared>>,
}

pub(super) struct AcceptedSessionConfig {
    pub(super) max_message_size: Option<NonZeroUsize>,
    pub(super) per_message_deflate: bool,
    pub(super) keep_alive: Option<WebSocketKeepAlive>,
    pub(super) shutdown: watch::Receiver<ShutdownState>,
}

pub(crate) fn append_ws_accept_headers(
    headers: &mut ResponseHeaders,
    subprotocol: Option<&str>,
    per_message_deflate: bool,
) {
    headers.reserve(
        [subprotocol.is_some(), per_message_deflate]
            .into_iter()
            .filter(|&present| present)
            .count(),
    );
    if let Some(subprotocol) = subprotocol {
        headers.push((
            Bytes::from_static(b"sec-websocket-protocol").into(),
            Bytes::copy_from_slice(subprotocol.as_bytes()).into(),
        ));
    }
    if per_message_deflate {
        headers.push((
            Bytes::from_static(b"sec-websocket-extensions").into(),
            Bytes::from_static(PERMESSAGE_DEFLATE_RESPONSE).into(),
        ));
    }
}

pub(crate) fn take_pending_close_frame(
    state: &mut AcceptedWebSocketState,
    frame_buf: &mut BytesMut,
) -> Result<Option<Bytes>, H2CornError> {
    if let Some(close) = state.take_pending_close() {
        match close {
            PendingClose::Empty => {
                frame_buf.clear();
                frame_buf.extend_from_slice(b"\x88\x00");
            },
            PendingClose::Coded { code, reason } => {
                encode_close_frame_into(code.get(), &reason, frame_buf)?;
            },
        }
        return Ok(Some(frame_buf.split().freeze()));
    }
    Ok(None)
}

pub(crate) const fn shutdown_close_code(kind: ShutdownKind) -> WebSocketCloseCode {
    match kind {
        ShutdownKind::Stop => close_code::GOING_AWAY,
        ShutdownKind::Restart => close_code::SERVICE_RESTART,
    }
}

/// Store the whole session state machine once per WebSocket, mirroring the
/// treatment `h2::serve_connection` gives the HTTP/2 driver: `Pin<Box<F>>`
/// retains static dispatch while keeping a multi-kilobyte future off the stack
/// of every generic caller and Tokio task. One allocation per session, not per
/// message.
pub(crate) fn run_websocket<T>(
    transport: &mut T,
    context: WebSocketContext,
) -> impl Future<Output = Result<(), H2CornError>>
where
    T: WebSocketHandshakeTransport + AcceptedWebSocketTransport,
{
    Box::pin(drive_websocket(transport, context))
}

#[expect(
    clippy::significant_drop_tightening,
    reason = "the settlement future takes ownership of running_app and access_log and drops them independently of the closing handshake"
)]
async fn drive_websocket<T>(transport: &mut T, context: WebSocketContext) -> Result<(), H2CornError>
where
    T: WebSocketHandshakeTransport + AcceptedWebSocketTransport,
{
    let config = Arc::clone(&context.request.connection.config);
    let access_log = WebSocketAccessLogState::new(&context.request);
    let per_message_deflate =
        config.websocket.per_message_deflate && context.meta.per_message_deflate;
    let timeout_handshake = config.timeout_handshake;
    let max_message_size: Option<NonZeroUsize> = config.websocket.max_message_size;
    let inbound_byte_capacity =
        max_message_size.map_or(WEBSOCKET_INBOUND_BYTE_CAPACITY, NonZeroUsize::get);
    let timeout_graceful_shutdown = config.timeout_graceful_shutdown;
    let keep_alive = config.websocket.keep_alive;

    let shutdown = context.shutdown.clone();
    let receive_signal = context.receive_signal.clone();
    let mut running_app = start_websocket_app(context, inbound_byte_capacity);

    let first = tokio::select! {
        biased;
        first = with_optional_timeout(timeout_handshake, receive_handshake_event(&mut running_app)) => match first {
            Ok(result) => match result {
                Ok(first) => first,
                Err(err) => {
                    return fail_handshake(transport, &mut running_app, &access_log, err).await;
                },
            },
            Err(_) => {
                return fail_handshake(
                    transport,
                    &mut running_app,
                    &access_log,
                    WebSocketError::HandshakeTimedOut,
                )
                .await;
            },
        },
        error = transport.watch_handshake_peer() => {
            running_app.disconnect(close_code::ABNORMAL_CLOSURE, BytesStr::default());
            if let Some(signal) = &receive_signal
                && let Some(pending) = signal.pending_resolution()
            {
                pending.wait().await;
            }
            running_app.task.abort();
            return Err(error.into());
        },
    };
    match first {
        HandshakeEvent::Accept {
            subprotocol,
            headers,
        } => {
            // Already validated against the client's offer at `send()`.
            let subprotocol = subprotocol.as_ref().map(AsRef::as_ref);
            transport
                .send_accept(subprotocol, headers, per_message_deflate)
                .await?;
            access_log.emit_http_response(transport.accept_status(), 0);
        },
        HandshakeEvent::Close => {
            transport.send_forbidden_response().await?;
            access_log.emit_http_response(status_code::FORBIDDEN, 0);
            running_app.disconnect(close_code::NO_STATUS_RECEIVED, BytesStr::default());
            return running_app.task.settle(timeout_graceful_shutdown).await;
        },
        HandshakeEvent::DenialStart {
            status,
            headers,
            directive,
        } => {
            let (tx_bytes, _) =
                drive_denial_response(transport, status, headers, directive, &mut running_app)
                    .await?;
            access_log.emit_http_response(status.get(), tx_bytes);
            running_app.disconnect(close_code::NO_STATUS_RECEIVED, BytesStr::default());
            return running_app.task.settle(timeout_graceful_shutdown).await;
        },
    }

    let session_started = Instant::now();
    let AcceptedSessionOutcome {
        closing,
        mut state,
        rx_bytes,
        tx_bytes,
        result,
    } = run_accepted_session(transport, &mut running_app, AcceptedSessionConfig {
        max_message_size,
        per_message_deflate,
        keep_alive,
        shutdown,
    })
    .await?;

    if closing.is_some() {
        let frame = take_pending_close_frame(&mut state, transport.frame_buf())?
            .expect("a local handshake starts with a queued Close");
        transport
            .send_frame(
                EncodedWebSocketFrame::Contiguous(frame),
                FrameFlushMode::Immediate,
            )
            .await?;
    } else {
        transport.finish_session(&mut state).await?;
    }

    // Neither a slow peer nor an app still unwinding after disconnect may
    // hold the other up. Account for the app independently of the wire drain.
    let settle = async move {
        running_app.task.settle(timeout_graceful_shutdown).await?;
        drop(running_app);
        access_log.emit_session(
            state.close_code(),
            session_started.elapsed(),
            rx_bytes,
            tx_bytes,
        );
        result
    };
    if let Some(codec) = closing {
        let handshake = complete_close_handshake(
            transport,
            codec,
            per_message_deflate,
            CloseBudget::new(timeout_graceful_shutdown),
        );
        let (app, wire) = tokio::join!(settle, handshake);
        app.and(wire)
    } else {
        settle.await
    }
}

#[cfg(test)]
mod tests {
    use bytes::BytesMut;

    use super::{
        AcceptedWebSocketState, CloseIntent, PERMESSAGE_DEFLATE_RESPONSE, PendingClose,
        TransportEnd, WebSocketCloseCode, append_ws_accept_headers, take_pending_close_frame,
    };
    use crate::websocket::close_code;

    #[test]
    fn accept_headers_append_subprotocol_and_deflate_once() {
        let mut headers = Vec::new();

        append_ws_accept_headers(&mut headers, Some("chat"), true);

        assert_eq!(headers.len(), 2);
        assert_eq!(headers[0].0.as_ref(), b"sec-websocket-protocol");
        assert_eq!(headers[0].1.as_ref(), b"chat");
        assert_eq!(headers[1].0.as_ref(), b"sec-websocket-extensions");
        assert_eq!(headers[1].1.as_ref(), PERMESSAGE_DEFLATE_RESPONSE,);
    }

    #[test]
    fn take_pending_close_frame_marks_close_sent() {
        let mut state = AcceptedWebSocketState::default();
        let mut frame_buf = BytesMut::new();

        state
            .queue_close_if_open(close_code::NORMAL, "bye", CloseIntent::Initiate)
            .expect("close is queued");

        let frame = take_pending_close_frame(&mut state, &mut frame_buf)
            .expect("close frame encodes")
            .expect("queued close produces a frame");

        assert!(!state.has_queued_close());
        assert_eq!(frame.as_ref(), b"\x88\x05\x03\xe8bye");
        assert!(frame_buf.is_empty());
    }

    #[test]
    fn queue_close_if_open_rejects_invalid_code_after_close_started() {
        let mut state = AcceptedWebSocketState::default();

        state
            .queue_close_if_open(close_code::NORMAL, "bye", CloseIntent::Initiate)
            .expect("close is queued");

        assert!(
            state
                .queue_close_if_open(
                    WebSocketCloseCode::new(1004).unwrap(),
                    "",
                    CloseIntent::Final
                )
                .is_err()
        );
        assert_eq!(state.close_code(), close_code::NORMAL);
    }

    #[test]
    fn queued_close_keeps_first_frame_and_latest_reported_code() {
        let mut state = AcceptedWebSocketState::default();
        state
            .queue_close_if_open(close_code::NORMAL, "first", CloseIntent::Initiate)
            .expect("first close is queued");
        state
            .queue_close_if_open(close_code::GOING_AWAY, "second", CloseIntent::Final)
            .expect("a later valid close is harmless");

        let close = state.take_pending_close().expect("close remains queued");
        assert!(matches!(
            close,
            PendingClose::Coded { code, reason } if code.get() == close_code::NORMAL && reason.as_ref() == "first"
        ));
        assert_eq!(state.close_code(), close_code::GOING_AWAY);
        assert!(state.take_pending_close().is_none());
    }

    #[test]
    fn transport_end_preserves_the_cause_without_sending_a_reserved_code() {
        for (cause, code) in [
            (TransportEnd::PeerGone, close_code::NO_STATUS_RECEIVED),
            (TransportEnd::PeerReset, close_code::ABNORMAL_CLOSURE),
            (TransportEnd::PingTimeout, close_code::ABNORMAL_CLOSURE),
        ] {
            let mut state = AcceptedWebSocketState::default();
            assert_eq!(state.end_transport(cause), code);
            assert!(state.take_pending_close().is_none());
            assert_eq!(state.close_code(), code);
            assert_eq!(state.transport_end(), Some(cause));
        }
    }
}
