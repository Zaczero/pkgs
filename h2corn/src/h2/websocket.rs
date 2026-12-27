use std::num::NonZeroUsize;

use bytes::{Bytes, BytesMut};
use tokio::sync::mpsc;

use crate::async_util::CloseBudget;
use crate::bridge::HttpOutboundEvent;
use crate::error::H2CornError;
use crate::h2::H2WriterHandle;
use crate::h2::frame::{ErrorCode, StreamId};
use crate::h2::http::H2HttpTransport;
use crate::http::app::AdmittedHttpOutboundEvent;
use crate::http::response::{
    HttpResponseTransport, ResponseAction, ResponseActions, ResponseBytePermit,
};
use crate::http::types::{HttpStatusCode, ResponseHeaders, status_code};
use crate::runtime::{H2InputCredit, StreamInput};
use crate::websocket::WebSocketCodec;
use crate::websocket::session::{
    AcceptedWebSocketState, AcceptedWebSocketTransport, EncodedWebSocketFrame, FrameFlushMode,
    TransportEnd, TransportRead, WebSocketContext, WebSocketHandshakeTransport,
    append_ws_accept_headers, run_websocket, take_pending_close_frame,
};

const INITIAL_FRAME_BUF_CAPACITY: usize = 256;

struct H2WebSocketTransport {
    connection: H2WriterHandle,
    stream_id: StreamId,
    stream_rx: mpsc::Receiver<StreamInput>,
    frame_buf: BytesMut,
    /// DATA credit stays owned by the WebSocket session until its decoded
    /// message has entered the byte-bounded ASGI queue. Releasing at codec
    /// ingestion lets a paused application turn the H2 receive window into
    /// an unbounded source of complete WebSocket messages.
    pending_input_credits: Vec<H2InputCredit>,
}

impl H2WebSocketTransport {
    const fn http_response_transport(&self) -> H2HttpTransport<'_> {
        H2HttpTransport::new(&self.connection, self.stream_id)
    }

    /// WebSocket DATA is charged to the same connection-wide outbound budget
    /// as ordinary response bodies.
    ///
    /// Without it a peer that advertises a zero stream window and keeps the
    /// application sending turns every queued frame into retained memory. The
    /// writer's *command* channel does not help: it bounds commands, not
    /// bytes, and its slot frees as soon as the command reaches the per-stream
    /// pending queue — where the payload then sits, unwritable, until the
    /// response-stall timeout. The *byte* permit taken here is a different
    /// thing: it rides on the pending chunk and is returned only as those
    /// bytes reach the socket.
    async fn acquire_outbound_credit(
        &self,
        len: usize,
    ) -> Result<Option<ResponseBytePermit>, H2CornError> {
        self.connection
            .acquire_response_credit(
                self.stream_id,
                len.max(super::writer::WEBSOCKET_FRAME_MIN_CHARGE),
            )
            .await
    }
}

impl WebSocketHandshakeTransport for H2WebSocketTransport {
    async fn watch_handshake_peer(
        &mut self,
        signal: &crate::bridge::RequestInputShared,
    ) -> std::io::Error {
        // RequestTasks retires input before waiting for parked readers. Until
        // acceptance the session does not consume tunnel DATA or its reset.
        std::future::poll_fn(|cx| signal.poll_response_finished(cx)).await;
        std::io::ErrorKind::ConnectionReset.into()
    }

    fn accept_status(&self) -> HttpStatusCode {
        status_code::OK
    }

    async fn send_empty_response(&mut self, status: HttpStatusCode) -> Result<(), H2CornError> {
        self.connection
            .send_headers(self.stream_id, status, ResponseHeaders::new(), true)
            .await
    }

    async fn send_accept(
        &mut self,
        subprotocol: Option<&str>,
        headers: ResponseHeaders,
        per_message_deflate: bool,
    ) -> Result<(), H2CornError> {
        let mut response_headers = headers;
        append_ws_accept_headers(&mut response_headers, subprotocol, per_message_deflate);
        self.connection
            .send_headers(self.stream_id, status_code::OK, response_headers, false)
            .await?;
        // The accepted tunnel reads DATA itself, not via HTTP receive().
        if let Some(gate) = self.connection.input_gate(self.stream_id) {
            gate.start_reading();
        }
        Ok(())
    }
}

impl HttpResponseTransport for H2WebSocketTransport {
    fn log_format(&self) -> crate::config::LogFormat {
        self.connection.config().log_format
    }

    /// Delegated, not defaulted: a WebSocket denial body is driven straight
    /// from the handshake loop and would otherwise reach the writer with no
    /// byte credit at all — the same hole that let accepted WebSocket data
    /// bypass the budget.
    async fn admit_outbound_event(
        &self,
        event: HttpOutboundEvent,
    ) -> Result<AdmittedHttpOutboundEvent, H2CornError> {
        self.http_response_transport()
            .admit_outbound_event(event)
            .await
    }

    async fn apply_response_action(&mut self, action: ResponseAction) -> Result<(), H2CornError> {
        self.http_response_transport()
            .apply_response_action(action)
            .await
    }

    async fn flush_buffered(&mut self) -> Result<(), H2CornError> {
        self.http_response_transport().flush_buffered().await
    }

    async fn apply_response_actions(
        &mut self,
        actions: &mut ResponseActions,
    ) -> Result<(), H2CornError> {
        self.http_response_transport()
            .apply_response_actions(actions)
            .await
    }
}

impl AcceptedWebSocketTransport for H2WebSocketTransport {
    fn websocket_codec(&mut self, max_message_size: Option<NonZeroUsize>) -> WebSocketCodec {
        WebSocketCodec::with_options(max_message_size)
    }

    async fn send_frame(
        &mut self,
        frame: EncodedWebSocketFrame,
        _flush: FrameFlushMode,
    ) -> Result<(), H2CornError> {
        match frame {
            EncodedWebSocketFrame::Contiguous(frame) => {
                let credit = self.acquire_outbound_credit(frame.len()).await?;
                self.connection
                    .send_data(self.stream_id, frame, credit, false)
                    .await
            },
            EncodedWebSocketFrame::Segmented { header, payload } => {
                let credit = self
                    .acquire_outbound_credit(
                        header
                            .as_slice()
                            .len()
                            .checked_add(payload.len())
                            .expect("outbound WebSocket frame extent fits usize"),
                    )
                    .await?;
                self.connection
                    .send_websocket_data(self.stream_id, header, payload, credit)
                    .await
            },
        }
    }

    // No local frame buffer to flush. The connection flushes each ready
    // quantum. A per-batch fence here would pin later ingress commands
    // behind a single stream's closed window.

    fn frame_buf(&mut self) -> &mut BytesMut {
        &mut self.frame_buf
    }

    fn release_consumed_input(&mut self) {
        self.pending_input_credits.clear();
    }

    async fn read_into_codec(
        &mut self,
        codec: &mut WebSocketCodec,
    ) -> Result<TransportRead, H2CornError> {
        match self.stream_rx.recv().await {
            Some(StreamInput::Data { body, credit }) => {
                codec.push_segment(body);
                if let Some(credit) = credit {
                    self.pending_input_credits.push(credit);
                }
                Ok(TransportRead::Progress)
            },
            Some(StreamInput::BufferedData { body, credit }) => {
                codec.push_mutable_segment(body);
                if let Some(credit) = credit {
                    self.pending_input_credits.push(credit);
                }
                Ok(TransportRead::Progress)
            },
            Some(StreamInput::DataBatch { bodies, credit, .. }) => {
                for body in bodies {
                    codec.push_segment(body);
                }
                if let Some(credit) = credit {
                    self.pending_input_credits.push(credit);
                }
                Ok(TransportRead::Progress)
            },
            Some(StreamInput::EndStream) | None => Ok(TransportRead::PeerGone),
            Some(StreamInput::Reset(code)) => Ok(TransportRead::PeerReset {
                reason: format!("stream reset: {code}").into(),
            }),
        }
    }

    async fn finish_session(
        &mut self,
        state: &mut AcceptedWebSocketState,
    ) -> Result<(), H2CornError> {
        if let Some(frame) = take_pending_close_frame(state, self.frame_buf())? {
            let close_credit = self.acquire_outbound_credit(frame.len()).await?;
            // A reply (or a failed protocol) needs no further reads.
            // Send it and END_STREAM in the same DATA frame.
            self.connection
                .send_data(self.stream_id, frame, close_credit, true)
                .await?;
            return Ok(());
        }

        debug_assert!(!state.has_queued_close());
        let reset = match state.transport_end() {
            Some(TransportEnd::PeerReset) => return Ok(()),
            // The peer is unresponsive. Unlike NO_ERROR this also abandons
            // unsent DATA instead of waiting for the peer's flow credit.
            Some(TransportEnd::PingTimeout) => ErrorCode::CANCEL,
            Some(TransportEnd::PeerGone) | None => ErrorCode::NO_ERROR,
        };
        // A concurrent peer reset or connection teardown can win admission.
        drop(self.connection.reset_stream(self.stream_id, reset).await);
        Ok(())
    }

    async fn end_after_close(&mut self, _budget: CloseBudget) -> Result<(), H2CornError> {
        // The peer can still Ping between our Close and its reply. End
        // only this stream, after any Pong, without charging an empty body.
        self.connection
            .send_data(self.stream_id, Bytes::new(), None, true)
            .await
    }
}

pub(super) async fn handle_request(
    context: WebSocketContext,
    stream_id: StreamId,
    stream_rx: mpsc::Receiver<StreamInput>,
    connection: H2WriterHandle,
) -> Result<(), H2CornError> {
    let mut transport = H2WebSocketTransport {
        connection,
        stream_id,
        stream_rx,
        frame_buf: BytesMut::with_capacity(INITIAL_FRAME_BUF_CAPACITY),
        pending_input_credits: Vec::new(),
    };
    run_websocket(&mut transport, context).await
}
