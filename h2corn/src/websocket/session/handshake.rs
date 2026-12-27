use std::sync::Arc;
use std::time::Duration;

use pyo3::pybacked::PyBackedStr;

use crate::async_util::with_optional_timeout;
use crate::bridge::{HttpOutboundEvent, RequestInputShared, WebSocketOutboundEvent};
use crate::error::{ErrorExt as _, H2CornError, WebSocketError};
use crate::http::header::ResponseConnectionDirective;
use crate::http::response::{
    ResponseActions, ResponseController, apply_http_event, finalize_response,
};
use crate::http::types::{BytesStr, FinalResponseStatus, ResponseHeaders, status_code};
use crate::log::{ResponseLogState, WebSocketAccessLogState};
use crate::websocket::app::{AppStep, RunningWebSocketApp};
use crate::websocket::close_code;
use crate::websocket::session::WebSocketHandshakeTransport;

pub(super) enum HandshakeEvent {
    Accept {
        subprotocol: Option<PyBackedStr>,
        headers: ResponseHeaders,
    },
    Close,
    DenialStart {
        status: FinalResponseStatus,
        headers: ResponseHeaders,
        directive: ResponseConnectionDirective,
    },
}

fn parse_handshake_event(event: WebSocketOutboundEvent) -> Result<HandshakeEvent, H2CornError> {
    match event {
        WebSocketOutboundEvent::Accept {
            subprotocol,
            headers,
        } => Ok(HandshakeEvent::Accept {
            subprotocol,
            headers,
        }),
        WebSocketOutboundEvent::Close { .. } => Ok(HandshakeEvent::Close),
        WebSocketOutboundEvent::HttpResponseStart {
            status,
            headers,
            directive,
        } => Ok(HandshakeEvent::DenialStart {
            status,
            headers,
            directive,
        }),
        other @ (WebSocketOutboundEvent::SendBytes(_)
        | WebSocketOutboundEvent::SendText(_)
        | WebSocketOutboundEvent::SendUtf8(_)
        | WebSocketOutboundEvent::HttpResponseBody { .. }) => {
            WebSocketError::unexpected_initial_event(other.message_type()).err()
        },
    }
}

fn parse_denial_body_event(
    event: WebSocketOutboundEvent,
) -> Result<HttpOutboundEvent, H2CornError> {
    match event {
        WebSocketOutboundEvent::HttpResponseBody { body, more_body } => {
            Ok(HttpOutboundEvent::Body { body, more_body })
        },
        other @ (WebSocketOutboundEvent::Accept { .. }
        | WebSocketOutboundEvent::SendBytes(_)
        | WebSocketOutboundEvent::SendText(_)
        | WebSocketOutboundEvent::SendUtf8(_)
        | WebSocketOutboundEvent::Close { .. }
        | WebSocketOutboundEvent::HttpResponseStart { .. }) => {
            WebSocketError::unexpected_denial_body_event(other.message_type()).err()
        },
    }
}

/// The first decision and every denial chunk wait on the same peer.
/// Only the decision has a timeout. Losing the peer is a transport exit,
/// not a failed application decision (which would send an HTTP 500).
pub(super) async fn wait_handshake_step<T: WebSocketHandshakeTransport>(
    transport: &mut T,
    app: &mut RunningWebSocketApp,
    signal: &Arc<RequestInputShared>,
    timeout: Option<Duration>,
) -> Result<AppStep, H2CornError> {
    tokio::select! {
        biased;
        step = with_optional_timeout(timeout, app.next_handshake_step()) => {
            step.map_err(|_| WebSocketError::HandshakeTimedOut.into())
        },
        error = transport.watch_handshake_peer(signal) => {
            app.disconnect(close_code::ABNORMAL_CLOSURE, BytesStr::default());
            if let Some(pending) = signal.seal_receives() {
                pending.wait().await;
            }
            app.task.abort();
            Err(error.into())
        },
    }
}

pub(super) fn parse_handshake_step(step: AppStep) -> Result<HandshakeEvent, H2CornError> {
    match step {
        AppStep::Event(event) => parse_handshake_event(event),
        AppStep::Done(Err(err)) => Err(err),
        AppStep::Done(Ok(())) => WebSocketError::AppEndedBeforeHandshake.err(),
    }
}

pub(super) async fn drive_denial_response<T>(
    transport: &mut T,
    status: FinalResponseStatus,
    headers: ResponseHeaders,
    directive: ResponseConnectionDirective,
    running_app: &mut RunningWebSocketApp,
    signal: &Arc<RequestInputShared>,
) -> Result<(u64, bool), H2CornError>
where
    T: WebSocketHandshakeTransport,
{
    let mut response = ResponseController::new(false, false);
    let mut actions = ResponseActions::new();
    let mut response_log = ResponseLogState::default();
    apply_http_event(
        &mut response,
        transport,
        &mut actions,
        &mut response_log,
        HttpOutboundEvent::Start {
            status,
            headers,
            trailers: false,
            directive,
        },
    )
    .await?;

    while !response.is_complete() {
        match wait_handshake_step(transport, running_app, signal, None).await? {
            AppStep::Event(outbound) => {
                let flush_result = match parse_denial_body_event(outbound) {
                    Ok(event) => {
                        apply_http_event(
                            &mut response,
                            transport,
                            &mut actions,
                            &mut response_log,
                            event,
                        )
                        .await
                    },
                    Err(err) => Err(err),
                };
                if let Err(err) = flush_result {
                    finalize_response(
                        &mut response,
                        transport,
                        &mut actions,
                        &mut response_log,
                        Err(err),
                    )
                    .await?;
                    return Ok((response_log.response_body_bytes, false));
                }
            },
            AppStep::Done(result) => {
                finalize_response(
                    &mut response,
                    transport,
                    &mut actions,
                    &mut response_log,
                    result,
                )
                .await?;
                return Ok((response_log.response_body_bytes, true));
            },
        }
    }

    Ok((response_log.response_body_bytes, false))
}

pub(super) async fn fail_handshake<T, E>(
    transport: &mut T,
    running_app: &mut RunningWebSocketApp,
    access_log: &WebSocketAccessLogState,
    err: E,
) -> Result<(), H2CornError>
where
    T: WebSocketHandshakeTransport,
    E: Into<H2CornError>,
{
    let mut err = err.into();
    // Handshake protocol errors can also originate outside the app slot.
    crate::server::report_request_error(transport.log_format(), &mut err);
    transport.send_internal_error_response().await?;
    running_app.task.abort();
    access_log.emit_http_response(status_code::INTERNAL_SERVER_ERROR, 0);
    Err(err)
}

#[cfg(test)]
mod tests {

    use std::num::NonZeroUsize;

    use bytes::{Bytes, BytesMut};
    use pyo3::Python;
    use tokio::sync::{mpsc, watch};

    use super::{HandshakeEvent, drive_denial_response, parse_handshake_step};
    use crate::async_util::CloseBudget;
    use crate::bridge::{
        PayloadBytes, WebSocketOutboundEvent, WebSocketSendDisposition, WebSocketSendState,
        websocket_inbound_channel,
    };
    use crate::error::{ErrorKind, H2CornError, HttpResponseError};
    use crate::http::header::ResponseConnectionDirective;
    use crate::http::response::{FinalResponseBody, HttpResponseTransport, ResponseAction};
    use crate::http::types::{FinalResponseStatus, HttpStatusCode, ResponseHeaders, status_code};
    use crate::pyloop::TaskSlot;
    use crate::runtime::{AppRuntimeHandle, ShutdownState, test_fixtures};
    use crate::websocket::app::{RunningWebSocketApp, WebSocketAppTask};
    use crate::websocket::close_code;
    use crate::websocket::codec::WebSocketCodec;
    use crate::websocket::session::{
        AcceptedSessionConfig, AcceptedWebSocketState, AcceptedWebSocketTransport,
        EncodedWebSocketFrame, FrameFlushMode, TransportRead, WebSocketHandshakeTransport,
        complete_close_handshake, run_accepted_session, take_pending_close_frame,
    };

    #[derive(Default)]
    struct RecordingHandshakeTransport {
        calls: Vec<&'static str>,
        body_chunks: Vec<Bytes>,
        final_bodies: Vec<Bytes>,
        input: Bytes,
        frame_buf: BytesMut,
        wire: Vec<u8>,
        close_remaining: Option<usize>,
        fail_write: bool,
    }

    impl HttpResponseTransport for RecordingHandshakeTransport {
        fn log_format(&self) -> crate::config::LogFormat {
            crate::config::LogFormat::Text
        }

        async fn apply_response_action(
            &mut self,
            action: ResponseAction,
        ) -> Result<(), H2CornError> {
            match action {
                // A WebSocket scope never advertises the extension, so a hint
                // cannot reach the handshake-denial transport.
                ResponseAction::EarlyHint(_) => {},
                ResponseAction::Final { body, .. } => {
                    self.calls.push("send_final_denial_response");
                    self.final_bodies.push(match body {
                        FinalResponseBody::Empty => Bytes::new(),
                        FinalResponseBody::Bytes(body) => Bytes::copy_from_slice(body.as_ref()),
                        FinalResponseBody::File { .. } | FinalResponseBody::Suppressed { .. } => {
                            unreachable!(
                                "websocket denial responses never send files or suppressed bodies"
                            )
                        },
                    });
                },
                ResponseAction::Start { .. } => self.calls.push("start_denial_response"),
                ResponseAction::Body(body) => {
                    self.calls.push("send_denial_body");
                    self.body_chunks.push(Bytes::copy_from_slice(body.as_ref()));
                },
                ResponseAction::Finish => self.calls.push("finish_denial_response"),
                ResponseAction::InternalError => self.calls.push("send_internal_error_response"),
                ResponseAction::AbortIncomplete => self.calls.push("abort_denial_response"),
                ResponseAction::File { .. } | ResponseAction::FinishWithTrailers(_) => {
                    unreachable!("websocket denials do not admit files or trailers")
                },
            }
            Ok(())
        }

        async fn flush_buffered(&mut self) -> Result<(), H2CornError> {
            self.calls.push("flush");
            Ok(())
        }
    }

    impl WebSocketHandshakeTransport for RecordingHandshakeTransport {
        async fn watch_handshake_peer(
            &mut self,
            _signal: &crate::bridge::RequestInputShared,
        ) -> std::io::Error {
            std::future::pending().await
        }

        fn accept_status(&self) -> HttpStatusCode {
            status_code::SWITCHING_PROTOCOLS
        }

        async fn send_empty_response(
            &mut self,
            _status: HttpStatusCode,
        ) -> Result<(), H2CornError> {
            self.calls.push("send_empty_response");
            if self.fail_write {
                return Err(std::io::Error::from(std::io::ErrorKind::BrokenPipe).into());
            }
            Ok(())
        }

        async fn send_accept(
            &mut self,
            _subprotocol: Option<&str>,
            _headers: ResponseHeaders,
            _per_message_deflate: bool,
        ) -> Result<(), H2CornError> {
            self.calls.push("send_accept");
            Ok(())
        }
    }

    impl AcceptedWebSocketTransport for RecordingHandshakeTransport {
        fn websocket_codec(&mut self, max_message_size: Option<NonZeroUsize>) -> WebSocketCodec {
            let mut codec = WebSocketCodec::with_options(max_message_size);
            codec.push_segment(std::mem::take(&mut self.input));
            codec
        }

        async fn send_frame(
            &mut self,
            frame: EncodedWebSocketFrame,
            _flush: FrameFlushMode,
        ) -> Result<(), H2CornError> {
            if self.fail_write {
                return Err(std::io::Error::from(std::io::ErrorKind::BrokenPipe).into());
            }
            let (head, payload) = frame.segments();
            self.wire.extend_from_slice(head);
            if let Some(payload) = payload {
                self.wire.extend_from_slice(payload);
            }
            Ok(())
        }

        fn frame_buf(&mut self) -> &mut BytesMut {
            &mut self.frame_buf
        }

        async fn read_into_codec(
            &mut self,
            _codec: &mut WebSocketCodec,
        ) -> Result<TransportRead, H2CornError> {
            std::future::pending().await
        }

        async fn finish_session(
            &mut self,
            _state: &mut AcceptedWebSocketState,
        ) -> Result<(), H2CornError> {
            Ok(())
        }

        async fn end_after_close(&mut self, budget: CloseBudget) -> Result<(), H2CornError> {
            self.close_remaining = Some(budget.remaining);
            Ok(())
        }
    }

    #[tokio::test(start_paused = true)]
    async fn closing_counts_buffered_bytes_once_and_shares_the_drain_limit() {
        use std::time::Duration;

        // Two empty masked Pings followed by an empty Close.
        let input = Bytes::from_static(b"\x89\x80mask\x89\x80mask\x88\x80mask");
        for (limit, pongs, remaining) in [(17, 0, 0), (18, 2, 0), (24, 2, 6)] {
            let mut transport = RecordingHandshakeTransport::default();
            let mut codec = WebSocketCodec::default();
            codec.push_segment(input.clone());
            let mut budget = CloseBudget::new(Duration::from_secs(1));
            budget.remaining = limit;
            complete_close_handshake(&mut transport, codec, false, budget)
                .await
                .unwrap();
            assert_eq!(transport.wire, b"\x8a\x00".repeat(pongs));
            assert_eq!(transport.close_remaining, Some(remaining));
        }
    }

    fn final_status(status: HttpStatusCode) -> FinalResponseStatus {
        FinalResponseStatus::new(status).expect("test status is final")
    }

    fn test_app() -> AppRuntimeHandle {
        Python::initialize();
        Python::attach(test_fixtures::app_runtime)
    }

    fn completed_app_task(
        app: &AppRuntimeHandle,
        result: Result<(), H2CornError>,
    ) -> WebSocketAppTask {
        let slot = TaskSlot::with_guard(test_fixtures::request_task_guard(app));
        slot.fill_request(result).expect("new slot accepts outcome");
        WebSocketAppTask::new(slot.wait(app.main_shard()))
    }

    /// Production app task whose slot never resolves; abandonment queues
    /// `CancelTask` on the test-stub shard harmlessly.
    fn pending_app_task(app: &AppRuntimeHandle) -> WebSocketAppTask {
        let slot = TaskSlot::with_guard(test_fixtures::request_task_guard(app));
        WebSocketAppTask::new(slot.wait(app.main_shard()))
    }

    fn running_app_with_buffered_event(
        event: WebSocketOutboundEvent,
        task: WebSocketAppTask,
    ) -> RunningWebSocketApp {
        let (recv_tx, _recv_rx) = websocket_inbound_channel(1, None);
        let (_send_tx, send_rx) = mpsc::channel(1);
        let (send_state, send_buffer) = WebSocketSendState::new();
        assert!(matches!(
            send_state.push_or_forward(event),
            WebSocketSendDisposition::Buffered
        ));

        RunningWebSocketApp {
            recv_tx,
            send_state,
            send_buffer,
            send_rx,
            task,
            deferred: None,
        }
    }

    #[tokio::test]
    #[cfg_attr(miri, ignore = "Miri cannot execute CPython FFI")]
    async fn task_errors_survive_failed_writes_and_cancelled_closes() {
        use pyo3::exceptions::PyValueError;

        if let Some(stderr) = test_fixtures::diagnostic_stderr(
            "websocket::session::handshake::tests::task_errors_survive_failed_writes_and_cancelled_closes",
        ) {
            for cause in ["handshake", "drain", "close", "cancelled"] {
                assert_eq!(
                    stderr.matches(&format!("ValueError: {cause}")).count(),
                    1,
                    "{stderr}"
                );
            }
            return;
        }
        let app = test_app();
        for cause in ["handshake", "drain", "close", "cancelled"] {
            let mut running = running_app_with_buffered_event(
                WebSocketOutboundEvent::Accept {
                    subprotocol: None,
                    headers: ResponseHeaders::new(),
                },
                completed_app_task(&app, Err(PyValueError::new_err(cause).into())),
            );
            let mut transport = RecordingHandshakeTransport {
                fail_write: true,
                ..Default::default()
            };
            if cause == "handshake" {
                drop(running.send_buffer.take_ready());
                let Err(error) = parse_handshake_step(running.next_handshake_step().await) else {
                    panic!("expected a failure")
                };
                let error = super::fail_handshake(
                    &mut transport,
                    &mut running,
                    &crate::log::WebSocketAccessLogState::default(),
                    error,
                )
                .await
                .unwrap_err();
                assert!(matches!(error.kind(), ErrorKind::Io(_)));
                continue;
            }
            assert!(matches!(
                parse_handshake_step(running.next_handshake_step().await),
                Ok(HandshakeEvent::Accept { .. })
            ));
            let (_shutdown_tx, shutdown) = watch::channel(ShutdownState::Running);
            if cause == "drain" {
                let (tx, rx) = mpsc::channel(1);
                running.send_rx = rx;
                tx.try_send(WebSocketOutboundEvent::SendBytes(PayloadBytes::from(
                    Bytes::from_static(b"x"),
                )))
                .unwrap();
            }
            let result =
                run_accepted_session(&mut transport, &mut running, AcceptedSessionConfig {
                    max_message_size: None,
                    per_message_deflate: false,
                    keep_alive: None,
                    shutdown,
                })
                .await;
            drop(running);
            if cause == "drain" {
                assert!(matches!(result, Err(error) if matches!(error.kind(), ErrorKind::Io(_))));
                continue;
            }
            let mut outcome = result.unwrap();
            assert!(outcome.result.is_err());
            if cause == "close" {
                let frame = take_pending_close_frame(&mut outcome.state, &mut transport.frame_buf)
                    .unwrap()
                    .unwrap();
                let error = transport
                    .send_frame(
                        EncodedWebSocketFrame::Contiguous(frame),
                        FrameFlushMode::Immediate,
                    )
                    .await
                    .unwrap_err();
                assert!(matches!(error.kind(), ErrorKind::Io(_)));
            }
            // Cancellation after joining discards the outcome without returning
            // it to the outer connection owner for reporting.
            drop(outcome);
        }
    }

    #[tokio::test]
    #[cfg_attr(miri, ignore = "Miri cannot execute CPython FFI")]
    async fn initial_handshake_event_prefers_buffered_messages() {
        let app = test_app();
        let mut running_app = running_app_with_buffered_event(
            WebSocketOutboundEvent::Close {
                code: close_code::NORMAL,
                reason: None,
            },
            pending_app_task(&app),
        );

        let event = parse_handshake_step(running_app.next_handshake_step().await)
            .expect("buffered close event is returned");
        assert!(matches!(event, HandshakeEvent::Close));

        running_app.task.abort();
        drop(running_app);
    }

    #[tokio::test]
    #[cfg_attr(miri, ignore = "Miri cannot execute CPython FFI")]
    async fn accepted_session_sends_deferred_message_before_queued_message() {
        let mut running = running_app_with_buffered_event(
            WebSocketOutboundEvent::Accept {
                subprotocol: None,
                headers: ResponseHeaders::new(),
            },
            completed_app_task(&test_app(), Ok(())),
        );
        assert!(matches!(
            parse_handshake_step(running.next_handshake_step().await).expect("accept handshake"),
            HandshakeEvent::Accept { .. }
        ));

        // Recreate the handoff when ordered() took the first channel send
        // before noticing the inline Accept. The next send is still queued.
        running.deferred = Some(WebSocketOutboundEvent::SendBytes(PayloadBytes::from(
            Bytes::from_static(b"a"),
        )));
        let (send_tx, send_rx) = mpsc::channel(1);
        running.send_rx = send_rx;
        send_tx
            .try_send(WebSocketOutboundEvent::SendBytes(PayloadBytes::from(
                Bytes::from_static(b"b"),
            )))
            .expect("second send fits");

        let (_shutdown_tx, shutdown) = watch::channel(ShutdownState::Running);
        let mut transport = RecordingHandshakeTransport::default();
        run_accepted_session(&mut transport, &mut running, AcceptedSessionConfig {
            max_message_size: None,
            per_message_deflate: false,
            keep_alive: None,
            shutdown,
        })
        .await
        .expect("accepted session completes");
        // A sender retained beyond app return must not refill the final drain.
        assert!(send_tx.is_closed());
        drop(running);
        assert_eq!(transport.wire.as_slice(), b"\x82\x01a\x82\x01b");
    }

    #[tokio::test]
    #[cfg_attr(miri, ignore = "Miri cannot execute CPython FFI")]
    async fn queued_reply_survives_peer_data_after_the_receiver_is_gone() {
        // The ASGI coroutine released receive on return, but its task's
        // completion hasn't yet been observed by the accepted session.
        let mut running = running_app_with_buffered_event(
            WebSocketOutboundEvent::Accept {
                subprotocol: None,
                headers: ResponseHeaders::new(),
            },
            completed_app_task(&test_app(), Ok(())),
        );
        assert!(matches!(
            parse_handshake_step(running.next_handshake_step().await).expect("accept"),
            HandshakeEvent::Accept { .. }
        ));
        let (send_tx, send_rx) = mpsc::channel(2);
        running.send_rx = send_rx;
        send_tx
            .try_send(WebSocketOutboundEvent::SendBytes(PayloadBytes::from(
                Bytes::from_static(b"final"),
            )))
            .expect("queue reply");
        send_tx
            .try_send(WebSocketOutboundEvent::Close {
                code: close_code::PROTOCOL_ERROR,
                reason: None,
            })
            .expect("queue close");
        drop(send_tx);

        let mut transport = RecordingHandshakeTransport {
            // A masked text frame already buffered when the driver starts.
            input: Bytes::from_static(b"\x81\x81\x01\x02\x03\x04y"),
            ..RecordingHandshakeTransport::default()
        };
        let (_shutdown_tx, shutdown) = watch::channel(ShutdownState::Running);
        let mut outcome =
            run_accepted_session(&mut transport, &mut running, AcceptedSessionConfig {
                max_message_size: None,
                per_message_deflate: false,
                keep_alive: None,
                shutdown,
            })
            .await
            .expect("session completes");
        drop(running);
        outcome.result.expect("peer data needs no receiver");
        assert_eq!(outcome.rx_bytes, 1);
        assert_eq!(transport.wire.as_slice(), b"\x82\x05final");
        let close = take_pending_close_frame(&mut outcome.state, &mut transport.frame_buf)
            .expect("encode close")
            .expect("app close");
        assert_eq!(&close[..], b"\x88\x02\x03\xea");
    }

    #[tokio::test]
    #[cfg_attr(miri, ignore = "Miri cannot execute CPython FFI")]
    async fn unary_denial_response_collapses_into_final_response() {
        let mut transport = RecordingHandshakeTransport::default();
        let (recv_tx, _recv_rx) = websocket_inbound_channel(1, None);
        let (send_tx, send_rx) = mpsc::channel(1);
        let (send_state, send_buffer) = WebSocketSendState::new();
        assert!(matches!(
            send_state.push_or_forward(WebSocketOutboundEvent::HttpResponseBody {
                body: PayloadBytes::from(Bytes::from_static(b"denied")),
                more_body: false,
            }),
            WebSocketSendDisposition::Buffered
        ));
        let mut running_app = RunningWebSocketApp {
            recv_tx,
            send_state,
            send_buffer,
            send_rx,
            task: completed_app_task(&test_app(), Ok(())),
            deferred: None,
        };
        let _keep_sender_alive = send_tx;

        let (tx_bytes, app_finished) = drive_denial_response(
            &mut transport,
            final_status(status_code::FORBIDDEN),
            Vec::new(),
            ResponseConnectionDirective::default(),
            &mut running_app,
            &std::sync::Arc::default(),
        )
        .await
        .expect("unary denial response is emitted");

        assert_eq!(tx_bytes, 6);
        assert!(!app_finished);
        assert_eq!(transport.calls, ["send_final_denial_response", "flush"]);
        assert_eq!(transport.final_bodies, [Bytes::from_static(b"denied")]);
    }

    #[tokio::test]
    #[cfg_attr(miri, ignore = "Miri cannot execute CPython FFI")]
    async fn forwarded_denial_body_precedes_app_completion() {
        let mut transport = RecordingHandshakeTransport::default();
        let status = final_status(HttpStatusCode::new(401).expect("401 is a valid status"));
        let (recv_tx, _recv_rx) = websocket_inbound_channel(1, None);
        let (send_tx, send_rx) = mpsc::channel(1);
        let (send_state, send_buffer) = WebSocketSendState::new();
        assert!(matches!(
            send_state.push_or_forward(WebSocketOutboundEvent::HttpResponseStart {
                status,
                headers: ResponseHeaders::new(),
                directive: ResponseConnectionDirective::default(),
            }),
            WebSocketSendDisposition::Buffered
        ));
        send_buffer
            .take_ready()
            .expect("the handshake start consumed the inline event");
        let body = match send_state.push_or_forward(WebSocketOutboundEvent::HttpResponseBody {
            body: PayloadBytes::from(Bytes::from_static(b"denied")),
            more_body: false,
        }) {
            WebSocketSendDisposition::Forward(event) => event,
            WebSocketSendDisposition::Buffered | WebSocketSendDisposition::Closed => {
                unreachable!("the second handshake event must enter the bounded channel")
            },
        };
        send_tx
            .try_send(body)
            .expect("the forwarded denial body fits the empty bounded channel");
        let mut running_app = RunningWebSocketApp {
            recv_tx,
            send_state,
            send_buffer,
            send_rx,
            task: completed_app_task(&test_app(), Ok(())),
            deferred: None,
        };
        let _keep_sender_alive = send_tx;

        let (tx_bytes, app_finished) = drive_denial_response(
            &mut transport,
            status,
            ResponseHeaders::new(),
            ResponseConnectionDirective::default(),
            &mut running_app,
            &std::sync::Arc::default(),
        )
        .await
        .expect("the forwarded unary denial body is emitted");

        assert_eq!(tx_bytes, 6);
        assert!(!app_finished);
        assert_eq!(transport.calls, ["send_final_denial_response", "flush"]);
        assert_eq!(transport.final_bodies, [Bytes::from_static(b"denied")]);
    }

    #[tokio::test]
    #[cfg_attr(miri, ignore = "Miri cannot execute CPython FFI")]
    async fn empty_denial_response_finishes_as_final_response_when_app_ends() {
        let mut transport = RecordingHandshakeTransport::default();
        let (recv_tx, _recv_rx) = websocket_inbound_channel(1, None);
        let (send_tx, send_rx) = mpsc::channel(1);
        let (send_state, send_buffer) = WebSocketSendState::new();
        let mut running_app = RunningWebSocketApp {
            recv_tx,
            send_state,
            send_buffer,
            send_rx,
            task: completed_app_task(&test_app(), Ok(())),
            deferred: None,
        };
        let _keep_sender_alive = send_tx;

        let (tx_bytes, app_finished) = drive_denial_response(
            &mut transport,
            final_status(status_code::FORBIDDEN),
            Vec::new(),
            ResponseConnectionDirective::default(),
            &mut running_app,
            &std::sync::Arc::default(),
        )
        .await
        .expect("empty denial response is emitted");

        assert_eq!(tx_bytes, 0);
        assert!(app_finished);
        assert_eq!(transport.calls, ["send_final_denial_response", "flush"]);
        assert_eq!(transport.final_bodies, [Bytes::new()]);
    }

    #[tokio::test]
    #[cfg_attr(miri, ignore = "Miri cannot execute CPython FFI")]
    async fn incomplete_denial_response_aborts_transport_when_app_ends() {
        let mut transport = RecordingHandshakeTransport::default();
        let (recv_tx, _recv_rx) = websocket_inbound_channel(1, None);
        let (send_tx, send_rx) = mpsc::channel(1);
        let (send_state, send_buffer) = WebSocketSendState::new();
        assert!(matches!(
            send_state.push_or_forward(WebSocketOutboundEvent::HttpResponseBody {
                body: PayloadBytes::from(Bytes::from_static(b"denied")),
                more_body: true,
            }),
            WebSocketSendDisposition::Buffered
        ));
        let mut running_app = RunningWebSocketApp {
            recv_tx,
            send_state,
            send_buffer,
            send_rx,
            task: completed_app_task(&test_app(), Ok(())),
            deferred: None,
        };
        let _keep_sender_alive = send_tx;

        let err = drive_denial_response(
            &mut transport,
            final_status(status_code::FORBIDDEN),
            Vec::new(),
            ResponseConnectionDirective::default(),
            &mut running_app,
            &std::sync::Arc::default(),
        )
        .await
        .expect_err("incomplete denial response is rejected");

        assert!(matches!(
            err.kind(),
            ErrorKind::HttpResponse(HttpResponseError::AppReturnedWithoutCompletingResponse)
        ));
        // Each applied batch ends with a flush, so a streamed denial body
        // reaches the client instead of waiting in the write buffer.
        assert_eq!(transport.calls, [
            "start_denial_response",
            "send_denial_body",
            "flush",
            "abort_denial_response",
            "flush"
        ]);
        assert_eq!(transport.body_chunks, [Bytes::from_static(b"denied")]);
        drop(running_app);
    }

    #[tokio::test]
    #[cfg_attr(miri, ignore = "Miri cannot execute CPython FFI")]
    async fn denial_response_with_buffered_body_can_be_dropped() {
        let mut transport = RecordingHandshakeTransport::default();
        let (recv_tx, _recv_rx) = websocket_inbound_channel(1, None);
        let (send_tx, send_rx) = mpsc::channel(1);
        let (send_state, send_buffer) = WebSocketSendState::new();
        assert!(matches!(
            send_state.push_or_forward(WebSocketOutboundEvent::HttpResponseBody {
                body: PayloadBytes::from(Bytes::from_static(b"denied")),
                more_body: false,
            }),
            WebSocketSendDisposition::Buffered
        ));
        let mut running_app = RunningWebSocketApp {
            recv_tx,
            send_state,
            send_buffer,
            send_rx,
            task: pending_app_task(&test_app()),
            deferred: None,
        };
        let _keep_sender_alive = send_tx;

        let signal = std::sync::Arc::default();
        let future = drive_denial_response(
            &mut transport,
            final_status(status_code::FORBIDDEN),
            Vec::new(),
            ResponseConnectionDirective::default(),
            &mut running_app,
            &signal,
        );

        drop(future);
        running_app.task.abort();
        drop(running_app);
    }
}
