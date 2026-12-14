use bytes::Bytes;
use tokio::sync::mpsc;

use crate::bridge::{HttpOutboundEvent, RequestBodyCounter, RequestInputShared};
use crate::config::{ResponseHeaderConfig, ServerConfig};
use crate::error::{ErrorExt as _, H2CornError, HttpResponseError};
use crate::h2::frame::{ErrorCode, StreamId};
use crate::h2::state::{Ingress, RequestTaskCancellation};
use crate::h2::websocket::handle_request as handle_websocket_request;
use crate::h2::writer::{WriterCommand, WriterCommandBatch};
use crate::h2::{H2WriterHandle, InboundStream, RequestSpawnContext};
use crate::http::app::{
    AdmittedHttpOutboundEvent, HttpRequestBody, HttpSendBuffer, HttpSendState, outbound_charge,
    run_http_request,
};
use crate::http::execution::{AppRequestInput, RequestExecution, prepare_request_execution};
use crate::http::planner::{RejectedResponse, plan_request};
use crate::http::policy::ResolvedRequestPolicy;
use crate::http::response::{
    FinalResponseBody, HttpResponseTransport, ResponseAction, ResponseActions, ResponseStart,
};
use crate::http::types::{RequestHead, ResponseHeaders, status_code};
use crate::runtime::{RequestAdmission, RequestContext, StreamInput};
use crate::websocket::{WebSocketContext, validate_websocket_request};

pub(super) struct H2HttpTransport<'a> {
    connection: &'a H2WriterHandle,
    stream_id: StreamId,
}

impl<'a> H2HttpTransport<'a> {
    pub(super) const fn new(connection: &'a H2WriterHandle, stream_id: StreamId) -> Self {
        Self {
            connection,
            stream_id,
        }
    }
}

struct H2HttpRequestContext {
    ctx: Box<RequestContext>,
    connection: H2WriterHandle,
    admission: RequestAdmission,
    input: AppRequestInput,
}

impl HttpResponseTransport for H2HttpTransport<'_> {
    fn log_format(&self) -> crate::config::LogFormat {
        self.connection.config().log_format
    }

    fn new_http_send_state(
        &self,
        input: Option<std::sync::Arc<RequestInputShared>>,
    ) -> (HttpSendState, HttpSendBuffer) {
        self.connection.http_send_state(self.stream_id, input)
    }

    async fn admit_outbound_event(
        &self,
        event: HttpOutboundEvent,
    ) -> Result<AdmittedHttpOutboundEvent, H2CornError> {
        // Same policy as the buffered send path, so the two cannot disagree
        // about what an event costs.
        let Some(charge) = outbound_charge(&event) else {
            return Ok(AdmittedHttpOutboundEvent::unbounded(event));
        };
        let credit = self
            .connection
            .acquire_response_credit(self.stream_id, charge)
            .await?;
        Ok(AdmittedHttpOutboundEvent::with_credit(event, credit))
    }

    async fn apply_response_action(&mut self, action: ResponseAction) -> Result<(), H2CornError> {
        if matches!(action, ResponseAction::AbortIncomplete) {
            self.connection.abort_response(self.stream_id);
            return Ok(());
        }
        let mut commands = WriterCommandBatch::new();
        append_response_action(
            self.stream_id,
            &mut commands,
            action,
            self.connection.config(),
        )?;
        self.connection
            .send_commands(self.stream_id, &mut commands)
            .await
    }

    async fn flush_buffered(&mut self) -> Result<(), H2CornError> {
        // Nothing to do: every action is handed to the connection's writer
        // task, which flushes once per batch it drains. There is no
        // per-response buffer held here.
        Ok(())
    }

    async fn apply_response_actions(
        &mut self,
        actions: &mut ResponseActions,
    ) -> Result<(), H2CornError> {
        if actions.is_empty() {
            return Ok(());
        }
        if actions
            .iter()
            .any(|action| matches!(action, ResponseAction::AbortIncomplete))
        {
            actions.clear();
            self.connection.abort_response(self.stream_id);
            return Ok(());
        }

        // One batch, one handoff to the writer task: the per-action default
        // would send each command on its own.
        let mut commands = WriterCommandBatch::new();
        for action in actions.drain(..) {
            append_response_action(
                self.stream_id,
                &mut commands,
                action,
                self.connection.config(),
            )?;
        }

        self.connection
            .send_commands(self.stream_id, &mut commands)
            .await
    }
}

/// Perform the common request planning, registration, and task launch without
/// suspension. Return a pre-admission rejection to the connection owner for
/// ordered output.
#[expect(
    clippy::significant_drop_tightening,
    reason = "the match transfers each prepared admission and input owner into its request task"
)]
pub(super) fn spawn_request_stream(
    stream_id: StreamId,
    request: RequestHead,
    end_stream: bool,
    policy: ResolvedRequestPolicy,
    connection: &H2WriterHandle,
    mut context: RequestSpawnContext<'_>,
) -> Option<RejectedResponse> {
    let config = &context.connection.config;
    let content_length = request.content_length();
    let websocket = request
        .protocol_is_websocket()
        .then(|| validate_websocket_request(&request));
    let prepared = match plan_request(
        &request,
        websocket,
        end_stream,
        config.access_log,
        policy.limit_request_body_size,
    )
    .and_then(|plan| {
        prepare_request_execution(&context.connection.app, plan).ok_or_else(|| RejectedResponse {
            status: status_code::SERVICE_UNAVAILABLE,
            headers: ResponseHeaders::new(),
        })
    }) {
        Ok(prepared) => prepared,
        Err(rejection) => {
            register_inbound_stream(
                &mut context,
                stream_id,
                InboundStream::new(
                    None,
                    Ingress::http(content_length, None, ResolvedRequestPolicy {
                        limit_request_body_size: None,
                        ..policy
                    }),
                    end_stream,
                    config.http2.initial_stream_window_size.get(),
                ),
            );
            return Some(rejection);
        },
    };
    let request = RequestContext::new(std::sync::Arc::clone(context.connection), request);
    match prepared {
        RequestExecution::Http {
            mut admission,
            input,
        } => {
            context.tasks.track_admission(stream_id, &mut admission);
            let (input_tx, app_input) = input.split();
            let cancellation = app_input.disconnect_signal().map_or(
                RequestTaskCancellation::Immediate,
                RequestTaskCancellation::AfterPendingReceive,
            );
            register_inbound_stream(
                &mut context,
                stream_id,
                InboundStream::new(
                    input_tx,
                    Ingress::http(content_length, app_input.body_bytes_read(), policy),
                    end_stream,
                    config.http2.initial_stream_window_size.get(),
                ),
            );
            spawn_http_request(
                context.tasks,
                stream_id,
                cancellation,
                H2HttpRequestContext {
                    ctx: request,
                    connection: connection.clone(),
                    admission,
                    input: app_input,
                },
            );
        },
        RequestExecution::WebSocket {
            meta,
            admission,
            input,
        } => {
            let (input_tx, input_rx, _, receive_signal) = input.into_parts();
            register_inbound_stream(
                &mut context,
                stream_id,
                InboundStream::new(
                    Some(input_tx),
                    Ingress::WebSocket,
                    end_stream,
                    config.http2.initial_stream_window_size.get(),
                ),
            );
            spawn_websocket_request(
                context.tasks,
                WebSocketContext {
                    request,
                    admission,
                    meta,
                    shutdown: context.shutdown.clone(),
                    receive_signal: Some(receive_signal),
                },
                stream_id,
                input_rx,
                connection.clone(),
            );
        },
    }
    None
}

/// Keep construction of the sizeable HTTP task future behind a pointer at the
/// task-spawn boundary instead of embedding its state in the H2 connection's
/// poll frame. This deliberately pays one request-scoped allocation to bound
/// the long-lived connection task's stack footprint.
fn spawn_http_request(
    tasks: &mut super::state::RequestTasks,
    stream_id: StreamId,
    cancellation: RequestTaskCancellation,
    task: H2HttpRequestContext,
) {
    let log_format = task.ctx.connection.config.log_format;
    tasks.spawn(stream_id, cancellation, async move {
        crate::server::report_request_failure(
            log_format,
            Box::pin(handle_http_request(stream_id, task)).await,
        );
    });
}

/// As above, isolate the mutually exclusive WebSocket future construction so
/// the connection stack never reserves space for both request engines.
fn spawn_websocket_request(
    tasks: &mut super::state::RequestTasks,
    mut context: WebSocketContext,
    stream_id: StreamId,
    input: mpsc::Receiver<StreamInput>,
    connection: H2WriterHandle,
) {
    // WebSocket sessions are long-lived and their protocol future is much
    // larger than an ordinary HTTP request. One session-scoped box keeps that
    // rare state out of the H2 connection poll stack; Tokio's task allocation
    // then contains only the pointer.
    let cancellation = context
        .receive_signal
        .as_ref()
        .map_or(RequestTaskCancellation::Immediate, |signal| {
            RequestTaskCancellation::AfterPendingReceive(std::sync::Arc::clone(signal))
        });
    // Keep tunnel input live for the Close reply without retaining the
    // application concurrency permit for an extra network round trip.
    let session = context
        .admission
        .share_completion(tasks.reserve_completion(stream_id));
    let log_format = context.request.connection.config.log_format;
    tasks.spawn(stream_id, cancellation, async move {
        crate::server::report_request_failure(
            log_format,
            Box::pin(handle_websocket_request(
                context, stream_id, input, connection,
            ))
            .await,
        );
        drop(session);
    });
}

fn register_inbound_stream(
    context: &mut RequestSpawnContext<'_>,
    stream_id: StreamId,
    stream: InboundStream,
) {
    context.streams.insert(stream_id, stream);
}

async fn handle_http_request(
    stream_id: StreamId,
    task: H2HttpRequestContext,
) -> Result<(), H2CornError> {
    let mut transport = H2HttpTransport::new(&task.connection, stream_id);
    let (body, counter) = match task.input {
        AppRequestInput::Stream {
            rx,
            body_bytes_read,
            disconnect,
        } => (HttpRequestBody::Stream { rx, disconnect }, body_bytes_read),
        AppRequestInput::None => (HttpRequestBody::NoBody, None),
    };
    run_http_request(
        task.ctx,
        body,
        task.admission,
        &mut transport,
        move || counter.as_ref().map_or(0, RequestBodyCounter::load),
        std::future::pending(),
    )
    .await
}

fn push_final_response_commands(
    stream_id: StreamId,
    commands: &mut WriterCommandBatch,
    mut start: ResponseStart,
    body: FinalResponseBody,
    defaults: &ResponseHeaderConfig,
) {
    start.prepare_final(defaults, body.content_length());
    let (status, headers) = start.into_status_headers();
    match body {
        FinalResponseBody::Empty | FinalResponseBody::Suppressed { .. } => {
            commands.push_back(WriterCommand::SendHeaders {
                stream_id,
                status,
                headers,
                end_stream: true,
            });
        },
        FinalResponseBody::Bytes(body) => {
            let (data, credit) = body.into_parts();
            commands.push_back(WriterCommand::SendFinal {
                stream_id,
                status,
                headers,
                data,
                credit,
            });
        },
        FinalResponseBody::File(segment) => {
            commands.push_back(WriterCommand::SendHeaders {
                stream_id,
                status,
                headers,
                end_stream: false,
            });
            commands.push_back(WriterCommand::SendFile {
                stream_id,
                segment,
                end_stream: true,
            });
        },
    }
}

fn append_response_action(
    stream_id: StreamId,
    commands: &mut WriterCommandBatch,
    action: ResponseAction,
    config: &ServerConfig,
) -> Result<(), H2CornError> {
    match action {
        ResponseAction::EarlyHint(links) => {
            commands.push_back(WriterCommand::SendEarlyHint { stream_id, links });
        },
        ResponseAction::Final { mut start, body } => {
            if start.status() == status_code::UPGRADE_REQUIRED {
                return HttpResponseError::Http2UpgradeUnsupported.err();
            }
            start.strip_http2_only_fields();
            push_final_response_commands(
                stream_id,
                commands,
                start,
                body,
                &config.response_headers,
            );
        },
        ResponseAction::Start {
            mut start,
            measured_length,
            ..
        } => {
            if start.status() == status_code::UPGRADE_REQUIRED {
                return HttpResponseError::Http2UpgradeUnsupported.err();
            }
            // HTTP/2 frames trailers separately, so a measured body can still
            // advertise its exact length. Ordinary streams keep their checked
            // declaration, if any.
            let length = measured_length.or_else(|| start.declared_content_length());
            start.prepare_final(&config.response_headers, length);
            start.strip_http2_only_fields();
            let (status, headers) = start.into_status_headers();
            commands.push_back(WriterCommand::SendHeaders {
                stream_id,
                status,
                headers,
                end_stream: false,
            });
        },
        ResponseAction::Body(body) => {
            let (data, credit) = body.into_parts();
            commands.push_back(WriterCommand::SendData {
                stream_id,
                data,
                credit,
                end_stream: false,
            });
        },
        ResponseAction::File(segment) => commands.push_back(WriterCommand::SendFile {
            stream_id,
            segment,
            end_stream: false,
        }),
        ResponseAction::Finish => commands.push_back(WriterCommand::SendData {
            stream_id,
            data: Bytes::new().into(),
            credit: None,
            end_stream: true,
        }),
        ResponseAction::FinishWithTrailers(headers) => {
            commands.push_back(WriterCommand::SendTrailers { stream_id, headers });
        },
        ResponseAction::InternalError => commands.push_back(WriterCommand::SendHeaders {
            stream_id,
            status: status_code::INTERNAL_SERVER_ERROR,
            headers: ResponseHeaders::new(),
            end_stream: true,
        }),
        ResponseAction::AbortIncomplete => commands.push_back(WriterCommand::ResetStream {
            stream_id,
            error_code: ErrorCode::INTERNAL_ERROR,
        }),
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::io::Write as _;
    use std::sync::Arc;

    use super::{
        FinalResponseBody, H2HttpTransport, WriterCommand, WriterCommandBatch,
        push_final_response_commands,
    };
    use crate::bridge::HttpOutboundEvent;
    use crate::config::ResponseHeaderConfig;
    use crate::h2::frame::{ErrorCode, StreamId};
    use crate::h2::writer::{GatedWriter, ResponseClose, init_writer};
    use crate::http::app::HttpSendDisposition;
    use crate::http::header::ResponseConnectionDirective;
    use crate::http::response::{
        FileSegment, HttpResponseTransport as _, ResponseAction, ResponseStart,
    };
    use crate::http::types::{FinalResponseStatus, ResponseHeaders, status_code};
    use crate::runtime::test_fixtures;

    #[tokio::test]
    async fn retired_upgrade_stops_waiting_for_a_siblings_credit() {
        let (mut writer, connection) = init_writer(
            GatedWriter::new(usize::MAX, true),
            test_fixtures::server_config(),
            None,
        )
        .await
        .unwrap();
        let id = StreamId::new(1).unwrap();
        writer.register_stream(id, None);
        let budget = connection.response_byte_budget_ref();
        let size = budget.available();
        let held = budget.try_acquire(size).unwrap();
        {
            let mut pending = std::pin::pin!(connection.acquire_response_credit(id, 1));
            let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
            assert!(pending.as_mut().poll(&mut cx).is_pending());
            writer.reset_stream(id, ErrorCode::CANCEL).unwrap();
            // Another stream can keep all credit indefinitely. No WINDOW_UPDATE
            // or credit return may be needed to retire this request.
            assert!(matches!(
                pending.as_mut().poll(&mut cx),
                std::task::Poll::Ready(Err(_))
            ));
        }
        drop(held);
        assert_eq!(budget.available(), size);
    }

    #[rstest::rstest]
    #[case::reset(false)]
    #[case::abort_incomplete(true)]
    #[tokio::test]
    async fn retired_sender_cannot_reclaim_body_credit(#[case] abort_incomplete: bool) {
        use std::task::{Context, Waker};

        let (mut writer, connection) = init_writer(
            GatedWriter::new(usize::MAX, true),
            test_fixtures::server_config(),
            None,
        )
        .await
        .unwrap();
        let id = StreamId::new(1).unwrap();
        let sibling = StreamId::new(3).unwrap();
        writer.register_stream(id, None);
        writer.register_stream(sibling, None);
        let (send, _buffer) = H2HttpTransport::new(&connection, id).new_http_send_state(None);
        let (other, _other_buffer) =
            H2HttpTransport::new(&connection, sibling).new_http_send_state(None);
        let budget = connection.response_byte_budget_ref();
        let bytes = bytes::Bytes::from(vec![0; budget.available()]);
        let credit = budget.try_acquire(bytes.len()).unwrap();
        connection
            .send_data(id, bytes, credit, false)
            .await
            .unwrap();

        let body = || HttpOutboundEvent::Body {
            body: bytes::Bytes::from_static(b"x").into(),
            more_body: true,
        };
        let HttpSendDisposition::Backpressured(waiter) = send.push_or_forward(body()) else {
            panic!("queued DATA holds the connection's byte budget");
        };
        let mut pending = std::pin::pin!(waiter.send());
        let mut cx = Context::from_waker(Waker::noop());
        assert!(pending.as_mut().poll(&mut cx).is_pending());

        // The driver can stay alive while a pending receive settles. Reset
        // must close admission before discarding DATA wakes the byte waiter.
        if abort_incomplete {
            connection.abort_response(id);
        } else {
            writer.reset_stream(id, ErrorCode::CANCEL).unwrap();
        }
        assert!(!pending.await);
        assert!(matches!(
            send.push_or_forward(body()),
            HttpSendDisposition::Closed
        ));
        assert!(matches!(
            other.push_or_forward(body()),
            HttpSendDisposition::Buffered
        ));
    }

    #[tokio::test]
    async fn dropping_writer_wakes_sends_without_returning_sibling_credit() {
        let (mut writer, connection) = init_writer(
            GatedWriter::new(usize::MAX, true),
            test_fixtures::server_config(),
            None,
        )
        .await
        .unwrap();
        let id = StreamId::new(1).unwrap();
        writer.register_stream(id, None);
        let transport = H2HttpTransport::new(&connection, id);
        let (send, _buffer) = transport.new_http_send_state(None);
        let budget = connection.response_byte_budget_ref();
        let _held = budget.try_acquire(budget.available()).unwrap();
        let HttpSendDisposition::Backpressured(waiter) =
            send.push_or_forward(HttpOutboundEvent::Body {
                body: bytes::Bytes::from_static(b"x").into(),
                more_body: false,
            })
        else {
            panic!("a sibling holds all credit")
        };
        let mut pending = std::pin::pin!(waiter.send());
        let mut writer = Some(writer);
        // Drop the writer only after the send has armed its close signal.
        let blocked = std::future::poll_fn(|cx| {
            let poll = pending.as_mut().poll(cx);
            if let Some(writer) = writer.take() {
                assert!(poll.is_pending());
                drop(writer);
            }
            poll
        });
        assert!(
            !tokio::time::timeout(std::time::Duration::from_secs(1), blocked)
                .await
                .expect("writer drop must wake the byte waiter")
        );
        assert!(transport.new_http_send_state(None).0.is_closed());
    }

    #[tokio::test]
    async fn producer_failure_reaches_queued_output_after_send_buffer_teardown() {
        let target = GatedWriter::new(usize::MAX, true);
        let wire = Arc::clone(&target.0);
        let (mut writer, connection) =
            init_writer(target, Arc::new(test_fixtures::server_config_parts()), None)
                .await
                .unwrap();
        wire.lock().bytes.clear();
        let id = StreamId::new(1).unwrap();
        writer.register_stream(id, None);
        let (send, buffer) = {
            let mut transport = H2HttpTransport::new(&connection, id);
            let (send, buffer) = transport.new_http_send_state(None);
            for event in [
                HttpOutboundEvent::Start {
                    status: FinalResponseStatus::new(status_code::OK).unwrap(),
                    headers: ResponseHeaders::new(),
                    trailers: false,
                    directive: ResponseConnectionDirective::default(),
                },
                HttpOutboundEvent::Body {
                    body: bytes::Bytes::new().into(),
                    more_body: false,
                },
            ] {
                assert!(matches!(
                    send.push_or_forward(event),
                    HttpSendDisposition::Buffered | HttpSendDisposition::Sent
                ));
            }
            transport
                .apply_response_action(ResponseAction::Final {
                    start: ResponseStart::new(status_code::OK, ResponseHeaders::new()),
                    body: FinalResponseBody::Empty,
                })
                .await
                .unwrap();
            (send, buffer)
        };
        drop(connection);
        drop(buffer);
        send.failure_notification()
            .expect("HTTP/2 publishes producer failure independently of command admission")
            .application_failed();
        drop(send);
        writer.drain_app_writes().unwrap();
        writer.flush().await.unwrap();
        assert_eq!(writer.take_response_closes().as_slice(), &[(
            ResponseClose::ProducerFailed,
            id
        )]);
        drop(writer);
        assert_eq!(wire.lock().bytes.as_slice(), &[
            0, 0, 4, 3, 0, 0, 0, 0, 1, 0, 0, 0, 2
        ]);
    }

    #[test]
    fn final_file_response_batches_headers_then_pathsend() {
        let mut file = tempfile::NamedTempFile::new().unwrap();
        file.write_all(b"x").unwrap();

        let mut commands = WriterCommandBatch::new();
        push_final_response_commands(
            StreamId::new(1).unwrap(),
            &mut commands,
            ResponseStart::new(status_code::OK, ResponseHeaders::new()),
            FinalResponseBody::File(FileSegment::new(file.reopen().unwrap(), 0, 1, None)),
            &ResponseHeaderConfig::default(),
        );

        match commands
            .pop_front()
            .expect("file responses start with headers")
        {
            WriterCommand::SendHeaders {
                status,
                headers,
                end_stream,
                ..
            } => {
                assert_eq!(status, status_code::OK);
                assert!(!end_stream);
                // The header the peer actually receives, rather than a
                // scanner accessor that exists only to be asserted on.
                assert_eq!(
                    headers
                        .iter()
                        .find(|(name, _)| name.as_ref() == b"content-length")
                        .map(|(_, value)| value.as_ref()),
                    Some(b"1".as_slice())
                );
            },
            other @ (WriterCommand::SendFinal { .. }
            | WriterCommand::SendTrailers { .. }
            | WriterCommand::SendEarlyHint { .. }
            | WriterCommand::SendData { .. }
            | WriterCommand::SendWebSocketData { .. }
            | WriterCommand::SendFile { .. }
            | WriterCommand::SendReset { .. }
            | WriterCommand::ResetStream { .. }
            | WriterCommand::SendSettingsAck
            | WriterCommand::StopRequest(_)
            | WriterCommand::SendWindowUpdate { .. }
            | WriterCommand::PingAck(_)
            | WriterCommand::Goaway { .. }) => {
                panic!("expected headers before pathsend, got {other:?}")
            },
        }
        assert!(matches!(
            commands.pop_front(),
            Some(WriterCommand::SendFile { .. })
        ));
        assert!(commands.is_empty());
    }

    #[test]
    fn empty_final_response_keeps_single_end_stream_headers_command() {
        let mut commands = WriterCommandBatch::new();
        push_final_response_commands(
            StreamId::new(1).unwrap(),
            &mut commands,
            ResponseStart::new(status_code::OK, ResponseHeaders::new()),
            FinalResponseBody::Empty,
            &ResponseHeaderConfig::default(),
        );

        match commands
            .pop_front()
            .expect("empty responses send one headers frame")
        {
            WriterCommand::SendHeaders {
                headers,
                end_stream,
                ..
            } => {
                assert!(end_stream);
                // The header the peer actually receives, rather than a
                // scanner accessor that exists only to be asserted on.
                assert_eq!(
                    headers
                        .iter()
                        .find(|(name, _)| name.as_ref() == b"content-length")
                        .map(|(_, value)| value.as_ref()),
                    Some(b"0".as_slice())
                );
            },
            other @ (WriterCommand::SendFinal { .. }
            | WriterCommand::SendTrailers { .. }
            | WriterCommand::SendEarlyHint { .. }
            | WriterCommand::SendData { .. }
            | WriterCommand::SendWebSocketData { .. }
            | WriterCommand::SendFile { .. }
            | WriterCommand::SendReset { .. }
            | WriterCommand::ResetStream { .. }
            | WriterCommand::SendSettingsAck
            | WriterCommand::StopRequest(_)
            | WriterCommand::SendWindowUpdate { .. }
            | WriterCommand::PingAck(_)
            | WriterCommand::Goaway { .. }) => {
                panic!("expected one terminal headers command, got {other:?}")
            },
        }
        assert!(commands.is_empty());
    }
}
