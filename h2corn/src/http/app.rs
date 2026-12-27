mod buffered;

use std::future::poll_fn;
use std::io;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll, Waker};

use bytes::Bytes;
use http::Method;
use tokio::sync::mpsc;

use crate::app_call::AppCallArgs;
use crate::bridge::RequestInputShared;
use crate::error::H2CornError;
pub(crate) use crate::http::app::buffered::{
    AdmittedHttpOutboundEvent, CompleteSendOutcome, CompleteSendWaiter, FinishedRegistration,
    HttpSendBuffer, HttpSendDisposition, HttpSendGate, HttpSendState, outbound_charge,
};
use crate::http::response::{
    HttpResponseTransport, ResponseActions, ResponseController, apply_admitted_http_event,
    apply_http_event, finalize_response,
};
use crate::log::{HttpAccessLogState, ResponseLogState};
use crate::runtime::{RequestAdmission, RequestContext, StreamInput, start_app_call};

pub(crate) enum HttpRequestBody {
    NoBody,
    Single(Bytes),
    Stream {
        rx: mpsc::Receiver<StreamInput>,
        disconnect: Arc<RequestInputShared>,
    },
}

/// Poll an app driver exactly once without yielding to the scheduler.
///
/// Connection protocols use this before work that can reject synchronously,
/// ensuring the admitted app call has been handed to its loop while retaining
/// normal concurrent driving once it suspends.
pub(crate) fn poll_app_task_once<F>(mut task: Pin<&mut F>) -> Poll<F::Output>
where
    F: Future,
{
    let waker = Waker::noop();
    let mut cx = Context::from_waker(waker);
    task.as_mut().poll(&mut cx)
}

/// Own the application, response and cancellation log through request teardown.
/// H1 watches the peer; H2 delegates peer loss to stream-task cancellation
/// and specializes this with a never-ready future.
#[expect(
    clippy::significant_drop_tightening,
    reason = "access_log and app_task deliberately stay alive across response driving so drop order logs and cancels on teardown"
)]
pub(crate) async fn run_http_request<T: HttpResponseTransport>(
    ctx: Box<RequestContext>,
    request_body: HttpRequestBody,
    admission: RequestAdmission,
    transport: &mut T,
    read_body_bytes: impl Fn() -> u64,
    peer_lost: impl Future<Output = io::Error> + Send,
) -> Result<(), H2CornError> {
    let mut access_log = HttpAccessLogState::new(&ctx, read_body_bytes);
    let response_log = &mut access_log.response;
    let head_only = ctx.request.method == Method::HEAD;
    let mut controller = ResponseController::new(head_only, ctx.request.accepts_trailers());
    let shard = ctx.connection.app.pick_shard();
    if let Some(table) = shard.static_responses.get()
        && matches!(request_body, HttpRequestBody::NoBody)
        && let Some(reply) = table.lookup(&ctx)
    {
        // Admission remains live through delivery, including H2 byte credit
        // and completion accounting. Never retry a failed write via the app.
        return watch_peer(
            async {
                let mut actions = ResponseActions::new();
                for event in reply.events() {
                    apply_http_event(
                        &mut controller,
                        transport,
                        &mut actions,
                        response_log,
                        event,
                    )
                    .await?;
                }
                finalize_response(
                    &mut controller,
                    transport,
                    &mut actions,
                    response_log,
                    Ok(()),
                )
                .await
            },
            peer_lost,
        )
        .await;
    }
    let input = match &request_body {
        HttpRequestBody::Stream { disconnect, .. } => Some(Arc::clone(disconnect)),
        HttpRequestBody::NoBody | HttpRequestBody::Single(_) => None,
    };
    let (send_state, mut send_buffer) = transport.new_http_send_state(input);
    // Even HEAD can wait for file credit. Only an action committing final
    // headers, not a body event under measurement, arms a writer abort.
    let failure = send_state.failure_notification();
    let app_task = start_app_call(
        shard,
        Arc::clone(&ctx.connection),
        AppCallArgs::http(ctx, request_body, send_state),
        admission,
        failure,
    );
    tokio::pin!(app_task);
    let app = app_task.as_mut();
    // Dropping the response first closes pending receives before the app
    // guard queues Task.cancel() on its Python loop.
    let response = async move {
        drive_response(
            &mut controller,
            &mut send_buffer,
            &mut ResponseActions::new(),
            app,
            transport,
            response_log,
        )
        .await
    };
    watch_peer(response, peer_lost).await
}

async fn watch_peer(
    response: impl Future<Output = Result<(), H2CornError>>,
    peer_lost: impl Future<Output = io::Error>,
) -> Result<(), H2CornError> {
    tokio::pin!(response, peer_lost);
    poll_fn(|cx| match response.as_mut().poll(cx) {
        Poll::Ready(result) => Poll::Ready(result),
        Poll::Pending => peer_lost.as_mut().poll(cx).map(|err| Err(err.into())),
    })
    .await
}

async fn drive_response<T, F>(
    response: &mut ResponseController,
    send_buffer: &mut HttpSendBuffer,
    actions: &mut ResponseActions,
    mut app_task: Pin<&mut F>,
    transport: &mut T,
    response_log: &mut ResponseLogState,
) -> Result<(), H2CornError>
where
    T: HttpResponseTransport,
    F: Future<Output = Result<(), H2CornError>> + Send,
{
    loop {
        if response.is_complete() {
            // The response is terminal but the app task may still be running.
            // Reject and wake any later send before awaiting that task; events
            // accepted before closure remain drainable by `finish_response`.
            send_buffer.flushed_inline();
            send_buffer.close_outbound();
            break;
        }

        // Completion owns draining every already-admitted send below.
        // Looking at the app first avoids an extra buffer wait when the
        // common single-body response and app return arrive together.
        let next = poll_fn(|cx| match app_task.as_mut().poll(cx) {
            Poll::Ready(result) => Poll::Ready(Err(result)),
            Poll::Pending => send_buffer.poll_ready(Some(cx)).map(Ok),
        })
        .await;
        match next {
            Ok(Some(event)) => {
                if let Err(err) = apply_admitted_http_event(
                    response,
                    transport,
                    actions,
                    response_log,
                    Some(send_buffer),
                    event,
                )
                .await
                {
                    if !send_buffer.close_send_gate() && err.is_writer_closed() {
                        // The writer retired during this handoff. The request
                        // owner still settles the pending receive and task.
                        return app_task.await;
                    }
                    let error = match poll_app_task_once(app_task.as_mut()) {
                        Poll::Ready(Err(app_error)) => app_error,
                        Poll::Ready(Ok(())) | Poll::Pending => err,
                    };
                    return finalize_response(
                        response,
                        transport,
                        actions,
                        response_log,
                        Err(error),
                    )
                    .await;
                }
            },
            Ok(None) => break,
            Err(app_result) => {
                return finish_response(
                    response,
                    send_buffer,
                    actions,
                    app_result,
                    transport,
                    response_log,
                )
                .await;
            },
        }
    }

    finish_response(
        response,
        send_buffer,
        actions,
        app_task.await,
        transport,
        response_log,
    )
    .await
}

async fn finish_response<T>(
    response: &mut ResponseController,
    send_buffer: &mut HttpSendBuffer,
    actions: &mut ResponseActions,
    app_result: Result<(), H2CornError>,
    transport: &mut T,
    response_log: &mut ResponseLogState,
) -> Result<(), H2CornError>
where
    T: HttpResponseTransport,
{
    while let Some(event) = send_buffer.take_ready() {
        if response.is_complete() {
            // Reached only by events admitted before the send gate closed --
            // a later send is now rejected at admission instead. Draining
            // rather than applying them keeps an otherwise reusable H1
            // connection, or a sibling H2 stream, out of the blast radius.
            continue;
        }
        if let Err(err) = apply_admitted_http_event(
            response,
            transport,
            actions,
            response_log,
            Some(send_buffer),
            event,
        )
        .await
        {
            if !send_buffer.close_send_gate() && err.is_writer_closed() {
                return app_result;
            }
            return finalize_response(
                response,
                transport,
                actions,
                response_log,
                Err(app_result.err().unwrap_or(err)),
            )
            .await;
        }
    }
    if !send_buffer.close_send_gate() {
        // Sending to a reset stream raises SendAfterCloseError. A normal
        // return then is not a missing final body. Keep actual app errors.
        return app_result;
    }
    finalize_response(response, transport, actions, response_log, app_result).await
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::time::Duration;

    use bytes::Bytes;
    use tokio::sync::{Notify, oneshot};
    use tokio::time::timeout;

    use super::{HttpSendDisposition, HttpSendState, drive_response};
    use crate::bridge::{HttpOutboundEvent, PayloadBytes};
    use crate::error::{ErrorKind, H2CornError, HttpResponseError};
    use crate::http::header::ResponseConnectionDirective;
    use crate::http::response::{
        HttpResponseTransport, ResponseAction, ResponseActions, ResponseController,
    };
    use crate::http::types::{FinalResponseStatus, ResponseHeaders, status_code};
    use crate::log::ResponseLogState;

    #[derive(Default)]
    struct RecordingTransport {
        calls: Vec<&'static str>,
    }

    struct FinalizationBarrierTransport {
        entered: Arc<Notify>,
        release: Arc<Notify>,
    }

    impl HttpResponseTransport for FinalizationBarrierTransport {
        fn log_format(&self) -> crate::config::LogFormat {
            crate::config::LogFormat::Text
        }

        async fn apply_response_action(
            &mut self,
            _action: ResponseAction,
        ) -> Result<(), H2CornError> {
            self.entered.notify_one();
            self.release.notified().await;
            Ok(())
        }

        async fn flush_buffered(&mut self) -> Result<(), H2CornError> {
            Ok(())
        }
    }

    impl HttpResponseTransport for RecordingTransport {
        fn log_format(&self) -> crate::config::LogFormat {
            crate::config::LogFormat::Text
        }

        async fn apply_response_action(
            &mut self,
            action: ResponseAction,
        ) -> Result<(), H2CornError> {
            self.calls.push(match action {
                ResponseAction::EarlyHint(_) => "early_hint",
                ResponseAction::Final { .. } => "final",
                ResponseAction::Start { .. } => "start",
                ResponseAction::Body(_) => "body",
                ResponseAction::File { .. } => "file",
                ResponseAction::Finish => "finish",
                ResponseAction::FinishWithTrailers(_) => "trailers",
                ResponseAction::InternalError => "internal_error",
                ResponseAction::AbortIncomplete => "abort",
            });
            Ok(())
        }

        async fn flush_buffered(&mut self) -> Result<(), H2CornError> {
            self.calls.push("flush");
            Ok(())
        }
    }

    fn streaming_response() -> ResponseController {
        let mut response = ResponseController::new(false, false);
        let mut applied = ResponseActions::new();
        response
            .handle_start(
                FinalResponseStatus::new(status_code::OK).expect("test status is final"),
                ResponseHeaders::new(),
                false,
                ResponseConnectionDirective::default(),
            )
            .expect("response starts");
        response
            .handle_body(
                &mut applied,
                PayloadBytes::from(Bytes::from_static(b"prefix")),
                true,
            )
            .expect("response enters streaming mode");
        response
    }

    async fn app_send(state: &HttpSendState, event: HttpOutboundEvent) -> bool {
        match state.push_or_forward(event) {
            HttpSendDisposition::Buffered | HttpSendDisposition::Sent => true,
            HttpSendDisposition::Backpressured(waiter) => waiter.send().await,
            HttpSendDisposition::Closed => false,
        }
    }

    fn body_event(body: &'static [u8], more_body: bool) -> HttpOutboundEvent {
        HttpOutboundEvent::Body {
            body: PayloadBytes::from(Bytes::from_static(body)),
            more_body,
        }
    }

    #[tokio::test]
    async fn immediate_post_terminal_sends_fail_while_driver_is_starved() {
        let mut response = ResponseController::new(false, false);
        let (send_state, mut send_buffer) = HttpSendState::new();
        assert!(send_buffer.take_ready().is_none());
        let app_task = async move {
            assert!(
                app_send(&send_state, HttpOutboundEvent::Start {
                    status: FinalResponseStatus::new(status_code::OK)
                        .expect("test status is final"),
                    headers: ResponseHeaders::new(),
                    trailers: false,
                    directive: ResponseConnectionDirective::default(),
                },)
                .await
            );
            assert!(app_send(&send_state, body_event(b"prefix", true)).await);
            assert!(app_send(&send_state, body_event(b"final", false)).await);
            for _ in 0..3 {
                assert!(!app_send(&send_state, body_event(b"extra", false)).await);
            }
            Ok(())
        };
        tokio::pin!(app_task);
        let mut actions = ResponseActions::new();
        let mut transport = RecordingTransport::default();
        let mut response_log = ResponseLogState::default();

        timeout(
            Duration::from_secs(1),
            drive_response(
                &mut response,
                &mut send_buffer,
                &mut actions,
                app_task.as_mut(),
                &mut transport,
                &mut response_log,
            ),
        )
        .await
        .expect("response completion cannot deadlock a buffered app send")
        .expect("post-terminal sends are rejected before the driver runs");
        // Flushes are batching, not contract: pinning where they land makes an
        // unrelated transport change red. What this guards is that the three
        // rejected sends produced no transport write of their own.
        let written: Vec<&str> = transport
            .calls
            .iter()
            .copied()
            .filter(|call| *call != "flush")
            .collect();
        assert_eq!(written, ["start", "body", "body", "finish"]);
    }

    #[tokio::test]
    async fn preterminal_contract_error_survives_logical_close() {
        let mut response = ResponseController::new(false, false);
        let (send_state, mut send_buffer) = HttpSendState::new();
        let start = || HttpOutboundEvent::Start {
            status: FinalResponseStatus::new(status_code::OK).expect("test status is final"),
            headers: ResponseHeaders::new(),
            trailers: false,
            directive: ResponseConnectionDirective::default(),
        };
        assert!(app_send(&send_state, start()).await);
        assert!(app_send(&send_state, start()).await);

        let mut actions = ResponseActions::new();
        let entered = Arc::new(Notify::new());
        let release = Arc::new(Notify::new());
        let mut transport = FinalizationBarrierTransport {
            entered: Arc::clone(&entered),
            release: Arc::clone(&release),
        };
        let mut response_log = ResponseLogState::default();
        let finalization = super::finish_response(
            &mut response,
            &mut send_buffer,
            &mut actions,
            Ok(()),
            &mut transport,
            &mut response_log,
        );
        let late_send = async {
            entered.notified().await;
            let rejected = matches!(
                send_state.push_or_forward(body_event(b"late", false)),
                HttpSendDisposition::Closed
            );
            release.notify_one();
            rejected
        };
        let (result, rejected) = tokio::join!(finalization, late_send);
        let err = result.expect_err("the queued duplicate start remains authoritative");
        assert!(matches!(
            err.kind(),
            ErrorKind::HttpResponse(HttpResponseError::StartAlreadyReceived)
        ));
        assert!(
            rejected,
            "error finalization closes the application send gate"
        );
    }

    struct NoWriterAbort;

    impl crate::runtime::ApplicationFailure for NoWriterAbort {
        fn application_failed(&self) {
            panic!("no writer abort expected");
        }
    }

    #[rstest::rstest]
    #[case::before_flush(false)]
    #[case::after_flush(true)]
    #[tokio::test]
    async fn file_handoff_survives_driver_teardown_only_after_flush(#[case] flushed: bool) {
        let (send, mut buffer) =
            HttpSendState::with_control(None, None, Some(Arc::new(NoWriterAbort)));
        let file = tempfile::NamedTempFile::new().unwrap();
        file.as_file().set_len(1 << 20).unwrap();
        let (tx, mut rx) = oneshot::channel();
        assert!(
            app_send(&send, HttpOutboundEvent::Start {
                status: FinalResponseStatus::new(status_code::OK).unwrap(),
                headers: ResponseHeaders::new(),
                trailers: false,
                directive: ResponseConnectionDirective::default(),
            })
            .await
        );
        assert!(
            app_send(&send, HttpOutboundEvent::PathSend {
                path: file.path().to_owned(),
                written: Some(tx),
            })
            .await
        );
        let entered = Arc::new(Notify::new());
        let mut transport = FinalizationBarrierTransport {
            entered: Arc::clone(&entered),
            release: Arc::new(Notify::new()),
        };
        let gate = buffer.send_gate().upgrade().unwrap();
        let mut controller = ResponseController::new(false, false);
        let mut actions = ResponseActions::new();
        let mut log = ResponseLogState::default();
        {
            let app = std::pin::pin!(std::future::pending());
            let mut driver = std::pin::pin!(drive_response(
                &mut controller,
                &mut buffer,
                &mut actions,
                app,
                &mut transport,
                &mut log,
            ));
            tokio::select! {
                result = &mut driver => panic!("no transfer pending: {result:?}"),
                () = entered.notified() => {},
            }
            if flushed {
                gate.response_flushed();
            }
        }
        assert_eq!(
            rx.try_recv(),
            if flushed {
                Ok(())
            } else {
                Err(oneshot::error::TryRecvError::Closed)
            }
        );
    }

    #[rstest::rstest]
    #[case::producer_failed_first(true)]
    #[case::cancelled_during_teardown(false)]
    #[tokio::test]
    async fn producer_cannot_withdraw_the_drivers_error(#[case] failed_first: bool) {
        let (send, mut buffer) =
            HttpSendState::with_control(None, None, Some(Arc::new(NoWriterAbort)));
        for _ in 0..2 {
            assert!(
                app_send(&send, HttpOutboundEvent::Start {
                    status: FinalResponseStatus::new(status_code::OK).unwrap(),
                    headers: ResponseHeaders::new(),
                    trailers: false,
                    directive: ResponseConnectionDirective::default(),
                })
                .await
            );
        }
        // All three events fit before the driver runs. The third cannot
        // commit a response the controller rejects at the second.
        assert!(app_send(&send, body_event(b"too late", false)).await);
        let failure = send.failure_notification().unwrap();
        let task = async {
            if failed_first {
                failure.application_failed();
                Err(std::io::Error::other("application failed").into())
            } else {
                std::future::pending().await
            }
        };
        let mut transport = RecordingTransport::default();
        drive_response(
            &mut ResponseController::new(false, false),
            &mut buffer,
            &mut ResponseActions::new(),
            std::pin::pin!(task),
            &mut transport,
            &mut ResponseLogState::default(),
        )
        .await
        .expect_err("duplicate start or application error");
        // The writer can even flush the driver's 500 before teardown. It
        // must not acknowledge the discarded body or spare the pending task.
        buffer.send_gate().upgrade().unwrap().response_flushed();
        assert!(!buffer.flushed());
        drop(buffer);
        if !failed_first {
            failure.application_failed();
        }
        assert_eq!(transport.calls, ["internal_error", "flush"]);
    }

    #[tokio::test]
    async fn driver_finalization_closes_send_gate_before_transport_await() {
        let mut response = ResponseController::new(false, false);
        let (send_state, mut send_buffer) = HttpSendState::new();
        assert!(
            app_send(&send_state, HttpOutboundEvent::Start {
                status: FinalResponseStatus::new(status_code::OK).expect("test status is final"),
                headers: ResponseHeaders::new(),
                trailers: false,
                directive: ResponseConnectionDirective::default(),
            })
            .await
        );

        let entered = Arc::new(Notify::new());
        let release = Arc::new(Notify::new());
        let mut transport = FinalizationBarrierTransport {
            entered: Arc::clone(&entered),
            release: Arc::clone(&release),
        };
        let mut actions = ResponseActions::new();
        let mut response_log = ResponseLogState::default();
        let finalization = super::finish_response(
            &mut response,
            &mut send_buffer,
            &mut actions,
            Ok(()),
            &mut transport,
            &mut response_log,
        );
        let late_send = async {
            entered.notified().await;
            let rejected = matches!(
                send_state.push_or_forward(body_event(b"late", false)),
                HttpSendDisposition::Closed
            );
            release.notify_one();
            rejected
        };
        let (result, rejected) = tokio::join!(finalization, late_send);

        result.expect("driver-induced completion finishes");
        assert!(
            rejected,
            "the bridge maps this closed disposition to SendAfterCloseError"
        );
    }

    #[rstest::rstest]
    #[case::normal_return(false)]
    #[case::failed_app(true)]
    #[tokio::test]
    async fn app_return_after_transport_retirement_owes_no_final_body(#[case] failed: bool) {
        let (send, mut buffer) = HttpSendState::new();
        let mut transport = RecordingTransport::default();
        assert!(app_send(&send, body_event(b"queued", true)).await);
        buffer.retire();
        let result = super::finish_response(
            &mut streaming_response(),
            &mut buffer,
            &mut ResponseActions::new(),
            if failed {
                Err(HttpResponseError::StartAlreadyReceived.into())
            } else {
                Ok(())
            },
            &mut transport,
            &mut ResponseLogState::default(),
        )
        .await;
        if failed {
            assert!(matches!(
                result.unwrap_err().kind(),
                ErrorKind::HttpResponse(HttpResponseError::StartAlreadyReceived)
            ));
        } else {
            result.expect("disconnect is not an incomplete application response");
        }
        assert!(transport.calls.is_empty());
    }

    #[tokio::test]
    async fn normal_final_send_and_app_return_still_finish_in_order() {
        let mut response = streaming_response();
        let (send_state, mut send_buffer) = HttpSendState::new();
        assert!(send_buffer.take_ready().is_none());
        let app_task = async move {
            assert!(app_send(&send_state, body_event(b"final", false)).await);
            Ok(())
        };
        tokio::pin!(app_task);
        let mut actions = ResponseActions::new();
        let mut transport = RecordingTransport::default();
        let mut response_log = ResponseLogState::default();

        drive_response(
            &mut response,
            &mut send_buffer,
            &mut actions,
            app_task.as_mut(),
            &mut transport,
            &mut response_log,
        )
        .await
        .expect("normal final send completes");

        assert!(response.is_complete());
        // The trailing flush is what makes each applied batch visible to the
        // client before the application awaits again.
        assert_eq!(transport.calls, ["body", "finish", "flush"]);
    }
}
