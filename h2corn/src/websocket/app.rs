use std::mem;
use std::sync::Arc;
use std::time::Duration;

use tokio::sync::mpsc;
use tokio::time::timeout;

use crate::app_call::AppCallArgs;
use crate::bridge::{
    WEBSOCKET_OUTBOUND_QUEUE_CAPACITY, WebSocketDisconnect, WebSocketInboundSender,
    WebSocketOutboundEvent, WebSocketSendBuffer, WebSocketSendState, websocket_inbound_channel,
};
use crate::error::H2CornError;
use crate::http::types::BytesStr;
use crate::pyloop::SlotFuture;
use crate::runtime::{RequestTaskGuard, start_app_call};
use crate::websocket::WebSocketCloseCode;
use crate::websocket::session::WebSocketContext;

/// The app task, encapsulated so session code can never race or misuse the
/// raw future: completion is only observable through methods that
/// uphold two invariants — the handle is never polled again after
/// completing, and (via [`RunningWebSocketApp::next_handshake_step`])
/// buffered outbound events always win over task completion, because the
/// app's sends happen-before its return.
pub(super) struct WebSocketAppTask {
    state: WebSocketAppTaskState,
}

/// Exclusive ownership states for the application's Python task.
///
/// A raw handle and a joined outcome cannot coexist, and a surfaced or
/// aborted task cannot accidentally be polled again.
enum WebSocketAppTaskState {
    Running(SlotFuture<Result<(), H2CornError>, RequestTaskGuard>),
    Joined(Result<(), H2CornError>),
    Settled,
}

impl WebSocketAppTask {
    pub(super) const fn new(task: SlotFuture<Result<(), H2CornError>, RequestTaskGuard>) -> Self {
        Self {
            state: WebSocketAppTaskState::Running(task),
        }
    }

    /// True once the task's completion has been observed by a join; used as
    /// a `select!` branch guard so the handle is never re-polled.
    pub(super) const fn is_joined(&self) -> bool {
        match self.state {
            WebSocketAppTaskState::Running(_) => false,
            WebSocketAppTaskState::Joined(_) | WebSocketAppTaskState::Settled => true,
        }
    }

    /// Wait for the task and store its outcome. Callers surface the result
    /// via [`Self::take_outcome`] or [`Self::settle`] — after draining any
    /// outbound events the app sent before returning.
    pub(super) async fn join_store(&mut self) {
        let result = match &mut self.state {
            WebSocketAppTaskState::Running(task) => task.await,
            WebSocketAppTaskState::Joined(_) | WebSocketAppTaskState::Settled => {
                debug_assert!(false, "app task joined twice");
                return;
            },
        };
        self.state = WebSocketAppTaskState::Joined(result);
    }

    pub(super) fn take_outcome(&mut self) -> Option<Result<(), H2CornError>> {
        match mem::replace(&mut self.state, WebSocketAppTaskState::Settled) {
            WebSocketAppTaskState::Joined(outcome) => Some(outcome),
            state @ (WebSocketAppTaskState::Running(_) | WebSocketAppTaskState::Settled) => {
                self.state = state;
                None
            },
        }
    }

    /// Surface the app result: a stored outcome first, otherwise wait up to
    /// `grace` for completion, aborting on timeout.
    pub(super) async fn settle(&mut self, grace: Duration) -> Result<(), H2CornError> {
        match mem::replace(&mut self.state, WebSocketAppTaskState::Settled) {
            WebSocketAppTaskState::Joined(outcome) => return outcome,
            WebSocketAppTaskState::Settled => return Ok(()),
            WebSocketAppTaskState::Running(task) => {
                self.state = WebSocketAppTaskState::Running(task);
            },
        }

        let result = match &mut self.state {
            WebSocketAppTaskState::Running(task) => timeout(grace, task).await,
            WebSocketAppTaskState::Joined(_) | WebSocketAppTaskState::Settled => {
                unreachable!("running state was restored above")
            },
        };
        self.state = WebSocketAppTaskState::Settled;
        result.unwrap_or(Ok(()))
    }

    /// Abandon the task. Dropping its slot queues cancellation on the owning
    /// Python loop; the slot's admission guard lives through the done callback.
    pub(super) fn abort(&mut self) {
        self.state = WebSocketAppTaskState::Settled;
    }
}

/// One arbitration step between the handshake send buffer and app
/// completion. Buffered events always win: an event the app sent just
/// before returning is visible by the time completion is observed.
pub(super) enum AppStep {
    Event(WebSocketOutboundEvent),
    /// The app finished with this result and the buffer is empty. Terminal.
    Done(Result<(), H2CornError>),
}

pub(super) struct RunningWebSocketApp {
    pub(super) recv_tx: WebSocketInboundSender,
    pub(super) send_state: WebSocketSendState,
    pub(super) send_buffer: WebSocketSendBuffer,
    pub(super) send_rx: mpsc::Receiver<WebSocketOutboundEvent>,
    pub(super) task: WebSocketAppTask,
    /// A channel event held back because the buffered first event outranks it.
    pub(super) deferred: Option<WebSocketOutboundEvent>,
}

impl RunningWebSocketApp {
    pub(super) fn close_outbound(&mut self) {
        self.send_state.close();
        self.send_rx.close();
    }

    /// End both directions before waiting for the application. An ASGI
    /// reader may be the very task we need to finish, including on denial.
    pub(super) fn disconnect(&mut self, code: WebSocketCloseCode, reason: BytesStr) {
        self.close_outbound();
        self.recv_tx
            .disconnect(WebSocketDisconnect { code, reason });
    }

    /// Fatal errors abandon the app rather than joining it. Queue cancellation
    /// first: resuming the task with a disconnect just before abandonment can
    /// make a framework's disconnect exception unraisable. Independent readers
    /// still receive the terminal event. Normal peer Close is not an abort.
    pub(super) fn abort_session(&mut self, code: WebSocketCloseCode, reason: BytesStr) {
        self.close_outbound();
        self.task.abort();
        self.recv_tx
            .disconnect(WebSocketDisconnect { code, reason });
    }

    /// Order a channel event behind the buffered first event.
    ///
    /// The producer fills the buffer under the same lock that flips the stream
    /// to forwarding, so an event on the channel proves the first one is
    /// already buffered. Reading the buffer before that push and the channel
    /// after the next send would otherwise hand the session a later event as
    /// the handshake: a close is then answered 403, and a denial body parses
    /// as an unexpected initial event and is answered 500 with no reason
    /// logged.
    fn ordered(&mut self, event: WebSocketOutboundEvent) -> AppStep {
        match self.send_buffer.take_ready() {
            Some(first) => {
                self.deferred = Some(event);
                AppStep::Event(first)
            },
            None => AppStep::Event(event),
        }
    }

    /// Report completion, unless the app published something on its way out.
    ///
    /// The task can be joined between the loop's read of the buffer and this
    /// check, so a bare `Done` here would drop an event the app did send.
    fn finished(&mut self) -> AppStep {
        if let Some(first) = self.send_buffer.take_ready() {
            return AppStep::Event(first);
        }
        if let Some(event) = self.deferred.take() {
            return AppStep::Event(event);
        }
        AppStep::Done(self.task.take_outcome().unwrap_or(Ok(())))
    }

    /// Next handshake-phase step; see [`AppStep`] for the ordering contract.
    pub(super) async fn next_handshake_step(&mut self) -> AppStep {
        loop {
            if let Some(event) = self.send_buffer.take_ready() {
                return AppStep::Event(event);
            }
            if let Some(event) = self.deferred.take() {
                return AppStep::Event(event);
            }
            match self.send_rx.try_recv() {
                Ok(event) => return self.ordered(event),
                Err(mpsc::error::TryRecvError::Empty) => {},
                // Once the app has dropped its sender, it cannot produce a
                // later event. Join it rather than selecting a permanently
                // ready closed receiver.
                Err(mpsc::error::TryRecvError::Disconnected) => {
                    if self.task.is_joined() {
                        return self.finished();
                    }
                    self.task.join_store().await;
                    continue;
                },
            }
            if self.task.is_joined() {
                return self.finished();
            }
            let mut received = None;
            tokio::select! {
                // The sender places the first handshake event inline before
                // forwarding later events, so preserve that producer order
                // when both sources became ready while this task was parked.
                biased;
                () = self.send_buffer.wait_ready() => {}
                event = self.send_rx.recv() => {
                    received = event;
                }
                () = self.task.join_store() => {}
            }
            if let Some(event) = received {
                return self.ordered(event);
            }
        }
    }
}

pub(super) fn start_websocket_app(
    ctx: WebSocketContext,
    inbound_byte_capacity: usize,
) -> RunningWebSocketApp {
    let WebSocketContext {
        request: ctx,
        admission,
        meta,
        shutdown,
        receive_signal,
    } = ctx;
    // The session took its own handle before starting the app. Dropped by
    // name rather than with `..`, which would keep it alive to end of scope.
    drop(shutdown);
    let (recv_tx, recv_rx) = websocket_inbound_channel(inbound_byte_capacity, receive_signal);
    let (send_tx, send_rx) = mpsc::channel(WEBSOCKET_OUTBOUND_QUEUE_CAPACITY);
    let (send_state, send_buffer) = WebSocketSendState::new();
    let connection = Arc::clone(&ctx.connection);
    let task_send_state = send_state.clone();

    let app_task = start_app_call(
        connection.app.pick_shard(),
        connection,
        AppCallArgs::websocket(
            ctx,
            meta.requested_subprotocols,
            recv_rx,
            task_send_state,
            send_tx,
        ),
        admission,
        None,
    );

    RunningWebSocketApp {
        recv_tx,
        send_state,
        send_buffer,
        send_rx,
        task: WebSocketAppTask::new(app_task),
        deferred: None,
    }
}

#[cfg(test)]
mod tests {
    use std::future::poll_fn;
    use std::sync::Arc;
    use std::task::Poll;
    use std::time::Duration;

    use pyo3::Python;

    use super::WebSocketAppTask;
    use crate::error::H2CornError;
    use crate::pyloop::{Shard, SlotFuture, TaskSlot};
    use crate::runtime::{AppRuntimeHandle, RequestTaskGuard, test_fixtures};

    fn test_app() -> AppRuntimeHandle {
        Python::initialize();
        Python::attach(test_fixtures::app_runtime)
    }

    fn completed_app_future(
        app: &AppRuntimeHandle,
        shard: &Shard,
    ) -> SlotFuture<Result<(), H2CornError>, RequestTaskGuard> {
        let slot = TaskSlot::with_guard(test_fixtures::request_task_guard(app));
        let future = Arc::clone(&slot).wait(Arc::clone(shard));
        slot.fill(Ok(()))
            .expect("completed websocket task slot accepts outcome");
        future
    }

    #[tokio::test(flavor = "current_thread")]
    #[cfg_attr(miri, ignore = "Miri cannot execute CPython FFI")]
    async fn joined_outcome_is_terminal_and_surfaced_once() {
        let app = test_app();
        let mut task = WebSocketAppTask::new(completed_app_future(&app, &app.main_shard()));
        assert!(!task.is_joined());
        task.join_store().await;
        assert!(task.is_joined());
        task.take_outcome()
            .expect("joined outcome is retained")
            .unwrap();
        assert!(task.take_outcome().is_none());
        task.settle(Duration::ZERO).await.unwrap();
        drop(task);
    }

    #[tokio::test(flavor = "current_thread")]
    #[cfg_attr(miri, ignore = "Miri cannot execute CPython FFI")]
    async fn abort_transitions_running_task_to_terminal_state() {
        let app = test_app();
        let slot = TaskSlot::with_guard(test_fixtures::request_task_guard(&app));
        let mut task = WebSocketAppTask::new(Arc::clone(&slot).wait(app.main_shard()));
        task.abort();
        assert!(task.is_joined());
        assert!(task.take_outcome().is_none());
        drop(task);
        drop(slot);
        app.wait_for_scoped_owners().await;
        drop(app);
    }

    #[tokio::test(flavor = "current_thread")]
    #[cfg_attr(miri, ignore = "Miri cannot execute CPython FFI")]
    async fn dropping_running_task_aborts_instead_of_detaching() {
        let app = test_app();
        let slot = TaskSlot::with_guard(test_fixtures::request_task_guard(&app));
        let task = WebSocketAppTask::new(Arc::clone(&slot).wait(app.main_shard()));
        drop(task);

        let mut settlement = Box::pin(app.wait_for_scoped_owners());
        let first_poll = poll_fn(|cx| Poll::Ready(settlement.as_mut().poll(cx))).await;
        assert!(
            first_poll.is_pending(),
            "dropping the owner must abandon the app task, not detach it"
        );

        drop(slot);
        settlement.await;
        drop(app);
    }
}
