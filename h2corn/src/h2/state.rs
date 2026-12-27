//! HTTP/2 connection admission, stream state and retained request-task ownership.

use std::collections::VecDeque;
use std::mem::replace;
use std::num::NonZeroU32;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll, Waker};
use std::time::{Duration, Instant};

use bytes::Bytes;
use tokio::sync::{mpsc, watch};
use tokio::task::{JoinError, JoinHandle};
use tokio::time::Instant as TokioInstant;

use crate::async_util::{CloseBudget, TryPush, try_push};
use crate::bridge::{RequestBodyCounter, RequestInputShared};
use crate::error::{H2CornError, unexpected_join_error};
use crate::h2::deadline::DeadlineQueue;
use crate::h2::frame::{self, FramePayloadLen, StreamId, WindowIncrement};
use crate::h2::request::{HeaderBlockTarget, HeaderLimits, PendingHeaderBlock};
use crate::h2::stream_map::{InlineStreamMap, OccupiedStreamEntry};
use crate::h2::writer::{H2WriterHandle, WriterState};
use crate::hpack::Decoder;
use crate::http::body::{RequestBodyFinish, RequestBodyProgress, RequestBodyState};
use crate::http::policy::ResolvedRequestPolicy;
use crate::runtime::{
    ConnectionContext, H2InputCredit, H2InputCreditQueue, ReleasedH2InputCredit, RequestAdmission,
    RequestSettlementCompletion, ShutdownState, StreamInput,
};

/// Generous for legitimate cancellation bursts (browser navigations, gRPC
/// deadline storms); rapid-reset attacks send thousands per second.
const RESET_RATE_LIMIT: u32 = 200;
const RESET_RATE_WINDOW: Duration = Duration::from_secs(10);
/// Bound one coalesced app-input chunk to 64 KiB even when the configured
/// inbound frame limit is larger. Tiny fragments copy into these chunks to
/// bound per-frame ownership metadata; larger fragments batch zero-copy.
const INPUT_CHUNK_MAX_BYTES: usize = 64 * 1024;
const INPUT_COPY_MAX_FRAGMENT_BYTES: usize = 128;

#[derive(Debug)]
pub(super) struct InboundStream {
    pub(super) delivery: InputDelivery,
    pub(super) ingress: Ingress,
    pub(super) receive_window: ReceiveWindowState,
    pub(super) state: StreamLifecycle,
}

/// Tunnel DATA consumes flow credit like a body, but is bounded per WebSocket
/// message, never by HTTP's cumulative request size or body idle deadline.
#[derive(Debug)]
pub(super) enum Ingress {
    Http {
        body: RequestBodyState,
        idle: Option<Duration>,
    },
    WebSocket,
}

impl Ingress {
    pub(super) const fn http(
        length: Option<u64>,
        counter: Option<RequestBodyCounter>,
        policy: ResolvedRequestPolicy,
    ) -> Self {
        Self::Http {
            body: RequestBodyState::new(length, counter, policy.limit_request_body_size),
            idle: policy.timeout_request_body_idle,
        }
    }

    pub(super) fn accepts_chunk(&mut self, length: usize) -> bool {
        match self {
            Self::Http { body, .. } => {
                body.record_chunk(length as u64) == RequestBodyProgress::Continue
            },
            Self::WebSocket => true,
        }
    }

    pub(super) const fn idle(&self) -> Option<Duration> {
        match self {
            Self::Http { idle, .. } => *idle,
            Self::WebSocket => None,
        }
    }
}

/// App-input delivery state for one stream. Every input — including the
/// terminal `EndStream` — flows through here, so a backlogged body can never
/// be truncated or reordered by stream completion.
#[derive(Debug)]
pub(super) enum InputDelivery {
    /// Channel open and keeping up.
    Open(mpsc::Sender<StreamInput>),
    /// The app receiver fell behind: inputs queue here and flush in arrival
    /// order before any new push.
    Backlogged(QueuedInput),
    /// No receiver (none allocated, app gone, or delivery abandoned).
    Stopped,
}

#[derive(Debug)]
pub(super) struct QueuedInput {
    tx: mpsc::Sender<StreamInput>,
    queue: VecDeque<StreamInput>,
}

impl InputDelivery {
    pub(super) fn new(input: Option<mpsc::Sender<StreamInput>>) -> Self {
        input.map_or(Self::Stopped, Self::Open)
    }

    /// Deliver or queue one input; drops it when delivery has stopped.
    pub(super) fn push(&mut self, value: StreamInput) {
        match self {
            Self::Open(tx) => match try_push(tx, value) {
                TryPush::Sent => {},
                TryPush::Full(value) => {
                    // Clone only after the bounded channel proves full. The
                    // assignment drops the original owner, so the transition
                    // preserves one sender without touching its refcount on
                    // the ordinary successful-delivery path.
                    let tx = tx.clone();
                    *self = Self::Backlogged(QueuedInput {
                        tx,
                        queue: VecDeque::from([value]),
                    });
                },
                TryPush::Closed(_) => *self = Self::Stopped,
            },
            Self::Backlogged(queued) => queued.queue.push_back(value),
            Self::Stopped => {},
        }
    }

    /// Deliver already-classified tiny input, compacting only after the app
    /// falls behind. Callers keep this branch out of the larger-frame path.
    fn push_compacting(&mut self, value: StreamInput, max_fragment_bytes: usize) {
        if let Self::Backlogged(queued) = self {
            queued.push_compacting(value, max_fragment_bytes);
        } else {
            self.push(value);
        }
    }

    /// Deliver non-tiny body input. Adjacent frames batch without copying so
    /// one receive consumes up to one bounded chunk of original segments.
    fn push_batched(
        &mut self,
        value: StreamInput,
        min_fragment_bytes: usize,
        max_batch_bytes: usize,
    ) {
        if let Self::Backlogged(queued) = self {
            queued.push_batched(value, min_fragment_bytes, max_batch_bytes);
        } else {
            self.push(value);
        }
    }

    /// Push as much backlog as the channel accepts; returns to `Open` once
    /// drained. True when no backlog remains afterwards.
    pub(super) fn flush(&mut self) -> bool {
        let Self::Backlogged(queued) = self else {
            return true;
        };
        match queued.flush() {
            QueueFlush::Drained => {
                // Backlog recovery is already the exceptional path. A
                // clone/drop pair here avoids a dummy enum state and the
                // impossible recovery branch it required.
                let tx = queued.tx.clone();
                *self = Self::Open(tx);
                true
            },
            QueueFlush::Pending => false,
            QueueFlush::Closed => {
                *self = Self::Stopped;
                true
            },
        }
    }

    pub(super) const fn has_backlog(&self) -> bool {
        matches!(self, Self::Backlogged(_))
    }

    pub(super) fn is_stopped(&self) -> bool {
        match self {
            Self::Stopped => true,
            Self::Open(sender) => sender.is_closed(),
            Self::Backlogged(queued) => queued.tx.is_closed(),
        }
    }

    pub(super) fn retire(&mut self) {
        *self = Self::Stopped;
    }

    /// Abandon delivery and enqueue a terminal event only when it fits
    /// immediately. A reset must never await a full application channel: the
    /// app may be suspended away from receive(), and cancellation is what
    /// releases that state. Dropping the final sender remains the fail-closed
    /// disconnect signal when queued body input already occupies the channel.
    pub(super) fn stop_with(&mut self, terminal: StreamInput) {
        let sender = match replace(self, Self::Stopped) {
            Self::Open(tx) => Some(tx),
            Self::Backlogged(queued) => Some(queued.tx),
            Self::Stopped => None,
        };
        if let Some(sender) = sender {
            drop(sender.try_send(terminal));
        }
    }
}

pub(super) enum QueueFlush {
    Drained,
    Pending,
    Closed,
}

impl QueuedInput {
    fn push_batched(
        &mut self,
        value: StreamInput,
        min_fragment_bytes: usize,
        max_batch_bytes: usize,
    ) {
        Self::push_batched_queue(&mut self.queue, value, min_fragment_bytes, max_batch_bytes);
    }

    pub(super) fn flush(&mut self) -> QueueFlush {
        while let Some(value) = self.queue.pop_front() {
            match try_push(&self.tx, value) {
                TryPush::Sent => {},
                TryPush::Full(value) => {
                    self.queue.push_front(value);
                    return QueueFlush::Pending;
                },
                TryPush::Closed(_) => return QueueFlush::Closed,
            }
        }
        QueueFlush::Drained
    }

    fn push_compacting(&mut self, value: StreamInput, max_fragment_bytes: usize) {
        Self::push_compacting_queue(&mut self.queue, value, max_fragment_bytes);
    }

    fn push_compacting_queue(
        queue: &mut VecDeque<StreamInput>,
        value: StreamInput,
        max_fragment_bytes: usize,
    ) {
        let Some(previous) = queue.back_mut() else {
            queue.push_back(value);
            return;
        };
        match previous.try_coalesce_data(value, max_fragment_bytes, INPUT_CHUNK_MAX_BYTES) {
            Ok(()) => {},
            Err(value) => queue.push_back(value),
        }
    }

    fn push_batched_queue(
        queue: &mut VecDeque<StreamInput>,
        value: StreamInput,
        min_fragment_bytes: usize,
        max_batch_bytes: usize,
    ) {
        let Some(previous) = queue.back_mut() else {
            queue.push_back(value);
            return;
        };
        match previous.try_batch_data(value, min_fragment_bytes, max_batch_bytes) {
            Ok(()) => {},
            Err(value) => queue.push_back(value),
        }
    }
}

#[derive(Debug)]
pub(super) struct ReceiveWindowState {
    recv_window: ReceiveWindow,
    pending_update: Option<WindowIncrement>,
}

/// An HTTP/2 receive window is a non-negative 31-bit domain between updates.
#[derive(Clone, Copy, Debug)]
struct ReceiveWindow(i32);

impl ReceiveWindow {
    fn new(initial_window: u32) -> Self {
        Self(
            i32::try_from(initial_window)
                .expect("HTTP/2 receive windows fit the signed 31-bit domain"),
        )
    }

    fn receive(&mut self, len: u32) -> Result<(), ()> {
        debug_assert!(self.0 >= 0, "receive credit is non-negative");
        let remaining = self.0.cast_unsigned().checked_sub(len).ok_or(())?;
        self.0 = remaining.cast_signed();
        Ok(())
    }

    fn release(&mut self, increment: WindowIncrement) {
        let increment = i32::try_from(increment.get())
            .expect("HTTP/2 window increments fit the signed 31-bit domain");
        self.0 = self
            .0
            .checked_add(increment)
            .expect("released credit cannot exceed the HTTP/2 receive-window maximum");
    }
}

/// State of a stream that is present in the connection's stream map.
///
/// `Idle` deliberately does not exist here: idle is a property of an absent
/// peer stream ID, not a lifecycle a materialized stream can enter.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[repr(u8)]
pub(super) enum StreamLifecycle {
    Open,
    RequestClosed,
    ResponseClosed,
    Closed,
}

/// What the connection knows about a peer stream: its lifecycle, or `None`
/// for idle -- which is the absence of a materialized stream, not a state one
/// can be in. `Option` uses the enum's niche for that idle state.
pub(super) type ReceiveState = Option<StreamLifecycle>;

impl StreamLifecycle {
    pub(super) const fn request_is_closed(self) -> bool {
        matches!(self, Self::RequestClosed | Self::Closed)
    }
}

/// Per-connection `RST_STREAM` rate accounting (CVE-2023-44487 "rapid reset"
/// class): open+RST floods spawn request work without ever counting toward
/// `max_concurrent_streams`, so peer resets are capped per fixed window.
#[derive(Debug)]
pub(super) struct RapidResetGuard {
    window_start: TokioInstant,
    resets: u32,
}

impl RapidResetGuard {
    pub(super) fn new() -> Self {
        Self {
            window_start: TokioInstant::now(),
            resets: 0,
        }
    }

    /// Count one peer `RST_STREAM`; true when the flood threshold is breached.
    pub(super) fn note_reset(&mut self) -> bool {
        let now = TokioInstant::now();
        if now.duration_since(self.window_start) >= RESET_RATE_WINDOW {
            self.window_start = now;
            self.resets = 0;
        }
        self.resets = self.resets.saturating_add(1);
        self.resets > RESET_RATE_LIMIT
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum ConnectionDrainState {
    Accepting,
    PeerDraining,
    ServerDraining { deadline: Option<Instant> },
}

/// HTTP/2 connection-preface progress. A connection cannot be both awaiting
/// and past the mandatory initial client SETTINGS frame, so represent that
/// phase directly instead of coupling meaning to a boolean.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[repr(u8)]
pub(super) enum ClientPrefaceState {
    AwaitingSettings,
    Active,
}

impl ConnectionDrainState {
    pub(super) const fn server_deadline(self) -> Option<Instant> {
        match self {
            Self::ServerDraining { deadline } => deadline,
            Self::Accepting | Self::PeerDraining => None,
        }
    }

    pub(super) const fn uses_keep_alive_timeout(self) -> bool {
        matches!(self, Self::Accepting | Self::PeerDraining)
    }

    pub(super) fn should_stop(
        self,
        has_outstanding_local_work: bool,
        now: impl FnOnce() -> Instant,
    ) -> bool {
        match self {
            Self::Accepting => false,
            Self::PeerDraining => !has_outstanding_local_work,
            Self::ServerDraining { deadline } => {
                !has_outstanding_local_work || deadline.is_some_and(|deadline| now() >= deadline)
            },
        }
    }
}

pub(super) struct RequestSpawnContext<'a> {
    pub(super) streams: &'a mut InlineStreamMap<InboundStream>,
    pub(super) connection: &'a ConnectionContext,
    pub(super) tasks: &'a mut RequestTasks,
    /// Borrowed from the connection loop: only a WebSocket upgrade keeps a
    /// handle, so ordinary requests never clone one.
    pub(super) shutdown: &'a watch::Receiver<ShutdownState>,
}

/// Connection-owned request tasks.
///
/// Tokio tasks are otherwise detached when their `JoinHandle` is dropped.  A
/// peer that closes the connection while an application is suspended outside
/// `receive()` would therefore leave the Python task alive indefinitely.  We
/// retain their join handles and receive completion ids through a bounded
/// channel: completed task allocations are reclaimed by Tokio, while this map
/// is reaped on every connection turn and aborted as one scope when the
/// connection state is dropped. The task budget is deliberately separate from
/// RFC stream concurrency: one retained generation may drain request input
/// while one protocol-active generation continues, but work stays bounded.
pub(super) struct RequestTasks {
    log_format: crate::config::LogFormat,
    active: InlineStreamMap<RequestTask>,
    limit: usize,
    runtime: tokio::runtime::Handle,
    completed_tx: mpsc::Sender<StreamId>,
    completed_rx: mpsc::Receiver<StreamId>,
    retired_inputs: Vec<StreamId>,
}

/// Native wrapper ownership survives every cancellation wait.
///
/// Joining the wrapper does not establish Python cleanup completion: the
/// admission's separate completion token still owns that obligation.
enum RequestTask {
    /// The scope still owns the native wrapper's join handle.
    Live {
        task: JoinHandle<()>,
        cancellation: CancellationProgress,
        /// END_STREAM reached the wire while ASGI still owed a terminal send.
        waiting_for_response: Option<StreamId>,
    },
    /// Native joining finished; admission completion remains separately tracked.
    Joined,
}

/// Cancellation policy is consumed once; a deferred receive owns its wait.
enum CancellationProgress {
    /// The input-retirement policy has not been consumed.
    Armed(RequestTaskCancellation),
    /// An outstanding receive must publish its resolution before native abort.
    WaitingForReceive(Pin<Box<dyn Future<Output = ()> + Send>>),
    /// Native abort has been requested; joining still owns completion.
    AbortRequested,
}

pub(super) enum RequestTaskCancellation {
    Immediate,
    AfterPendingReceive(Arc<RequestInputShared>),
}

impl RequestTask {
    fn begin_cancel(&mut self) {
        let Self::Live {
            task, cancellation, ..
        } = self
        else {
            return;
        };
        let policy = match replace(cancellation, CancellationProgress::AbortRequested) {
            CancellationProgress::Armed(policy) => policy,
            other @ (CancellationProgress::WaitingForReceive(_)
            | CancellationProgress::AbortRequested) => {
                *cancellation = other;
                return;
            },
        };
        if let RequestTaskCancellation::AfterPendingReceive(disconnect) = policy {
            disconnect.finish_response();
            if let Some(pending) = disconnect.seal_receives() {
                *cancellation = CancellationProgress::WaitingForReceive(Box::pin(pending.wait()));
            }
        }
        if matches!(cancellation, CancellationProgress::AbortRequested) {
            task.abort();
        }
    }

    fn poll_progress(
        &mut self,
        cx: &mut Context<'_>,
        retired_inputs: &mut Vec<StreamId>,
    ) -> Poll<()> {
        let Self::Live {
            task,
            cancellation,
            waiting_for_response,
        } = self
        else {
            return Poll::Pending;
        };
        if let Some(id) = *waiting_for_response
            && let CancellationProgress::Armed(RequestTaskCancellation::AfterPendingReceive(input)) =
                cancellation
        {
            std::task::ready!(input.poll_response_finished(cx));
            *waiting_for_response = None;
            retired_inputs.push(id);
            return Poll::Ready(());
        }
        let CancellationProgress::WaitingForReceive(pending) = cancellation else {
            return Poll::Pending;
        };
        std::task::ready!(pending.as_mut().poll(cx));
        *cancellation = CancellationProgress::AbortRequested;
        task.abort();
        Poll::Ready(())
    }

    async fn settle_cancellation(&mut self, log_format: crate::config::LogFormat) {
        self.begin_cancel();
        if let Self::Live {
            task, cancellation, ..
        } = self
        {
            if let CancellationProgress::WaitingForReceive(pending) = cancellation {
                pending.await;
                *cancellation = CancellationProgress::AbortRequested;
                task.abort();
            }
            Self::report_join(log_format, task.await);
        }
        *self = Self::Joined;
    }

    fn input(&self) -> Option<&RequestInputShared> {
        if let Self::Live {
            cancellation:
                CancellationProgress::Armed(RequestTaskCancellation::AfterPendingReceive(input)),
            ..
        } = self
        {
            Some(input)
        } else {
            None
        }
    }

    fn retire_input(&self) {
        if let Some(input) = self.input() {
            input.finish_response();
        }
    }

    /// Transfer the native join without changing the admission's completion token.
    fn into_join(self) -> Option<JoinHandle<()>> {
        match self {
            Self::Live { task, .. } => Some(task),
            Self::Joined => None,
        }
    }

    fn report_join(log_format: crate::config::LogFormat, joined: Result<(), JoinError>) {
        if let Err(join_error) = joined
            && let Some(join_error) = unexpected_join_error(join_error)
        {
            crate::server::report_request_failure(log_format, Err(H2CornError::from(join_error)));
        }
    }
}

impl RequestTasks {
    fn new(max_concurrent_streams: NonZeroU32, log_format: crate::config::LogFormat) -> Self {
        let limit = (max_concurrent_streams.get() as usize)
            .checked_mul(2)
            .expect("two generations of admitted streams fit usize");
        // A task owns one reserved slot until its completion id is consumed.
        // The second generation covers tasks synchronously cancelled and
        // joined between connection-turn reaps.
        let completion_capacity = limit
            .checked_mul(2)
            .expect("completion generations fit usize");
        let (completed_tx, completed_rx) = mpsc::channel(completion_capacity);
        Self {
            log_format,
            active: InlineStreamMap::new(),
            limit,
            runtime: tokio::runtime::Handle::current(),
            completed_tx,
            completed_rx,
            retired_inputs: Vec::new(),
        }
    }

    pub(super) fn track_admission(&self, stream_id: StreamId, admission: &mut RequestAdmission) {
        admission.track_completion(self.reserve_completion(stream_id));
    }

    pub(super) fn reserve_completion(&self, stream_id: StreamId) -> RequestSettlementCompletion {
        let permit = self
            .completed_tx
            .clone()
            .try_reserve_owned()
            .expect("completion capacity covers every admitted request task");
        RequestSettlementCompletion::new(stream_id, permit)
    }

    pub(super) fn spawn<F>(
        &mut self,
        stream_id: StreamId,
        cancellation: RequestTaskCancellation,
        future: F,
    ) where
        F: Future<Output = ()> + Send + 'static,
    {
        debug_assert!(self.active.len() < self.limit);
        let task = tokio::spawn(future);
        let previous = self.active.insert(stream_id, RequestTask::Live {
            task,
            cancellation: CancellationProgress::Armed(cancellation),
            waiting_for_response: None,
        });
        debug_assert!(previous.is_none(), "HTTP/2 stream ids are never reused");
    }

    pub(super) fn cancel(&mut self, stream_id: StreamId) {
        if let Some(task) = self.active.get_mut(stream_id) {
            task.begin_cancel();
        }
        // Settlement may already have won the race while cancellation was
        // awaited. Reap only completion ids; never release the budget merely
        // because the native wrapper was aborted while Python cleanup lives.
        self.reap_completed();
    }

    pub(super) async fn cancel_all(&mut self) {
        // Cancel in place rather than moving the map out: a
        // dropped cancellation future must leave every remaining handle where
        // this scope's `Drop` can still abort it, instead of detaching them
        // with the local it was holding.
        let log_format = self.log_format;
        for task in self.active.values_mut() {
            task.settle_cancellation(log_format).await;
        }
        self.active.clear();
        self.reap_completed();
    }

    pub(super) fn begin_cancel_all(&mut self) {
        for task in self.active.values_mut() {
            task.begin_cancel();
        }
    }

    fn take_completed_task(&mut self, stream_id: StreamId, joins: &mut Vec<JoinHandle<()>>) {
        if let Some(request) = self.active.remove(stream_id) {
            request.retire_input();
            self.retired_inputs.push(stream_id);
            if let Some(task) = request.into_join() {
                joins.push(task);
            }
        }
    }

    fn take_completed_tasks(&mut self, joins: &mut Vec<JoinHandle<()>>) {
        while let Ok(stream_id) = self.completed_rx.try_recv() {
            self.take_completed_task(stream_id, joins);
        }
    }

    fn observe_join_handles(
        runtime: &tokio::runtime::Handle,
        log_format: crate::config::LogFormat,
        joins: Vec<JoinHandle<()>>,
    ) {
        let mut pending = Vec::new();
        let mut context = Context::from_waker(Waker::noop());
        for mut task in joins {
            match Pin::new(&mut task).poll(&mut context) {
                Poll::Ready(joined) => RequestTask::report_join(log_format, joined),
                Poll::Pending => pending.push(task),
            }
        }
        if !pending.is_empty() {
            runtime.spawn(async move {
                for task in pending {
                    RequestTask::report_join(log_format, task.await);
                }
            });
        }
    }

    pub(super) fn reap_completed(&mut self) {
        let mut joins = Vec::new();
        self.take_completed_tasks(&mut joins);
        Self::observe_join_handles(&self.runtime, self.log_format, joins);
    }

    pub(super) async fn wait_for_completion(&mut self) {
        let stream_id = std::future::poll_fn(|cx| {
            let mut progressed = false;
            for task in self.active.values_mut() {
                progressed |= task.poll_progress(cx, &mut self.retired_inputs).is_ready();
            }
            match self.completed_rx.poll_recv(cx) {
                Poll::Ready(Some(id)) => Poll::Ready(Some(id)),
                Poll::Ready(None) => unreachable!("RequestTasks retains the completion sender"),
                Poll::Pending if progressed => Poll::Ready(None),
                Poll::Pending => Poll::Pending,
            }
        })
        .await;
        let Some(stream_id) = stream_id else {
            return;
        };
        let mut joins = Vec::new();
        self.take_completed_task(stream_id, &mut joins);
        self.take_completed_tasks(&mut joins);
        Self::observe_join_handles(&self.runtime, self.log_format, joins);
    }

    pub(super) fn active_count(&self) -> usize {
        self.active.len()
    }

    pub(super) fn take_retired_inputs(&mut self) -> Vec<StreamId> {
        std::mem::take(&mut self.retired_inputs)
    }

    pub(super) fn response_pending(&self, stream_id: StreamId) -> bool {
        self.active
            .get(stream_id)
            .is_some_and(|task| task.input().is_none_or(|input| !input.response_finished()))
    }

    /// Once the wire response closes, recheck the application side during
    /// the task poll. Completion racing the first poll is sticky.
    pub(super) fn defer_input_retirement(&mut self, stream_id: StreamId) -> bool {
        if let Some(RequestTask::Live {
            cancellation:
                CancellationProgress::Armed(RequestTaskCancellation::AfterPendingReceive(input)),
            waiting_for_response,
            ..
        }) = self.active.get_mut(stream_id)
            && !input.response_finished()
        {
            *waiting_for_response = Some(stream_id);
            return true;
        }
        false
    }

    pub(super) fn retire_input(&self, stream_id: StreamId) {
        if let Some(request) = self.active.get(stream_id) {
            request.retire_input();
        }
    }

    pub(super) fn is_at_capacity(&self) -> bool {
        self.active_count() >= self.limit
    }
}

impl Drop for RequestTasks {
    fn drop(&mut self) {
        // Dropping a `JoinHandle` detaches the task, leaving application code
        // running with nothing left to wait on it. This only runs when the
        // connection itself is going away, so anything still here is
        // abandoned; a task that finished on its own was reaped long before.
        let active = std::mem::take(&mut self.active);
        for request in active.values() {
            if let RequestTask::Live { task, .. } = request {
                task.abort();
            }
        }
        let active = active
            .into_values()
            .filter_map(RequestTask::into_join)
            .collect::<Vec<_>>();
        Self::observe_join_handles(&self.runtime, self.log_format, active);
    }
}

pub(super) struct H2ConnectionState<R, W> {
    pub(super) reader: frame::BufferedConnectionReader<R>,
    pub(super) connection: H2WriterHandle,
    pub(super) writer: WriterState<W>,
    pub(super) context: ConnectionContext,
    pub(super) shutdown: watch::Receiver<ShutdownState>,
    pub(super) decoder: Decoder,
    pub(super) streams: InlineStreamMap<InboundStream>,
    /// Protocol-closed streams retained only while their ASGI input backlog
    /// drains. RFC 9113 excludes these from SETTINGS_MAX_CONCURRENT_STREAMS.
    retained_closed_streams: usize,
    pub(super) pending_headers: Option<PendingHeaderBlock>,
    pub(super) last_client_stream_id: Option<StreamId>,
    pub(super) connection_window: ReceiveWindowState,
    pub(super) local_max_frame_size: FramePayloadLen,
    pub(super) client_preface: ClientPrefaceState,
    pub(super) drain_state: ConnectionDrainState,
    pub(super) reset_guard: RapidResetGuard,
    pub(super) input_flow: Arc<H2InputCreditQueue>,
    pub(super) released_input_credits: Vec<ReleasedH2InputCredit>,
    pub(super) request_deadlines: DeadlineQueue<RequestInputDeadlineKey>,
    pub(super) request_tasks: RequestTasks,
}

pub(super) enum RequestInputClose {
    ContentLengthMismatch,
    Closed,
}

impl ReceiveWindowState {
    pub(super) fn new(initial_window: u32) -> Self {
        Self {
            recv_window: ReceiveWindow::new(initial_window),
            pending_update: None,
        }
    }

    pub(super) fn receive(&mut self, len: u32) -> Result<(), ()> {
        self.recv_window.receive(len)
    }

    pub(super) const fn release(&mut self, len: u32) {
        if len == 0 {
            return;
        }
        let accumulated = match self.pending_update {
            Some(pending) => pending
                .get()
                .checked_add(len)
                .expect("released credit cannot exceed the receive-window charge"),
            None => len,
        };
        self.pending_update = Some(
            WindowIncrement::new(accumulated)
                .expect("released credit cannot exceed the HTTP/2 flow-control maximum"),
        );
    }

    pub(super) fn take_update(&mut self, threshold: u32) -> Option<WindowIncrement> {
        let increment = self
            .pending_update
            .filter(|increment| increment.get() >= threshold)?;
        self.pending_update = None;
        Some(increment)
    }

    pub(super) fn commit_update(&mut self, increment: WindowIncrement) {
        self.recv_window.release(increment);
    }
}

impl InboundStream {
    /// Dropping `receive` can stop delivery before the app even starts its
    /// response. In that case the peer still owes this request body.
    pub(super) fn body_idle_timeout(
        &self,
        stream_id: StreamId,
        tasks: &RequestTasks,
    ) -> Option<Duration> {
        let timeout = self.ingress.idle()?;
        (!self.delivery.is_stopped() || tasks.response_pending(stream_id)).then_some(timeout)
    }

    pub(super) fn new(
        input: Option<mpsc::Sender<StreamInput>>,
        ingress: Ingress,
        end_stream: bool,
        initial_window: u32,
    ) -> Self {
        let mut delivery = InputDelivery::new(input);
        if end_stream {
            delivery.push(StreamInput::EndStream);
        }
        Self {
            delivery,
            ingress,
            receive_window: ReceiveWindowState::new(initial_window),
            state: if end_stream {
                StreamLifecycle::RequestClosed
            } else {
                StreamLifecycle::Open
            },
        }
    }

    pub(super) fn push_body_data(&mut self, body: Bytes, credit: H2InputCredit) {
        let body_len = body.len();
        let input = StreamInput::h2_data(body, credit);
        if body_len <= INPUT_COPY_MAX_FRAGMENT_BYTES {
            self.delivery
                .push_compacting(input, INPUT_COPY_MAX_FRAGMENT_BYTES);
        } else if body_len <= INPUT_CHUNK_MAX_BYTES / 2 {
            self.delivery
                .push_batched(input, INPUT_COPY_MAX_FRAGMENT_BYTES, INPUT_CHUNK_MAX_BYTES);
        } else {
            self.delivery.push(input);
        }
    }

    fn mark_request_closed(&mut self) -> bool {
        self.state = match self.state {
            StreamLifecycle::Open => StreamLifecycle::RequestClosed,
            StreamLifecycle::ResponseClosed => StreamLifecycle::Closed,
            state @ (StreamLifecycle::RequestClosed | StreamLifecycle::Closed) => state,
        };
        self.state == StreamLifecycle::Closed
    }

    pub(super) fn mark_response_closed(&mut self) -> bool {
        self.state = match self.state {
            StreamLifecycle::Open => StreamLifecycle::ResponseClosed,
            StreamLifecycle::RequestClosed => StreamLifecycle::Closed,
            state @ (StreamLifecycle::ResponseClosed | StreamLifecycle::Closed) => state,
        };
        self.state == StreamLifecycle::Closed
    }

    fn finish_request_input(&mut self) -> RequestInputClose {
        if let Ingress::Http { body, .. } = &self.ingress
            && body.finish() == RequestBodyFinish::ContentLengthMismatch
        {
            return RequestInputClose::ContentLengthMismatch;
        }

        self.mark_request_closed();
        self.delivery.push(StreamInput::EndStream);
        RequestInputClose::Closed
    }
}

/// A fully closed stream stays in the map only to deliver queued input.
fn reconcile_closed_stream(
    entry: OccupiedStreamEntry<'_, InboundStream>,
    was_closed: bool,
    retained_closed_streams: &mut usize,
) {
    let stream = entry.get();
    if stream.state != StreamLifecycle::Closed {
        return;
    }
    if !stream.delivery.has_backlog() {
        entry.remove();
    } else if !was_closed {
        *retained_closed_streams = retained_closed_streams
            .checked_add(1)
            .expect("retained stream is present in the map");
    }
}

impl<R, W> H2ConnectionState<R, W> {
    #[expect(
        clippy::boxed_local,
        reason = "consume the boxed connection without moving its transport owners onto the caller stack"
    )]
    pub(super) fn into_request_tasks(self: Box<Self>) -> RequestTasks {
        self.request_tasks
    }
    pub(super) fn new(
        reader: frame::BufferedConnectionReader<R>,
        connection: H2WriterHandle,
        writer: WriterState<W>,
        context: ConnectionContext,
        shutdown: watch::Receiver<ShutdownState>,
        drain_state: ConnectionDrainState,
    ) -> Self {
        let max_concurrent_streams = context.config.http2.max_concurrent_streams;
        let local_max_frame_size =
            FramePayloadLen::new(context.config.http2.max_inbound_frame_size.get() as usize)
                .expect(
                    "Python configuration bounds the inbound frame size to the HTTP/2 wire limit",
                );
        let initial_connection_window = context.config.http2.initial_connection_window_size.get();
        let log_format = context.config.log_format;
        Self {
            reader,
            connection,
            writer,
            context,
            shutdown,
            decoder: Decoder::new(frame::DEFAULT_HEADER_TABLE_SIZE),
            streams: InlineStreamMap::new(),
            retained_closed_streams: 0,
            pending_headers: None,
            last_client_stream_id: None,
            connection_window: ReceiveWindowState::new(initial_connection_window),
            local_max_frame_size,
            client_preface: ClientPrefaceState::AwaitingSettings,
            drain_state,
            reset_guard: RapidResetGuard::new(),
            input_flow: Arc::default(),
            released_input_credits: Vec::new(),
            request_deadlines: DeadlineQueue::default(),
            request_tasks: RequestTasks::new(max_concurrent_streams, log_format),
        }
    }

    pub(super) fn protocol_active_stream_count(&self) -> usize {
        self.streams
            .len()
            .checked_sub(self.retained_closed_streams)
            .expect("retained closed stream accounting cannot exceed the stream map")
            .checked_add(usize::from(self.pending_headers.as_ref().is_some_and(
                |pending| matches!(pending.target, HeaderBlockTarget::RequestHead { .. }),
            )))
            .expect("active streams fit admitted connection state")
    }

    pub(super) fn wire_is_idle(&self) -> bool {
        self.protocol_active_stream_count() == 0
    }

    fn has_outstanding_local_work(&self) -> bool {
        !self.streams.is_empty()
            || self.pending_headers.is_some()
            || self.request_tasks.active_count() != 0
    }

    pub(super) fn header_limits(&self) -> HeaderLimits {
        HeaderLimits::new(
            self.context.config.http2.max_header_list_size,
            self.context.config.limit_request_fields,
        )
    }

    pub(super) fn header_block_too_large(&self, len: usize) -> bool {
        self.context
            .config
            .http2
            .max_header_block_size
            .is_some_and(|limit| len > limit.get())
    }

    pub(super) fn next_request_input_deadline(&self) -> Option<RequestInputDeadline> {
        self.request_deadlines
            .next()
            .map(|(key, instant)| key.with_instant(instant))
    }

    pub(super) fn pop_expired_request_input_deadline(
        &mut self,
        now: TokioInstant,
    ) -> Option<RequestInputDeadline> {
        self.request_deadlines
            .pop_expired(now)
            .map(|(key, instant)| key.with_instant(instant))
    }

    pub(super) fn refresh_header_deadline(&mut self, stream_id: StreamId) {
        let key = RequestInputDeadlineKey::headers(stream_id);
        if let Some(timeout) = self.context.config.timeout_request_header {
            self.request_deadlines
                .reschedule_after(key, TokioInstant::now(), timeout);
        } else {
            self.request_deadlines.cancel(key);
        }
    }

    pub(super) fn cancel_header_deadline(&mut self, stream_id: StreamId) {
        self.request_deadlines
            .cancel(RequestInputDeadlineKey::headers(stream_id));
    }

    pub(super) fn refresh_body_deadline(&mut self, stream_id: StreamId) {
        let key = RequestInputDeadlineKey::body(stream_id);
        let timeout = self
            .streams
            .get(stream_id)
            .filter(|stream| !stream.state.request_is_closed())
            .and_then(|stream| stream.body_idle_timeout(stream_id, &self.request_tasks));
        match timeout {
            Some(timeout) => {
                self.request_deadlines
                    .reschedule_after(key, TokioInstant::now(), timeout);
            },
            None => self.request_deadlines.cancel(key),
        }
    }

    pub(super) fn receive_state(&self, stream_id: StreamId) -> ReceiveState {
        self.streams.get(stream_id).map_or_else(
            || missing_receive_state(stream_id, self.last_client_stream_id),
            |stream| stream.state.into(),
        )
    }

    /// The writer flushed END_STREAM. A tunnel no longer consumes DATA,
    /// but the peer may wait for our half-close before sending its own.
    pub(super) fn apply_response_close(&mut self, stream_id: StreamId) {
        if let Some(mut entry) = self.streams.occupied(stream_id) {
            let was_closed = entry.get().state == StreamLifecycle::Closed;
            let stream = entry.get_mut();
            let closed = stream.mark_response_closed();
            if matches!(stream.ingress, Ingress::WebSocket) {
                stream.delivery.retire();
                if !closed {
                    // This is the only input deadline for tunnels. DATA
                    // never renews it; peer END_STREAM or removal cancels it.
                    self.request_deadlines.schedule(
                        RequestInputDeadlineKey::body(stream_id),
                        CloseBudget::new(self.context.config.timeout_graceful_shutdown).deadline,
                    );
                }
            }
            reconcile_closed_stream(entry, was_closed, &mut self.retained_closed_streams);
        }
    }

    pub(super) fn finish_request_input(
        &mut self,
        stream_id: StreamId,
    ) -> Option<RequestInputClose> {
        self.writer.finish_input(stream_id);
        let result = if let Some(mut entry) = self.streams.occupied(stream_id) {
            let was_closed = entry.get().state == StreamLifecycle::Closed;
            let close = entry.get_mut().finish_request_input();
            reconcile_closed_stream(entry, was_closed, &mut self.retained_closed_streams);
            Some(close)
        } else {
            None
        };
        self.request_deadlines
            .cancel(RequestInputDeadlineKey::body(stream_id));
        result
    }

    pub(super) fn remove_stream(&mut self, stream_id: StreamId) -> Option<InboundStream> {
        self.request_deadlines
            .cancel(RequestInputDeadlineKey::body(stream_id));
        self.writer.finish_input(stream_id);
        let stream = self.streams.remove(stream_id)?;
        if stream.state == StreamLifecycle::Closed {
            self.retained_closed_streams = self
                .retained_closed_streams
                .checked_sub(1)
                .expect("every retained closed stream is counted exactly once");
        }
        Some(stream)
    }

    pub(super) fn should_stop(&self) -> bool {
        if self.drain_state == ConnectionDrainState::Accepting {
            return false;
        }
        self.drain_state
            .should_stop(self.has_outstanding_local_work(), Instant::now)
    }

    pub(super) fn should_refuse_new_streams(&self) -> bool {
        self.drain_state != ConnectionDrainState::Accepting
    }
}

#[derive(Clone, Copy, Debug)]
pub(super) enum RequestInputDeadline {
    Headers(StreamId, TokioInstant),
    Body(StreamId, TokioInstant),
}

#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
#[repr(transparent)]
pub(super) struct RequestInputDeadlineKey(NonZeroU32);

impl RequestInputDeadlineKey {
    const BODY_TAG: u32 = 1 << 31;

    pub(super) const fn headers(stream_id: StreamId) -> Self {
        Self(stream_id.into_nonzero())
    }

    pub(super) const fn body(stream_id: StreamId) -> Self {
        let raw = Self::BODY_TAG | stream_id.get();
        Self(NonZeroU32::new(raw).expect("a tagged stream identifier is nonzero"))
    }

    const fn with_instant(self, instant: TokioInstant) -> RequestInputDeadline {
        let raw = self.0.get();
        let stream_id = StreamId::new(raw & frame::STREAM_ID_MASK)
            .expect("a deadline key contains a valid stream identifier");
        if raw & Self::BODY_TAG == 0 {
            RequestInputDeadline::Headers(stream_id, instant)
        } else {
            RequestInputDeadline::Body(stream_id, instant)
        }
    }
}

impl RequestInputDeadline {
    pub(super) const fn instant(self) -> TokioInstant {
        match self {
            Self::Headers(_, instant) | Self::Body(_, instant) => instant,
        }
    }
}

/// What a stream absent from the map is, per RFC 9113 §5.1.
///
/// A client-initiated id above the highest one seen has not been opened yet;
/// at or below it, it was opened and has since been retired. An
/// *even* id is server-initiated, and h2corn never initiates a stream — it
/// advertises no push — so every even id is idle forever and stays that way.
/// Calling those closed let a peer drive per-id work for streams that could
/// not exist.
fn missing_receive_state(
    stream_id: StreamId,
    last_client_stream_id: Option<StreamId>,
) -> ReceiveState {
    if !stream_id.is_client_initiated() || last_client_stream_id.is_none_or(|last| stream_id > last)
    {
        None
    } else {
        Some(StreamLifecycle::Closed)
    }
}

#[cfg(kani)]
mod proofs;

#[cfg(test)]
mod tests {
    use std::future::pending;
    use std::num::NonZeroU32;
    use std::pin::Pin;
    use std::process::Command;
    use std::sync::Arc;
    use std::task::{Context, Poll, Waker};
    use std::time::{Duration, Instant};

    use bytes::Bytes;
    use tokio::sync::{mpsc, oneshot};

    use super::{
        ConnectionDrainState, INPUT_CHUNK_MAX_BYTES, INPUT_COPY_MAX_FRAGMENT_BYTES, InboundStream,
        Ingress, InputDelivery, ReceiveWindowState, RequestInputClose, RequestInputDeadline,
        RequestInputDeadlineKey, RequestTaskCancellation, RequestTasks, reconcile_closed_stream,
    };
    use crate::h2::frame::{STREAM_ID_MASK, StreamId, WindowIncrement};
    use crate::h2::stream_map::InlineStreamMap;
    use crate::http::policy::ResolvedRequestPolicy;
    use crate::runtime::{H2InputCreditQueue, StreamInput};

    struct JoinReportSignal(Option<oneshot::Sender<()>>);

    impl Drop for JoinReportSignal {
        fn drop(&mut self) {
            if let Some(signal) = self.0.take() {
                let _signal_result = signal.send(());
            }
        }
    }

    fn data(byte: &'static [u8]) -> StreamInput {
        StreamInput::data(Bytes::from_static(byte))
    }

    fn assert_data(input: StreamInput, expected: &[u8]) {
        match input {
            StreamInput::Data { body, credit: None } => assert_eq!(body.as_ref(), expected),
            other @ (StreamInput::Data { .. }
            | StreamInput::BufferedData { .. }
            | StreamInput::DataBatch { .. }
            | StreamInput::EndStream
            | StreamInput::Reset(_)) => panic!("expected data input, got {other:?}"),
        }
    }

    fn assert_buffered_data(input: StreamInput, expected: &[u8]) {
        match input {
            StreamInput::BufferedData { body, credit: None } => {
                assert_eq!(body.as_ref(), expected);
            },
            other @ (StreamInput::Data { .. }
            | StreamInput::BufferedData { .. }
            | StreamInput::DataBatch { .. }
            | StreamInput::EndStream
            | StreamInput::Reset(_)) => panic!("expected buffered data input, got {other:?}"),
        }
    }

    fn assert_data_batch(input: StreamInput, expected: &[&[u8]]) {
        match input {
            StreamInput::DataBatch {
                bodies,
                body_bytes,
                credit: None,
            } => {
                assert_eq!(bodies.len(), expected.len());
                assert_eq!(
                    body_bytes,
                    expected.iter().map(|body| body.len()).sum::<usize>()
                );
                for (body, expected) in bodies.iter().zip(expected) {
                    assert_eq!(body.as_ref(), *expected);
                }
            },
            other @ (StreamInput::Data { .. }
            | StreamInput::BufferedData { .. }
            | StreamInput::DataBatch { .. }
            | StreamInput::EndStream
            | StreamInput::Reset(_)) => panic!("expected HTTP data batch, got {other:?}"),
        }
    }

    #[test]
    fn server_drain_without_deadline_stops_after_local_work_without_keepalive() {
        let now = Instant::now();
        let drain = ConnectionDrainState::ServerDraining { deadline: None };

        assert!(!drain.uses_keep_alive_timeout());
        assert!(!drain.should_stop(true, || now));
        assert!(drain.should_stop(false, || now));

        let future = now
            .checked_add(Duration::from_secs(3600))
            .expect("test deadline fits");
        let timed_drain = ConnectionDrainState::ServerDraining {
            deadline: Some(future),
        };
        assert!(!timed_drain.should_stop(true, || now));
        assert!(
            ConnectionDrainState::ServerDraining {
                deadline: Some(now)
            }
            .should_stop(true, || now)
        );
    }

    #[test]
    fn peer_drain_keeps_idle_timeout_separate_from_server_grace() {
        let now = Instant::now();
        let peer_drain = ConnectionDrainState::PeerDraining;

        assert!(peer_drain.uses_keep_alive_timeout());
        assert!(!peer_drain.should_stop(true, || now));
        assert!(peer_drain.should_stop(false, || now));
        assert!(!ConnectionDrainState::Accepting.should_stop(false, || now));
    }

    #[rstest::rstest]
    #[case::raw_1(1)]
    #[case::stream_id_mask(STREAM_ID_MASK)]
    fn packed_request_deadline_key_round_trips_kind_and_stream_id(#[case] raw: u32) {
        let instant = tokio::time::Instant::now();

        let stream_id = StreamId::new(raw).expect("test stream identifier is valid");
        let headers = RequestInputDeadlineKey::headers(stream_id);
        let body = RequestInputDeadlineKey::body(stream_id);
        assert!(headers < body, "the body tag occupies the high bit");
        assert!(matches!(
            headers.with_instant(instant),
            RequestInputDeadline::Headers(actual, at)
                if actual == stream_id && at == instant
        ));
        assert!(matches!(
            body.with_instant(instant),
            RequestInputDeadline::Body(actual, at)
                if actual == stream_id && at == instant
        ));
    }
    #[tokio::test]
    async fn request_task_scope_aborts_every_live_task_on_drop() {
        struct DropSignal(Option<oneshot::Sender<()>>);

        impl Drop for DropSignal {
            fn drop(&mut self) {
                if let Some(done) = self.0.take() {
                    let _done_result = done.send(());
                }
            }
        }

        let stream_id = StreamId::new(1).expect("non-zero stream id");
        let (started_tx, started_rx) = oneshot::channel();
        let (dropped_tx, dropped_rx) = oneshot::channel();
        let mut tasks = RequestTasks::new(NonZeroU32::MIN, crate::config::LogFormat::Text);
        tasks.spawn(stream_id, RequestTaskCancellation::Immediate, async move {
            let _drop_signal = DropSignal(Some(dropped_tx));
            started_tx
                .send(())
                .expect("request task start receiver remains alive");
            pending::<()>().await;
        });
        started_rx.await.expect("request task started");
        assert_eq!(tasks.active_count(), 1);

        drop(tasks);
        dropped_rx
            .await
            .expect("request task was aborted and dropped");
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot spawn subprocesses")]
    fn reaped_stream_task_panics_are_reported_and_cancellation_is_silent() {
        const CHILD: &str = "H2CORN_STREAM_JOIN_CHILD";
        const TEST: &str =
            "h2::state::tests::reaped_stream_task_panics_are_reported_and_cancellation_is_silent";
        if std::env::var_os(CHILD).is_some() {
            tokio::runtime::Builder::new_current_thread()
                .build()
                .expect("current-thread runtime builds")
                .block_on(async {
                    let mut tasks =
                        RequestTasks::new(NonZeroU32::MIN, crate::config::LogFormat::Text);
                    let cancelled = StreamId::new(1).expect("non-zero stream id");
                    let completion = tasks.reserve_completion(cancelled);
                    tasks.spawn(cancelled, RequestTaskCancellation::Immediate, async move {
                        let _completion = completion;
                        pending::<()>().await;
                    });
                    tasks.cancel(cancelled);
                    tasks.wait_for_completion().await;
                    assert_eq!(tasks.active_count(), 0);

                    let panicked = StreamId::new(3).expect("non-zero stream id");
                    let completion = tasks.reserve_completion(panicked);
                    let (started_tx, started_rx) = oneshot::channel();
                    let (continue_tx, continue_rx) = oneshot::channel();
                    let (reported_tx, reported_rx) = oneshot::channel();
                    tasks.spawn(panicked, RequestTaskCancellation::Immediate, async move {
                        drop(completion);
                        started_tx
                            .send(())
                            .expect("test observes completion publication");
                        continue_rx.await.expect("test releases the pending task");
                        std::panic::panic_any(JoinReportSignal(Some(reported_tx)));
                    });
                    started_rx
                        .await
                        .expect("task published completion and is pending");
                    let reaping = {
                        let mut reaping = std::pin::pin!(tasks.wait_for_completion());
                        poll_once(reaping.as_mut())
                    };
                    assert!(
                        matches!(reaping, Poll::Ready(())),
                        "connection-side reaping must not wait for task completion"
                    );
                    assert_eq!(tasks.active_count(), 0);
                    continue_tx
                        .send(())
                        .expect("test releases the pending task");
                    reported_rx
                        .await
                        .expect("background observer reports the later panic");
                });
            return;
        }

        let output = Command::new(std::env::current_exe().expect("test executable path"))
            .args(["--exact", TEST, "--nocapture"])
            .env(CHILD, "1")
            .output()
            .expect("child test process starts");
        assert!(
            output.status.success(),
            "child failed:\n{}",
            String::from_utf8_lossy(&output.stderr)
        );
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert_eq!(stderr.matches("request failed:").count(), 1);
        assert!(stderr.contains("panicked"));
    }

    /// Poll a future exactly once, without a dependency on a combinator crate.
    fn poll_once<F: Future>(mut future: Pin<&mut F>) -> Poll<F::Output> {
        let waker = Waker::noop();
        future.as_mut().poll(&mut Context::from_waker(waker))
    }

    #[tokio::test]
    async fn abandoned_cancellation_keeps_every_task_handle_owned() {
        // `cancel_all` awaits each task in turn. If it moved the map into a
        // local first, dropping that future part-way would drop every handle
        // it had taken — and a dropped `JoinHandle` detaches, leaving
        // application code running with nothing to wait on it. Cancelling in
        // place keeps them here, where this scope's `Drop` still aborts them.
        let mut tasks =
            RequestTasks::new(NonZeroU32::new(4).unwrap(), crate::config::LogFormat::Text);
        for raw_id in [1_u32, 3, 5] {
            let stream_id = StreamId::new(raw_id).expect("non-zero stream id");
            tasks.spawn(stream_id, RequestTaskCancellation::Immediate, pending());
        }
        assert_eq!(tasks.active_count(), 3);

        {
            let cancelling = tasks.cancel_all();
            tokio::pin!(cancelling);
            assert!(
                poll_once(cancelling.as_mut()).is_pending(),
                "cancellation has to still be in flight, or this proves nothing"
            );
        }

        assert_eq!(
            tasks.active_count(),
            3,
            "an abandoned cancellation must not hand the handles to a local"
        );
    }

    #[tokio::test]
    async fn request_task_budget_allows_one_bounded_retained_generation() {
        let first = StreamId::new(1).unwrap();
        let second = StreamId::new(3).unwrap();
        let mut tasks = RequestTasks::new(NonZeroU32::MIN, crate::config::LogFormat::Text);
        let first_settlement = tasks.reserve_completion(first);
        let _second_settlement = tasks.reserve_completion(second);
        tasks.spawn(first, RequestTaskCancellation::Immediate, pending());
        tasks.spawn(second, RequestTaskCancellation::Immediate, pending());
        assert_eq!(tasks.active_count(), 2);
        assert!(tasks.is_at_capacity());

        tasks.cancel(first);
        tasks.reap_completed();
        assert_eq!(
            tasks.active_count(),
            2,
            "native cancellation cannot bypass the Python-settlement budget"
        );

        drop(first_settlement);
        tasks.reap_completed();
        assert_eq!(tasks.active_count(), 1);
        assert!(!tasks.is_at_capacity());
    }

    #[test]
    fn closed_stream_retention_is_identical_for_both_close_orders() {
        fn backlogged_stream() -> (InboundStream, mpsc::Receiver<StreamInput>) {
            let (tx, rx) = mpsc::channel(1);
            let mut stream = InboundStream::new(
                Some(tx),
                Ingress::http(None, None, ResolvedRequestPolicy::default()),
                false,
                0xFFFF,
            );
            stream.delivery.push(data(b"a"));
            stream.delivery.push(data(b"b"));
            assert!(stream.delivery.has_backlog());
            (stream, rx)
        }

        let id = StreamId::new(1).expect("nonzero stream id");
        for response_first in [true, false] {
            let (stream, _rx) = backlogged_stream();
            let mut streams = InlineStreamMap::new();
            assert!(streams.insert(id, stream).is_none());
            let mut retained = 0;

            let mut entry = streams.occupied(id).expect("open stream");
            if response_first {
                entry.get_mut().mark_response_closed();
            } else {
                entry.get_mut().finish_request_input();
            }
            reconcile_closed_stream(entry, false, &mut retained);
            assert_eq!(retained, 0);

            let mut entry = streams.occupied(id).expect("half-closed stream");
            if response_first {
                entry.get_mut().finish_request_input();
            } else {
                entry.get_mut().mark_response_closed();
            }
            reconcile_closed_stream(entry, false, &mut retained);
            assert_eq!(retained, 1);

            let entry = streams.occupied(id).expect("retained closed stream");
            reconcile_closed_stream(entry, true, &mut retained);
            assert_eq!(retained, 1, "a retained stream is not counted twice");
            assert!(streams.contains_key(id));
        }
    }

    #[test]
    fn closed_stream_without_backlog_is_removed_without_retention() {
        let id = StreamId::new(1).expect("nonzero stream id");
        let stream = InboundStream::new(None, Ingress::WebSocket, true, 0xFFFF);
        let mut streams = InlineStreamMap::new();
        assert!(streams.insert(id, stream).is_none());
        let mut retained = 0;
        let mut entry = streams.occupied(id).expect("request-closed stream");
        assert!(entry.get_mut().mark_response_closed());

        reconcile_closed_stream(entry, false, &mut retained);

        assert_eq!(retained, 0);
        assert!(!streams.contains_key(id));
    }

    /// Regression: the terminal `EndStream` must queue behind backlogged
    /// `Data` — a side-channel send would truncate a backpressured body yet
    /// present it as complete.
    #[tokio::test]
    async fn end_stream_queues_behind_backlogged_data() {
        let (tx, mut rx) = mpsc::channel(1);
        let mut stream = InboundStream::new(
            Some(tx),
            Ingress::http(None, None, ResolvedRequestPolicy::default()),
            false,
            0xFFFF,
        );

        stream.delivery.push(data(b"a"));
        stream.delivery.push(data(b"b"));
        assert!(stream.delivery.has_backlog());

        let close = stream.finish_request_input();
        let RequestInputClose::Closed = close else {
            panic!("backlogged finish must queue the terminal input in place");
        };

        assert_data(rx.recv().await.expect("first chunk"), b"a");
        assert!(!stream.delivery.flush());
        assert_data(rx.recv().await.expect("second chunk"), b"b");
        assert!(stream.delivery.flush());
        assert!(matches!(
            rx.recv().await.expect("terminal input"),
            StreamInput::EndStream
        ));
    }

    #[tokio::test]
    async fn reset_never_waits_for_a_full_application_channel() {
        let (tx, mut rx) = mpsc::channel(1);
        let mut delivery = InputDelivery::new(Some(tx));
        delivery.push(data(b"in-channel"));
        delivery.push(data(b"backlog"));
        assert!(delivery.has_backlog());

        delivery.stop_with(StreamInput::Reset(super::frame::ErrorCode::CANCEL));
        assert!(matches!(delivery, InputDelivery::Stopped));
        assert_data(
            rx.recv()
                .await
                .expect("already queued body remains ordered"),
            b"in-channel",
        );
        assert!(
            rx.recv().await.is_none(),
            "a full channel fails closed by disconnecting instead of blocking reset"
        );
    }

    #[tokio::test]
    async fn backlogged_data_coalesces_without_delaying_open_delivery() {
        let (tx, mut rx) = mpsc::channel(1);
        let mut delivery = InputDelivery::new(Some(tx));

        delivery.push_compacting(data(b"a"), INPUT_COPY_MAX_FRAGMENT_BYTES);
        assert!(matches!(delivery, InputDelivery::Open(_)));
        delivery.push_compacting(data(b"b"), INPUT_COPY_MAX_FRAGMENT_BYTES);
        delivery.push_compacting(data(b"c"), INPUT_COPY_MAX_FRAGMENT_BYTES);
        delivery.push_compacting(data(b"d"), INPUT_COPY_MAX_FRAGMENT_BYTES);
        delivery.push_compacting(data(b"e"), INPUT_COPY_MAX_FRAGMENT_BYTES);

        let InputDelivery::Backlogged(queued) = &delivery else {
            panic!("full app channel must create a backlog");
        };
        assert_eq!(queued.queue.len(), 1);

        assert_data(rx.recv().await.expect("open-path body"), b"a");
        assert!(delivery.flush());
        assert_buffered_data(rx.recv().await.expect("coalesced backlog"), b"bcde");
    }

    #[tokio::test]
    async fn backlogged_http_medium_frames_batch_without_copying() {
        let (tx, mut rx) = mpsc::channel(1);
        let mut delivery = InputDelivery::new(Some(tx));
        let first = Bytes::from(vec![b'a'; 8 * 1024]);
        let second = Bytes::from(vec![b'b'; 8 * 1024]);
        let third = Bytes::from(vec![b'c'; 8 * 1024]);

        delivery.push_batched(
            data(b"open"),
            INPUT_COPY_MAX_FRAGMENT_BYTES,
            INPUT_CHUNK_MAX_BYTES,
        );
        delivery.push_batched(
            StreamInput::data(first.clone()),
            INPUT_COPY_MAX_FRAGMENT_BYTES,
            INPUT_CHUNK_MAX_BYTES,
        );
        delivery.push_batched(
            StreamInput::data(second.clone()),
            INPUT_COPY_MAX_FRAGMENT_BYTES,
            INPUT_CHUNK_MAX_BYTES,
        );
        delivery.push_batched(
            StreamInput::data(third.clone()),
            INPUT_COPY_MAX_FRAGMENT_BYTES,
            INPUT_CHUNK_MAX_BYTES,
        );

        let InputDelivery::Backlogged(queued) = &delivery else {
            panic!("full app channel must create a backlog");
        };
        assert_eq!(queued.queue.len(), 1);
        assert_data(rx.recv().await.expect("open-path body"), b"open");
        assert!(delivery.flush());
        assert_data_batch(rx.recv().await.expect("batched backlog"), &[
            first.as_ref(),
            second.as_ref(),
            third.as_ref(),
        ]);
    }

    #[test]
    fn websocket_backlog_copies_tiny_and_batches_medium_segments() {
        let (_rx_guard, mut delivery) = {
            let (tx, rx) = mpsc::channel(1);
            (rx, InputDelivery::new(Some(tx)))
        };
        delivery.push(data(b"open"));
        delivery.push_compacting(data(b"ws-a"), INPUT_COPY_MAX_FRAGMENT_BYTES);
        delivery.push_compacting(data(b"ws-b"), INPUT_COPY_MAX_FRAGMENT_BYTES);
        let InputDelivery::Backlogged(queued) = &delivery else {
            panic!("full app channel must create a backlog");
        };
        assert_eq!(queued.queue.len(), 1);
        assert!(matches!(
            queued.queue.front(),
            Some(StreamInput::BufferedData { body, .. }) if body.as_ref() == b"ws-aws-b"
        ));

        let (tx, _rx) = mpsc::channel(1);
        let mut delivery = InputDelivery::new(Some(tx));
        let first = Bytes::from(vec![b'a'; 8 * 1024]);
        let second = Bytes::from(vec![b'b'; 8 * 1024]);
        delivery.push(data(b"open"));
        delivery.push_batched(
            StreamInput::data(first.clone()),
            INPUT_COPY_MAX_FRAGMENT_BYTES,
            INPUT_CHUNK_MAX_BYTES,
        );
        delivery.push_batched(
            StreamInput::data(second.clone()),
            INPUT_COPY_MAX_FRAGMENT_BYTES,
            INPUT_CHUNK_MAX_BYTES,
        );
        let InputDelivery::Backlogged(queued) = &delivery else {
            panic!("full app channel must create a backlog");
        };
        assert_eq!(queued.queue.len(), 1);
        let input = queued.queue.front().expect("batched input");
        let StreamInput::DataBatch {
            bodies, body_bytes, ..
        } = input
        else {
            panic!("medium segments must retain zero-copy ownership");
        };
        assert_eq!(*body_bytes, first.len() + second.len());
        assert_eq!(bodies[0].as_ptr(), first.as_ptr());
        assert_eq!(bodies[1].as_ptr(), second.as_ptr());
    }

    async fn fragmented_backlog_is_byte_bounded(ingress: Ingress) {
        const FRAME_BYTES: usize = 128;
        const FRAME_COUNT: usize = 2 * INPUT_CHUNK_MAX_BYTES / FRAME_BYTES + 3;
        const BODY_BYTES: usize = FRAME_COUNT * FRAME_BYTES;

        let flow = Arc::new(H2InputCreditQueue::default());
        let stream_id = StreamId::new(1).expect("non-zero stream id");
        let (tx, mut rx) = mpsc::channel(1);
        let mut stream = InboundStream::new(Some(tx), ingress, false, 0x7FFF_FFFF);

        for index in 0..FRAME_COUNT {
            let body = if index & 1 == 0 {
                Bytes::from_static(&[b'a'; FRAME_BYTES])
            } else {
                Bytes::from_static(&[b'b'; FRAME_BYTES])
            };
            stream.push_body_data(
                body,
                flow.credit(stream_id, NonZeroU32::new(FRAME_BYTES as u32).unwrap()),
            );
        }
        assert!(!flow.has_pending(), "queued input must retain every credit");

        let InputDelivery::Backlogged(queued) = &stream.delivery else {
            panic!("a stalled one-slot app channel must have a backlog");
        };
        assert_eq!(queued.queue.len(), 3, "two full chunks and a partial tail");

        stream.delivery.push(StreamInput::EndStream);
        let mut consumed = Vec::with_capacity(BODY_BYTES);
        loop {
            let input = rx.recv().await.expect("input remains connected");
            match input {
                StreamInput::Data { body, credit } => {
                    consumed.extend_from_slice(&body);
                    credit.expect("H2 data retains credit").release();
                },
                StreamInput::BufferedData { body, credit } => {
                    consumed.extend_from_slice(&body);
                    credit.expect("H2 data retains merged credit").release();
                },
                StreamInput::DataBatch { bodies, credit, .. } => {
                    for body in bodies {
                        consumed.extend_from_slice(&body);
                    }
                    credit.expect("H2 data retains merged credit").release();
                },
                StreamInput::EndStream => break,
                StreamInput::Reset(code) => panic!("unexpected reset: {code}"),
            }
            stream.delivery.flush();
        }
        let expected: Vec<_> = (0..FRAME_COUNT)
            .flat_map(|index| [if index & 1 == 0 { b'a' } else { b'b' }; FRAME_BYTES])
            .collect();
        assert_eq!(consumed, expected, "coalescing preserves every byte");
        assert!(!stream.delivery.has_backlog());

        let mut released = Vec::new();
        flow.drain_into(&mut released);
        assert_eq!(released.len(), 1, "same-stream releases coalesce");
        assert_eq!(released[0].stream_id, stream_id);
        assert_eq!(released[0].bytes.get() as usize, BODY_BYTES);
        assert!(!flow.has_pending());
    }

    #[tokio::test]
    async fn fragmented_http_backlog_has_bounded_nodes_and_exact_credit() {
        fragmented_backlog_is_byte_bounded(Ingress::http(
            None,
            None,
            ResolvedRequestPolicy::default(),
        ))
        .await;
    }

    #[tokio::test]
    async fn fragmented_websocket_backlog_has_bounded_nodes_and_exact_credit() {
        fragmented_backlog_is_byte_bounded(Ingress::WebSocket).await;
    }

    /// A fully protocol-closed stream remains addressable by released-credit
    /// notifications until its terminal backlog has drained.
    #[tokio::test]
    async fn fully_closed_stream_retains_terminal_backlog() {
        let (tx, mut rx) = mpsc::channel(1);
        let mut stream = InboundStream::new(
            Some(tx),
            Ingress::http(None, None, ResolvedRequestPolicy::default()),
            false,
            0xFFFF,
        );
        stream.mark_response_closed();

        stream.delivery.push(data(b"a"));
        stream.delivery.push(data(b"b"));

        let close = stream.finish_request_input();
        let RequestInputClose::Closed = close else {
            panic!("fully closed stream must stay until its backlog drains");
        };

        assert_data(rx.recv().await.expect("first chunk"), b"a");
        assert!(!stream.delivery.flush());
        assert_data(rx.recv().await.expect("second chunk"), b"b");
        assert!(stream.delivery.flush());
        assert!(matches!(
            rx.recv().await.expect("terminal input"),
            StreamInput::EndStream
        ));
    }

    /// Empty-backlog completion uses the same nonblocking delivery path.
    #[tokio::test]
    async fn idle_delivery_completion_queues_terminal_in_channel() {
        let (tx, mut rx) = mpsc::channel(4);
        let mut stream = InboundStream::new(
            Some(tx),
            Ingress::http(None, None, ResolvedRequestPolicy::default()),
            false,
            0xFFFF,
        );

        let close = stream.finish_request_input();
        assert!(matches!(close, RequestInputClose::Closed));
        assert!(matches!(stream.delivery, InputDelivery::Open(_)));
        assert!(matches!(rx.recv().await, Some(StreamInput::EndStream)));
    }

    #[test]
    fn receive_window_replenishes_only_released_bytes() {
        let mut window = ReceiveWindowState::new(100);
        window.receive(60).expect("frame fits the window");
        assert!(window.take_update(50).is_none());

        window.release(49);
        assert!(window.take_update(50).is_none());
        window.release(1);
        assert_eq!(window.take_update(50).map(WindowIncrement::get), Some(50));
        assert!(window.receive(91).is_err());
    }

    #[test]
    fn receive_window_covers_zero_exhaustion_and_rejected_overdraw() {
        let mut zero = ReceiveWindowState::new(0);
        zero.receive(0)
            .expect("zero-length frame fits a zero window");
        assert!(zero.receive(1).is_err());

        let mut exact = ReceiveWindowState::new(100);
        exact.receive(100).expect("the exact window fits");
        assert_eq!(exact.recv_window.0, 0);
        assert!(exact.receive(1).is_err());
        assert_eq!(
            exact.recv_window.0, 0,
            "an overdraw leaves the window exhausted"
        );

        let mut overdraw = ReceiveWindowState::new(100);
        assert!(overdraw.receive(101).is_err());
        assert!(overdraw.receive(u32::MAX).is_err());
        assert_eq!(
            overdraw.recv_window.0, 100,
            "an overdraw preserves usable credit"
        );
    }

    #[test]
    fn receive_window_releases_back_to_the_31_bit_maximum() {
        let max = super::frame::MAX_FLOW_CONTROL_WINDOW;
        let mut window = ReceiveWindowState::new(max);
        assert!(window.receive(u32::MAX).is_err());
        assert_eq!(window.recv_window.0, i32::MAX);
        window
            .receive(max)
            .expect("the maximum window fits exactly");
        window.release(max);
        let update = window
            .take_update(max)
            .expect("released maximum becomes an update");
        assert_eq!(update.get(), max);
        assert_eq!(window.recv_window.0, 0);
        window.commit_update(update);
        assert_eq!(window.recv_window.0, i32::MAX);
    }

    #[test]
    fn connection_and_stream_receive_windows_account_independently() {
        let mut connection = ReceiveWindowState::new(10);
        let mut stream = ReceiveWindowState::new(6);

        connection.receive(6).expect("connection admits the frame");
        stream.receive(6).expect("stream admits the frame");
        connection.release(6);
        stream.release(6);

        let connection_update = connection.take_update(6).expect("connection update");
        let stream_update = stream.take_update(6).expect("stream update");
        assert_eq!(connection_update.get(), 6);
        assert_eq!(stream_update.get(), 6);
        assert_eq!(connection.recv_window.0, 4);
        assert_eq!(stream.recv_window.0, 0);
        connection.commit_update(connection_update);
        assert_eq!(stream.recv_window.0, 0);
        stream.commit_update(stream_update);
        assert_eq!(connection.recv_window.0, 10);
        assert_eq!(stream.recv_window.0, 6);
    }

    #[test]
    fn h2_credit_releases_exactly_once() {
        let flow = Arc::new(H2InputCreditQueue::default());
        let stream_id = StreamId::new(1).expect("non-zero stream id");
        flow.credit(stream_id, NonZeroU32::new(7).unwrap())
            .release();

        assert!(flow.has_pending());
        let mut released = Vec::new();
        flow.drain_into(&mut released);
        assert_eq!(released.len(), 1);
        assert_eq!(released[0].stream_id, stream_id);
        assert_eq!(released[0].bytes.get(), 7);
        assert!(!flow.has_pending());
    }

    #[test]
    fn receiver_close_releases_channel_and_backlog_credit() {
        let flow = Arc::new(H2InputCreditQueue::default());
        let stream_id = StreamId::new(1).expect("non-zero stream id");
        let (tx, rx) = mpsc::channel(1);
        let mut delivery = InputDelivery::new(Some(tx));
        delivery.push(StreamInput::h2_data(
            Bytes::from_static(b"a"),
            flow.credit(stream_id, NonZeroU32::new(4).unwrap()),
        ));
        delivery.push(StreamInput::h2_data(
            Bytes::from_static(b"b"),
            flow.credit(stream_id, NonZeroU32::new(5).unwrap()),
        ));
        assert!(delivery.has_backlog());

        drop(rx);
        assert!(flow.has_pending());
        assert!(delivery.flush());
        assert!(matches!(delivery, InputDelivery::Stopped));

        let mut released = Vec::new();
        flow.drain_into(&mut released);
        assert_eq!(
            released
                .iter()
                .map(|release| release.bytes.get())
                .sum::<u32>(),
            9,
        );
    }

    #[test]
    fn released_receive_credit_is_not_advertised_until_output_commit() {
        let mut window = super::ReceiveWindowState::new(8);
        window.receive(8).unwrap();
        window.release(8);
        let update = window.take_update(1).unwrap();
        assert!(window.receive(1).is_err());
        window.commit_update(update);
        window.receive(8).unwrap();
        assert!(window.receive(1).is_err());
    }
}
