//! HTTP input ownership, receive delivery and the Python ASGI handles.
use std::collections::VecDeque;
use std::sync::atomic::{AtomicU8, AtomicU64, Ordering};
use std::sync::{Arc, OnceLock};
use std::task::{Context, Poll, Waker};

use bytes::Bytes;
use parking_lot::Mutex;
use pyo3::prelude::*;
use pyo3::types::{PyBytes, PyDict, PyWeakrefReference};
use pyo3_extra::dict;
use tokio::sync::mpsc::error::TryRecvError;
use tokio::sync::{Mutex as AsyncMutex, Notify, OwnedMutexGuard, mpsc, oneshot};

use super::{
    HttpOutboundEvent, ParkedReceive, new_waiter_future, parse_http_outbound_event, ready_awaitable,
};
#[cfg(unix)]
use crate::config::PATHSEND_PRELOAD_MAX;
use crate::error::{AsgiError, H2CornError};
use crate::http::app::{CompleteSendOutcome, HttpSendDisposition, HttpSendState};
use crate::pyapi::errors::into_pyerr;
use crate::pyloop::{
    CancelTicket, CatchUnwindFuture, PumpEvent, ResolveOp, ResolvePayload, Shard, WeakShard,
    runtime,
};
use crate::runtime::{H2InputCredit, StreamInput, merge_h2_input_credit};

/// Maximum total bytes coalesced across consecutive immediately-available
/// `StreamInput::Data` chunks into a single `HttpInboundEvent::RequestBatch`.
pub(crate) const HTTP_RECEIVE_COALESCE_MAX_BYTES: usize = 64 * 1024;

#[derive(Debug)]
struct HttpReceiveState {
    disconnect: Arc<RequestInputShared>,
}

#[derive(Debug)]
enum HttpInboundEvent {
    Request {
        body: Bytes,
        more_body: bool,
        credit: Option<H2InputCredit>,
    },
    RequestBatch {
        bodies: Vec<Bytes>,
        body_bytes: usize,
        more_body: bool,
        credit: Option<H2InputCredit>,
    },
    HttpDisconnect,
}

#[derive(Debug, Default)]
struct HttpInputQueue {
    first_read: Option<Arc<dyn crate::runtime::InputDemand>>,
    // A cancelled delivery precedes even the lookahead saved by coalescing.
    // Allocate its storage only when cancellation wins the delivery race.
    requeued: Option<Box<HttpInboundEvent>>,
    pending: Option<StreamInput>,
    receiver: Option<mpsc::Receiver<StreamInput>>,
    waker: Option<Waker>,
    response_waker: Option<Waker>,
}

// Zero is open. Finishing the response always retires delivery, but not vice versa.
#[derive(Clone, Copy)]
#[repr(u8)]
enum InputClosure {
    Retired = 1,
    ResponseFinished = 2,
}

#[derive(Debug, Default)]
pub(crate) struct RequestInputShared {
    input: Mutex<HttpInputQueue>,
    closure: AtomicU8,
    app_started: OnceLock<()>,
    waits: Mutex<ReceiveWaits>,
    notify: Notify,
}

/// Guards can retire in any order (e.g. cancelling a later receive).
/// On peer loss seal registration, then wait for exactly the remaining
/// guards. Subsequent receives cannot satisfy or prolong that wait.
#[derive(Debug, Default)]
struct ReceiveWaits {
    pending: usize,
    sealed: bool,
}

/// Optional request-body accounting capability. The allocation exists only
/// when access logging consumes it, keeping the default request signal small.
/// Diagnostic byte totals clamp at u64::MAX.
#[derive(Clone, Debug, Default)]
pub(crate) struct RequestBodyCounter {
    bytes: Arc<AtomicU64>,
}

impl RequestInputShared {
    pub(crate) fn on_first_read(&self, gate: Arc<dyn crate::runtime::InputDemand>) {
        self.input.lock().first_read = Some(gate);
    }

    pub(crate) fn set_pending(&self, item: StreamInput) {
        let mut input = self.input.lock();
        debug_assert!(input.pending.is_none());
        input.pending = Some(item);
    }

    pub(crate) fn requeue_chunk_with_pending(
        &self,
        body: Bytes,
        credit: Option<crate::runtime::H2InputCredit>,
        pending: StreamInput,
    ) {
        let mut input = self.input.lock();
        debug_assert!(input.requeued.is_none() && input.pending.is_none());
        input.requeued = Some(Box::new(HttpInboundEvent::Request {
            body,
            more_body: true,
            credit,
        }));
        input.pending = Some(pending);
    }

    fn bind_input(&self, receiver: mpsc::Receiver<StreamInput>) {
        let mut input = self.input.lock();
        if !self.is_retired() {
            input.receiver = Some(receiver);
        }
    }

    pub(crate) fn retire(&self) {
        self.close_input(InputClosure::Retired);
    }

    /// Dropping `receive` alone retires delivery, but does not complete the
    /// ASGI response or release a half-open HTTP/2 request from its deadline.
    pub(crate) fn finish_response(&self) {
        self.close_input(InputClosure::ResponseFinished);
    }

    fn close_input(&self, target: InputClosure) {
        if self.closure.load(Ordering::Acquire) >= target as u8 {
            return;
        }
        let mut input = self.input.lock();
        // All writers hold this lock. Recheck so a retire that waited for
        // a competing finish cannot move the state backwards.
        if self.closure.load(Ordering::Relaxed) >= target as u8 {
            return;
        }
        let response_waker = match target {
            InputClosure::Retired => None,
            InputClosure::ResponseFinished => input.response_waker.take(),
        };
        let receiver = input.receiver.take();
        let pending = input.pending.take();
        let requeued = input.requeued.take();
        let waker = input.waker.take();
        // Publish only after detaching every owner. Return credit and wake
        // waiters outside the lock, even if the app keeps receive alive.
        self.closure.store(target as u8, Ordering::Release);
        drop(input);
        // A later reader may be waiting for a previous delivery's source
        // lock, not for the body channel. Retirement supersedes both.
        self.notify.notify_waiters();
        drop(requeued);
        drop(pending);
        drop(receiver);
        if let Some(waker) = waker {
            waker.wake();
        }
        if let Some(waker) = response_waker {
            waker.wake();
        }
    }

    pub(crate) fn response_finished(&self) -> bool {
        self.closure.load(Ordering::Acquire) == InputClosure::ResponseFinished as u8
    }

    /// One waiter per stream: either the HTTP/2 connection owner after an
    /// early END_STREAM or the WebSocket handshake watching for retirement.
    pub(crate) fn poll_response_finished(&self, cx: &Context<'_>) -> Poll<()> {
        let mut input = self.input.lock();
        if self.response_finished() {
            return Poll::Ready(());
        }
        register_waiter(&mut input.response_waker, cx.waker());
        Poll::Pending
    }

    fn is_retired(&self) -> bool {
        self.closure.load(Ordering::Acquire) >= InputClosure::Retired as u8
    }

    pub(crate) fn mark_app_started(&self) {
        self.app_started.get_or_init(|| ());
        self.notify.notify_waiters();
    }

    pub(crate) async fn wait_app_started(&self) {
        self.wait_until(|s| s.app_started.get().is_some()).await;
    }

    // All changes broadcast. Creating `notified` before testing the
    // predicate covers a broadcast even before the future's first poll.
    async fn wait_until(&self, ready: impl Fn(&Self) -> bool) {
        loop {
            let notified = self.notify.notified();
            if ready(self) {
                return;
            }
            notified.await;
        }
    }

    /// Stop counting new registrations before cancellation. The connection
    /// and the WebSocket handshake may both await the same set of readers.
    pub(crate) fn seal_receives(self: &Arc<Self>) -> Option<PendingReceives> {
        let pending = {
            let mut waits = self.waits.lock();
            waits.sealed = true;
            waits.pending
        };
        (pending != 0).then(|| PendingReceives(Arc::clone(self)))
    }

    pub(super) fn begin_wait(self: &Arc<Self>) -> Option<ReceiveWaitGuard> {
        let mut waits = self.waits.lock();
        if waits.sealed {
            return None;
        }
        waits.pending = waits
            .pending
            .checked_add(1)
            .expect("one guard per live receive");
        drop(waits);
        Some(ReceiveWaitGuard(Arc::clone(self)))
    }
}

fn register_waiter(slot: &mut Option<Waker>, current: &Waker) {
    if let Some(waker) = slot {
        waker.clone_from(current);
    } else {
        *slot = Some(current.clone());
    }
}

impl RequestBodyCounter {
    pub(crate) fn add(&self, len: u64) {
        self.bytes
            .update(Ordering::Relaxed, Ordering::Relaxed, |bytes| {
                bytes.saturating_add(len)
            });
    }

    pub(crate) fn load(&self) -> u64 {
        self.bytes.load(Ordering::Relaxed)
    }
}

/// Wait for all receives registered before peer loss to either publish
/// a resolution to the owning loop or be withdrawn by the caller.
pub(crate) struct PendingReceives(Arc<RequestInputShared>);

impl PendingReceives {
    pub(crate) async fn wait(self) {
        self.0.wait_until(|s| s.waits.lock().pending == 0).await;
    }
}

pub(super) struct ReceiveWaitGuard(Arc<RequestInputShared>);

impl Drop for ReceiveWaitGuard {
    fn drop(&mut self) {
        let mut waits = self.0.waits.lock();
        debug_assert!(waits.pending > 0, "registered receive");
        waits.pending = waits.pending.saturating_sub(1);
        if waits.sealed && waits.pending == 0 {
            drop(waits);
            self.0.notify.notify_waiters();
        }
    }
}

enum HttpReceiveKind {
    Buffered(BufferedInput),
    Stream(ReceiveDriver),
}

/// No channel for a known body. The send owner arbitrates the one event
/// (even for an empty request) and wakes receivers waiting beyond EOF.
struct BufferedInput {
    body: Option<Mutex<Bytes>>,
    finished: HttpSendState,
}

impl BufferedInput {
    /// A size miss leaves the same event available to either read operation.
    fn take(&self, max_bytes: usize) -> Option<Bytes> {
        let Some(body) = &self.body else {
            return self.finished.take_buffered_request().then(Bytes::new);
        };
        let mut slot = body.lock();
        if slot.len() > max_bytes {
            return None;
        }
        // Claim before moving any bytes. A concurrent reader must not see an
        // emptied slot while the flag still says a request is available.
        let claimed = self.finished.take_buffered_request();
        let data = std::mem::take(&mut *slot);
        drop(slot);
        claimed.then_some(data)
    }
}

impl HttpInputQueue {
    // Only explicit EOF completes the body. Keep any other lookahead
    // (including Reset) in order, and never wait for the next chunk.
    fn consume_ready_end(&mut self) -> bool {
        debug_assert!(self.pending.is_none());
        match self.receiver.as_mut().and_then(|rx| rx.try_recv().ok()) {
            Some(StreamInput::EndStream) => true,
            next => {
                self.pending = next;
                false
            },
        }
    }

    fn coalesce_data(
        &mut self,
        first_body: Bytes,
        mut total_credit: Option<H2InputCredit>,
    ) -> HttpInboundEvent {
        let mut total_bytes = first_body.len();
        let mut first_body = Some(first_body);
        let mut bodies = Vec::new();
        let more_body = loop {
            // Even a full chunk can consume an immediately following EOF.
            if self.consume_ready_end() {
                break false;
            }
            if total_bytes >= HTTP_RECEIVE_COALESCE_MAX_BYTES {
                break true;
            }
            let (body, credit) = match self.pending.take() {
                Some(StreamInput::Data { body, credit }) => (body, credit),
                other => {
                    self.pending = other;
                    break true;
                },
            };
            let combined = total_bytes.saturating_add(body.len());
            if combined > HTTP_RECEIVE_COALESCE_MAX_BYTES {
                self.pending = Some(StreamInput::Data { body, credit });
                break true;
            }
            if let Some(first) = first_body.take() {
                bodies.push(first);
            }
            total_bytes = combined;
            bodies.push(body);
            merge_h2_input_credit(&mut total_credit, credit);
        };
        if bodies.is_empty() {
            HttpInboundEvent::Request {
                body: first_body.expect("single chunk remains when nothing coalesced"),
                more_body,
                credit: total_credit,
            }
        } else {
            HttpInboundEvent::RequestBatch {
                bodies,
                body_bytes: total_bytes,
                more_body,
                credit: total_credit,
            }
        }
    }
}

/// Consume the same queue as a streaming `receive`, including HTTP/2
/// lookahead and demand. Each event releases its credit before the next
/// pull so the upload can make progress even with a small flow window.
/// Only the protocol reader can publish EOF, after validating the length.
pub(crate) async fn collect_request_body(
    rx: mpsc::Receiver<StreamInput>,
    disconnect: Arc<RequestInputShared>,
    size: usize,
) -> Option<Bytes> {
    disconnect.bind_input(rx);
    let input = HttpReceiveState { disconnect };
    let mut buffer = bytes::BytesMut::new();
    loop {
        let more = match input.pull().await {
            HttpInboundEvent::HttpDisconnect => return None,
            HttpInboundEvent::Request {
                body, more_body, ..
            } => {
                if !more_body && buffer.is_empty() {
                    debug_assert_eq!(body.len(), size);
                    return Some(body);
                }
                buffer.extend_from_slice(&body);
                more_body
            },
            HttpInboundEvent::RequestBatch {
                bodies,
                body_bytes,
                more_body,
                ..
            } => {
                buffer.reserve(body_bytes);
                for body in bodies {
                    buffer.extend_from_slice(&body);
                }
                more_body
            },
        };
        if !more {
            debug_assert_eq!(buffer.len(), size);
            return Some(buffer.freeze());
        }
    }
}

impl HttpReceiveState {
    // The synchronous path never registers a waiter. A worker poll holds the
    // same lock through registration or coalescing, but not through retire().
    fn next_event(&self, cx: Option<&mut Context<'_>>) -> Option<HttpInboundEvent> {
        if let Some(terminal) = self.retired_event() {
            return Some(terminal);
        }
        let mut queue = self.disconnect.input.lock();
        if let Some(gate) = queue.first_read.take() {
            // Notification takes the writer ingress lock. Transfer the one-shot
            // under our lock, then let retirement race the revocable grant.
            drop(queue);
            gate.start_reading();
            queue = self.disconnect.input.lock();
        }
        if let Some(event) = queue.requeued.take() {
            return Some(*event);
        }
        let input = if let Some(pending) = queue.pending.take() {
            Some(pending)
        } else {
            match (queue.receiver.as_mut(), cx) {
                (Some(receiver), Some(cx)) => match receiver.poll_recv(cx) {
                    Poll::Ready(input) => {
                        queue.waker = None;
                        input
                    },
                    Poll::Pending => {
                        register_waiter(&mut queue.waker, cx.waker());
                        return None;
                    },
                },
                (Some(receiver), None) => match receiver.try_recv() {
                    Ok(input) => Some(input),
                    Err(TryRecvError::Empty) => return None,
                    Err(TryRecvError::Disconnected) => None,
                },
                (None, _) => None,
            }
        };
        Some(match input {
            Some(StreamInput::Data { body, credit }) => queue.coalesce_data(body, credit),
            Some(StreamInput::BufferedData { body, credit }) => HttpInboundEvent::Request {
                body: body.freeze(),
                more_body: !queue.consume_ready_end(),
                credit,
            },
            Some(StreamInput::DataBatch {
                bodies,
                body_bytes,
                credit,
            }) => HttpInboundEvent::RequestBatch {
                bodies,
                body_bytes,
                more_body: !queue.consume_ready_end(),
                credit,
            },
            Some(StreamInput::EndStream) => HttpInboundEvent::Request {
                body: Bytes::new(),
                more_body: false,
                credit: None,
            },
            Some(StreamInput::Reset(_)) | None => {
                drop(queue);
                self.disconnect.retire();
                HttpInboundEvent::HttpDisconnect
            },
        })
    }

    /// Return the unpublished event to its input owner unless already retired.
    fn requeue(&self, event: HttpInboundEvent) {
        // Retirement either takes this event with the receiver or has
        // already won. Never install a credit after the queue is drained.
        let mut queue = self.disconnect.input.lock();
        if !self.disconnect.is_retired() {
            debug_assert!(queue.requeued.is_none(), "at most one receive in flight");
            queue.requeued = Some(Box::new(event));
        }
    }

    fn try_pull(&self) -> Option<HttpInboundEvent> {
        self.next_event(None)
    }

    async fn pull(&self) -> HttpInboundEvent {
        std::future::poll_fn(|cx| self.next_event(Some(cx)).map_or(Poll::Pending, Poll::Ready))
            .await
    }

    /// Retirement supersedes data pulled but not yet published.
    fn retired_event(&self) -> Option<HttpInboundEvent> {
        self.disconnect
            .is_retired()
            .then_some(HttpInboundEvent::HttpDisconnect)
    }
}

impl Drop for HttpReceiveState {
    fn drop(&mut self) {
        self.disconnect.retire();
    }
}

/// Keep the source locked until the loop publishes this event or returns
/// it to the queue after a cancellation race.
struct ReceiveResolve {
    event: HttpInboundEvent,
    guard: OwnedMutexGuard<HttpReceiveState>,
}

impl ResolveOp for ReceiveResolve {
    fn convert(&self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        // The worker can pull data just before retirement but the loop may
        // not run until afterwards. The original event still owns its credit.
        let terminal = self.guard.retired_event();
        build_http_inbound_event_ref(py, terminal.as_ref().unwrap_or(&self.event))
    }

    fn requeue(self: Box<Self>) {
        let Self { event, guard } = *self;
        guard.requeue(event);
    }
}

#[derive(Default)]
struct ReceiveWaiterQueue {
    next_ticket: u64,
    queue: VecDeque<ParkedReceive>,
    active_ticket: Option<u64>,
    active_cancelled: bool,
    worker_running: bool,
    driver_dropped: bool,
}

impl ReceiveWaiterQueue {
    #[expect(
        clippy::missing_const_for_fn,
        reason = "VecDeque::is_empty is not const on Kani's bundled rustc"
    )]
    fn is_idle(&self) -> bool {
        self.active_ticket.is_none() && self.queue.is_empty()
    }

    fn is_cancelled(&self, ticket: u64) -> bool {
        self.active_ticket == Some(ticket) && self.active_cancelled
    }
}

struct ReceiveDriverShared {
    disconnect: Arc<RequestInputShared>,
    source: Arc<AsyncMutex<HttpReceiveState>>,
    waiter: Mutex<ReceiveWaiterQueue>,
    wake: Notify,
    cancel_notify: Notify,
}

impl CancelTicket for ReceiveDriverShared {
    fn cancel(&self, ticket: u64) {
        let mut queue = self.waiter.lock();
        if queue.active_ticket == Some(ticket) {
            queue.active_cancelled = true;
            drop(queue);
            self.cancel_notify.notify_one();
            return;
        }
        let pos = queue.queue.iter().position(|entry| entry.ticket == ticket);
        let removed = pos.and_then(|index| queue.queue.remove(index));
        drop(queue);
        drop(removed);
    }
}

/// Persistent per-stream receive coordinator.
///
/// The first parked `receive()` lazily spawns one Tokio worker task that stays
/// alive for subsequent parked receives on the same stream, avoiding a per-chunk
/// `tokio::spawn` while preserving FIFO ordering, cancellation, and requeueing.
struct ReceiveDriver {
    shared: Arc<ReceiveDriverShared>,
}

impl ReceiveDriver {
    fn new(source: HttpReceiveState) -> Self {
        Self {
            shared: Arc::new(ReceiveDriverShared {
                disconnect: Arc::clone(&source.disconnect),
                source: Arc::new(AsyncMutex::new(source)),
                waiter: Mutex::new(ReceiveWaiterQueue::default()),
                wake: Notify::new(),
                cancel_notify: Notify::new(),
            }),
        }
    }

    fn receive<'py>(&self, py: Python<'py>, shard: &WeakShard) -> PyResult<Bound<'py, PyAny>> {
        if let Ok(guard) = self.shared.source.try_lock()
            && self.shared.waiter.lock().is_idle()
            && let Some(event) = guard.try_pull()
        {
            return ready_awaitable(py, build_http_inbound_event_ref(py, &event)?);
        }
        // Every parked receive must already count when the caller gets its
        // awaitable, even if the preceding delivery still owns the source.
        let signal = &self.shared.disconnect;
        if signal.is_retired() {
            return ready_disconnect(py);
        }
        let Some(shard) = shard.upgrade() else {
            return ready_disconnect(py);
        };
        let Some(wait_guard) = signal.begin_wait() else {
            return ready_disconnect(py);
        };

        // Slow path: a duck future resolved through the pump by this stream's
        // persistent waiter task. Cancellation either unblocks the waiter before it
        // consumes (mpsc recv is cancel-safe) or the pump requeues the in-flight event.
        let (fut, waiter_fut) = new_waiter_future(py, &shard)?;
        let (ticket, should_spawn) = {
            let mut queue = self.shared.waiter.lock();
            let ticket = queue.next_ticket;
            queue.next_ticket = ticket.wrapping_add(1);
            queue.queue.push_back(ParkedReceive {
                ticket,
                shard,
                fut: waiter_fut,
                wait_guard: Some(wait_guard),
            });
            let should_spawn = !queue.worker_running;
            if should_spawn {
                queue.worker_running = true;
            }
            drop(queue);
            (ticket, should_spawn)
        };
        let cancel_target: Arc<dyn CancelTicket> =
            Arc::clone(&self.shared) as Arc<dyn CancelTicket>;
        fut.get().set_cancel_ticket(cancel_target, ticket);
        if should_spawn {
            runtime().spawn(run_receive_worker(Arc::clone(&self.shared)));
        } else {
            self.shared.wake.notify_one();
        }
        Ok(fut.into_bound(py).into_any())
    }
}

impl Drop for ReceiveDriver {
    fn drop(&mut self) {
        let mut queue = self.shared.waiter.lock();
        queue.driver_dropped = true;
        drop(queue);
        self.shared.wake.notify_one();
    }
}

impl ReceiveDriverShared {
    async fn pull(&self) -> ResolvePayload {
        // Body delivery needs exclusive access until the pump can commit or
        // requeue it. Disconnect is repeatable and needs no such round trip.
        let guard = tokio::select! {
            biased;
            guard = Arc::clone(&self.source).lock_owned() => guard,
            () = self.disconnect.wait_until(RequestInputShared::is_retired) => return disconnect_payload(),
        };
        let event = guard.pull().await;
        if matches!(event, HttpInboundEvent::HttpDisconnect) {
            drop(guard);
            return disconnect_payload();
        }
        ResolvePayload::Op(Box::new(ReceiveResolve { event, guard }))
    }
}

async fn run_receive_worker(shared: Arc<ReceiveDriverShared>) {
    loop {
        let ParkedReceive {
            ticket,
            shard,
            fut,
            wait_guard,
        } = loop {
            let notified = shared.wake.notified();
            let step = {
                let mut queue = shared.waiter.lock();
                if let Some(entry) = queue.queue.pop_front() {
                    queue.active_ticket = Some(entry.ticket);
                    queue.active_cancelled = false;
                    Some(Some(entry))
                } else if queue.driver_dropped {
                    queue.worker_running = false;
                    Some(None)
                } else {
                    None
                }
            };
            match step {
                Some(Some(entry)) => break entry,
                Some(None) => return,
                None => notified.await,
            }
        };

        let outcome = CatchUnwindFuture(async {
            let cancel = async {
                loop {
                    let notified = shared.cancel_notify.notified();
                    if shared.waiter.lock().is_cancelled(ticket) {
                        return;
                    }
                    notified.await;
                }
            };
            tokio::select! {
                biased;
                () = cancel => None,
                result = shared.pull() => Some(result),
            }
        })
        .await;

        {
            let mut queue = shared.waiter.lock();
            if queue.active_ticket == Some(ticket) {
                queue.active_ticket = None;
                queue.active_cancelled = false;
            }
        }

        match outcome {
            Ok(Some(payload)) => {
                shard.push(PumpEvent::Resolve { fut, payload });
            },
            Ok(None) => {
                drop(fut);
            },
            Err(panic_payload) => {
                shard.waiter_panicked(fut, "receive waiter", panic_payload.as_ref());
            },
        }
        // Only release cancellation once this ticket is in the pump or withdrawn.
        drop(wait_guard);
    }
}

fn disconnect_payload() -> ResolvePayload {
    ResolvePayload::Simple(Box::new(|py| {
        build_http_inbound_event(py, HttpInboundEvent::HttpDisconnect)
    }))
}

fn ready_disconnect(py: Python<'_>) -> PyResult<Bound<'_, PyAny>> {
    ready_awaitable(
        py,
        build_http_inbound_event(py, HttpInboundEvent::HttpDisconnect)?,
    )
}

fn build_http_inbound_event(py: Python<'_>, event: HttpInboundEvent) -> PyResult<Py<PyAny>> {
    let result = build_http_inbound_event_ref(py, &event);
    if let HttpInboundEvent::Request {
        credit: Some(credit),
        ..
    }
    | HttpInboundEvent::RequestBatch {
        credit: Some(credit),
        ..
    } = event
    {
        credit.release();
    }
    result
}

fn build_http_inbound_event_ref(py: Python<'_>, event: &HttpInboundEvent) -> PyResult<Py<PyAny>> {
    let dict = match event {
        HttpInboundEvent::Request {
            body, more_body, ..
        } => dict!(py, {
            "type" => "http.request",
            if !body.is_empty() => {
                "body" => PyBytes::new(py, body.as_ref()),
            },
            if *more_body => {
                "more_body" => true,
            },
        }),
        HttpInboundEvent::RequestBatch {
            bodies,
            body_bytes,
            more_body,
            ..
        } => {
            debug_assert_eq!(*body_bytes, bodies.iter().map(Bytes::len).sum::<usize>());
            let body = PyBytes::from_slices(py, bodies.iter().map(Bytes::as_ref))?;
            dict!(py, {
                "type" => "http.request",
                "body" => body,
                if *more_body => {
                    "more_body" => true,
                },
            })
        },
        HttpInboundEvent::HttpDisconnect => dict!(py, {
            "type" => "http.disconnect",
        }),
    };
    Ok(dict.into_any().unbind())
}

#[pyclass(frozen, immutable_type, name = "_HttpReceive", freelist = 64)]
pub(crate) struct PyHttpReceive {
    shard: WeakShard,
    kind: HttpReceiveKind,
}

impl PyHttpReceive {
    pub(crate) fn new_buffered(shard: &Shard, body: Bytes, finished: HttpSendState) -> Self {
        Self {
            shard: Arc::downgrade(shard),
            kind: HttpReceiveKind::Buffered(BufferedInput {
                body: (!body.is_empty()).then(|| Mutex::new(body)),
                finished,
            }),
        }
    }

    pub(crate) fn new_stream(
        shard: &Shard,
        rx: mpsc::Receiver<StreamInput>,
        disconnect: Arc<RequestInputShared>,
    ) -> Self {
        disconnect.bind_input(rx);
        Self {
            shard: Arc::downgrade(shard),
            kind: HttpReceiveKind::Stream(ReceiveDriver::new(HttpReceiveState { disconnect })),
        }
    }
}

#[cfg(test)]
mod tests;

#[pymethods]
impl PyHttpReceive {
    /// Consume an entire buffered http.request without constructing an ASGI
    /// event. None leaves the normal receive stream untouched.
    #[pyo3(signature = (max_bytes, /))]
    fn _take_buffered<'py>(
        &self,
        py: Python<'py>,
        max_bytes: usize,
    ) -> Option<Bound<'py, PyBytes>> {
        let HttpReceiveKind::Buffered(input) = &self.kind else {
            return None;
        };
        let body = input.take(max_bytes)?;
        Some(PyBytes::new(py, &body))
    }

    fn __call__<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        let body = match &self.kind {
            HttpReceiveKind::Buffered(input) => match input.take(usize::MAX) {
                Some(body) => body,
                None => return disconnect_when_finished(py, &self.shard, &input.finished),
            },
            HttpReceiveKind::Stream(driver) => return driver.receive(py, &self.shard),
        };
        let event = HttpInboundEvent::Request {
            body,
            more_body: false,
            credit: None,
        };
        ready_awaitable(py, build_http_inbound_event(py, event)?)
    }
}

#[pyclass(frozen, immutable_type, name = "_HttpSend", freelist = 64)]
pub(crate) struct PyHttpSend {
    shard: WeakShard,
    ready_none: Py<super::ReadyNone>,
    state: HttpSendState,
}

impl PyHttpSend {
    pub(crate) fn new(py: Python<'_>, shard: &Shard, state: HttpSendState) -> Self {
        Self {
            shard: Arc::downgrade(shard),
            ready_none: shard.ready_none().clone_ref(py),
            state,
        }
    }

    // Report a late send as OSError even when its arguments were malformed.
    // Only the error path needs an extra lock to check the phase.
    fn check_send<T>(&self, parsed: Result<T, H2CornError>) -> PyResult<T> {
        if self.shard.strong_count() == 0 {
            return Err(into_pyerr(AsgiError::SendAfterClose));
        }
        parsed.map_err(|err| {
            if self.state.is_closed() {
                into_pyerr(AsgiError::SendAfterClose)
            } else {
                into_pyerr(err)
            }
        })
    }
}

#[pymethods]
impl PyHttpSend {
    /// Send the final HTTP response, optionally after early hints.
    #[pyo3(signature = (status, headers, body, /))]
    fn _complete<'py>(
        &self,
        py: Python<'py>,
        status: &Bound<'py, PyAny>,
        headers: &Bound<'py, PyAny>,
        body: &Bound<'py, PyAny>,
    ) -> PyResult<Bound<'py, PyAny>> {
        let response = self.check_send(super::parse_complete_response(status, headers, body))?;
        match self.state.try_push_complete(response) {
            CompleteSendOutcome::Sent => Ok(self.ready_none.bind(py).clone().into_any()),
            CompleteSendOutcome::Backpressured(response) => {
                let shard = self
                    .shard
                    .upgrade()
                    .ok_or_else(|| into_pyerr(AsgiError::SendAfterClose))?;
                super::await_send_outcome(py, shard, response.send())
            },
            CompleteSendOutcome::Rejected(reason) => Err(reason.into()),
        }
    }

    fn __call__<'py>(
        &self,
        py: Python<'py>,
        message: &Bound<'py, PyDict>,
    ) -> PyResult<Bound<'py, PyAny>> {
        let mut event = self.check_send(parse_http_outbound_event(message))?;
        let completion = match &mut event {
            HttpOutboundEvent::PathSend { written, .. } => Some(written),
            #[cfg(unix)]
            HttpOutboundEvent::ZeroCopySend { written, len, .. } if *len > PATHSEND_PRELOAD_MAX => {
                Some(written)
            },
            _ => None,
        };
        if let Some(slot) = completion {
            let shard = self
                .shard
                .upgrade()
                .ok_or_else(|| into_pyerr(AsgiError::SendAfterClose))?;
            let (tx, rx) = oneshot::channel();
            *slot = Some(tx);
            let pending = match self.state.push_or_forward(event) {
                HttpSendDisposition::Buffered | HttpSendDisposition::Sent => None,
                HttpSendDisposition::Backpressured(waiter) => Some(waiter),
                HttpSendDisposition::Closed => return Err(into_pyerr(AsgiError::SendAfterClose)),
            };
            return super::await_send_result(py, shard, async move {
                if let Some(waiter) = pending
                    && !waiter.send().await
                {
                    return false;
                }
                rx.await.is_ok()
            });
        }
        match self.state.push_or_forward(event) {
            HttpSendDisposition::Buffered | HttpSendDisposition::Sent => {
                Ok(self.ready_none.bind(py).clone().into_any())
            },
            HttpSendDisposition::Backpressured(waiter) => {
                let shard = self
                    .shard
                    .upgrade()
                    .ok_or_else(|| into_pyerr(AsgiError::SendAfterClose))?;
                super::await_send_result(py, shard, waiter.send())
            },
            HttpSendDisposition::Closed => Err(into_pyerr(AsgiError::SendAfterClose)),
        }
    }
}

/// A `receive()` made after the request body is exhausted.
///
/// ASGI sends `http.disconnect` after the final ASGI send or when the
/// client goes away — never merely because the body ran out. Answering at body
/// EOF told an application watching for a departed peer that it had one.
fn disconnect_when_finished<'py>(
    py: Python<'py>,
    shard: &WeakShard,
    finished: &HttpSendState,
) -> PyResult<Bound<'py, PyAny>> {
    let Some(shard) = shard.upgrade() else {
        return ready_disconnect(py);
    };
    let (fut, waiter_fut) = new_waiter_future(py, &shard)?;
    let Some(registration) = finished.register_finish_waiter(DisconnectWaiter::Future {
        shard: Arc::downgrade(&shard),
        fut: waiter_fut,
    }) else {
        // A shard may still have owners after its pump has detached. Once
        // the exchange is finished no pump turn is needed or guaranteed.
        return ready_disconnect(py);
    };
    fut.get().set_finished_registration(registration);
    Ok(fut.into_bound(py).into_any())
}

/// Every buffered receive for one request belongs to the same loop. Only
/// pending post-EOF receives need a registration, never a bodyless GET itself.
pub(crate) enum DisconnectWaiter {
    Future {
        shard: WeakShard,
        fut: Py<PyWeakrefReference>,
    },
    #[cfg(test)]
    Flag(Arc<std::sync::atomic::AtomicBool>),
}

#[derive(Default)]
pub(crate) struct DisconnectWaiters {
    slots: std::collections::BTreeMap<usize, DisconnectWaiter>,
    next: usize,
    notify: Option<Shard>,
}

impl DisconnectWaiters {
    pub(crate) fn insert(&mut self, waiter: DisconnectWaiter) -> usize {
        loop {
            let slot = self.next;
            self.next = slot.wrapping_add(1);
            if let std::collections::btree_map::Entry::Vacant(entry) = self.slots.entry(slot) {
                entry.insert(waiter);
                return slot;
            }
        }
    }

    pub(crate) fn remove(&mut self, slot: usize) -> Option<DisconnectWaiter> {
        self.slots.remove(&slot)
    }

    /// Order disconnect ahead of task cancellation while the send lock still
    /// excludes driver teardown. Never ring the Windows doorbell or drop a
    /// Python reference here, including when the loop has already gone away.
    pub(crate) fn enqueue(&mut self) {
        #[cfg(test)]
        for waiter in self.slots.values() {
            if let DisconnectWaiter::Flag(flag) = waiter {
                flag.store(true, Ordering::SeqCst);
            }
        }
        let Some((_, DisconnectWaiter::Future { shard, .. })) = self.slots.first_key_value() else {
            return;
        };
        let Some(shard) = shard.upgrade() else { return };
        shard.enqueue_resolutions(std::mem::take(&mut self.slots).into_values().map(|waiter| {
            let fut = match waiter {
                DisconnectWaiter::Future { fut, .. } => fut,
                #[cfg(test)]
                DisconnectWaiter::Flag(_) => {
                    unreachable!("test waiters do not share live requests")
                },
            };
            PumpEvent::Resolve {
                fut,
                payload: disconnect_payload(),
            }
        }));
        self.notify = Some(shard);
    }

    pub(crate) fn notify(&self) {
        if let Some(shard) = &self.notify {
            shard.notify_pump();
        }
    }
}
