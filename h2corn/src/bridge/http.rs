use std::sync::atomic::{AtomicU8, AtomicU64, Ordering};
use std::sync::{Arc, OnceLock};
use std::task::{Context, Poll, Waker};

use bytes::Bytes;
use parking_lot::Mutex;
use pyo3::prelude::*;
use pyo3::types::{PyDict, PyWeakrefReference};
use tokio::sync::mpsc::error::TryRecvError;
use tokio::sync::{Notify, mpsc};

use crate::bridge::{
    EventSource, HttpInboundEvent, ReceiveDriver, build_http_inbound_event,
    build_http_inbound_event_ref, parse_http_outbound_event, ready_awaitable, receive_or_await,
};
use crate::error::AsgiError;
use crate::http::app::{HttpSendDisposition, HttpSendState};
use crate::pyapi::errors::into_pyerr;
use crate::pyloop::{PumpEvent, ResolvePayload, Shard, WeakShard, new_rust_future};
use crate::runtime::{StreamInput, merge_h2_input_credit};

/// Maximum total bytes coalesced across consecutive immediately-available
/// `StreamInput::Data` chunks into a single `HttpInboundEvent::RequestBatch`.
const HTTP_RECEIVE_COALESCE_MAX_BYTES: usize = 64 * 1024;

#[derive(Debug)]
struct HttpReceiveState {
    disconnect: Arc<RequestInputShared>,
}

#[derive(Debug, Default)]
struct HttpInputQueue {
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
        self.notify.notify_one();
    }

    pub(crate) async fn wait_app_started(&self) {
        loop {
            let notified = self.notify.notified();
            if self.app_started.get().is_some() {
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
        loop {
            // Register before the check: the final guard wakes *both* owners.
            let mut notified = std::pin::pin!(self.0.notify.notified());
            notified.as_mut().enable();
            if self.0.waits.lock().pending == 0 {
                return;
            }
            notified.await;
        }
    }
}

pub(super) struct ReceiveWaitGuard(Arc<RequestInputShared>);

impl Drop for ReceiveWaitGuard {
    fn drop(&mut self) {
        let mut waits = self.0.waits.lock();
        waits.pending = waits.pending.checked_sub(1).expect("registered receive");
        if waits.sealed && waits.pending == 0 {
            drop(waits);
            self.0.notify.notify_waiters();
        }
    }
}

enum HttpReceiveKind {
    /// There is no channel for a known body. The send owner instead retires
    /// its one request event and wakes any receivers waiting beyond EOF.
    NoBody(HttpSendState),
    Single {
        body: Mutex<Option<Bytes>>,
        finished: HttpSendState,
    },
    Stream(ReceiveDriver<HttpReceiveState>),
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
        mut total_credit: Option<crate::runtime::H2InputCredit>,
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

impl HttpReceiveState {
    // The synchronous path never registers a waiter. A worker poll holds the
    // same lock through registration or coalescing, but not through retire().
    fn next_event(&self, cx: Option<&mut Context<'_>>) -> Option<HttpInboundEvent> {
        if let Some(terminal) = self.retired_event() {
            return Some(terminal);
        }
        let mut queue = self.disconnect.input.lock();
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
}

impl Drop for HttpReceiveState {
    fn drop(&mut self) {
        self.disconnect.retire();
    }
}

impl EventSource for HttpReceiveState {
    type Event = HttpInboundEvent;

    fn requeue(&mut self, event: Self::Event) {
        // Retirement either takes this event with the receiver or has
        // already won. Never install a credit after the queue is drained.
        let mut queue = self.disconnect.input.lock();
        if !self.disconnect.is_retired() {
            debug_assert!(queue.requeued.is_none(), "at most one receive in flight");
            queue.requeued = Some(Box::new(event));
        }
    }

    fn try_pull(&mut self) -> Option<Self::Event> {
        self.next_event(None)
    }

    async fn pull(&mut self) -> Self::Event {
        std::future::poll_fn(|cx| self.next_event(Some(cx)).map_or(Poll::Pending, Poll::Ready))
            .await
    }

    fn wait_signal(&self) -> Option<Arc<RequestInputShared>> {
        Some(Arc::clone(&self.disconnect))
    }

    fn retired_event(&self) -> Option<Self::Event> {
        self.disconnect
            .is_retired()
            .then_some(HttpInboundEvent::HttpDisconnect)
    }
}

#[pyclass(frozen, immutable_type, name = "_HttpReceive", freelist = 64)]
pub(crate) struct PyHttpReceive {
    shard: WeakShard,
    kind: HttpReceiveKind,
}

impl PyHttpReceive {
    pub(crate) fn new_no_body(shard: &Shard, finished: HttpSendState) -> Self {
        Self {
            shard: Arc::downgrade(shard),
            kind: HttpReceiveKind::NoBody(finished),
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

    pub(crate) fn new_single(shard: &Shard, body: Bytes, finished: HttpSendState) -> Self {
        Self {
            shard: Arc::downgrade(shard),
            kind: HttpReceiveKind::Single {
                body: Mutex::new(Some(body)),
                finished,
            },
        }
    }
}

#[cfg(test)]
mod tests {
    use std::num::NonZeroU32;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::task::{Context, Poll, Wake, Waker};

    use bytes::{Bytes, BytesMut};
    use pyo3::prelude::*;
    use tokio::sync::{Mutex, mpsc};

    use super::{EventSource as _, HttpInboundEvent, HttpReceiveState, RequestInputShared};
    use crate::bridge::{
        ReceiveResolve, ResolveOp as _, build_http_inbound_event, build_http_inbound_event_ref,
    };
    use crate::h2::frame::{ErrorCode, StreamId};
    use crate::runtime::{H2InputCreditQueue, StreamInput};

    fn receive_state(rx: mpsc::Receiver<StreamInput>) -> HttpReceiveState {
        let disconnect = Arc::new(RequestInputShared::default());
        disconnect.bind_input(rx);
        HttpReceiveState { disconnect }
    }

    fn assert_released(flow: &H2InputCreditQueue, stream_id: StreamId, bytes: u32) {
        assert!(flow.has_pending(), "release must notify the connection");
        let mut released = Vec::new();
        flow.drain_into(&mut released);
        assert_eq!(released.len(), 1);
        assert_eq!(released[0].stream_id, stream_id);
        assert_eq!(released[0].bytes.get(), bytes);
    }

    #[derive(Default)]
    struct Observer(AtomicBool);
    impl Wake for Observer {
        fn wake(self: Arc<Self>) {
            self.0.store(true, Ordering::Relaxed);
        }
    }

    #[rstest::rstest]
    #[case::still_waiting(false)]
    #[case::data_received(true)]
    fn response_finish_wakes_only_a_pending_receive(#[case] data_received: bool) {
        let (tx, rx) = mpsc::channel(1);
        let mut state = receive_state(rx);
        let signal = Arc::clone(&state.disconnect);
        let observer = Arc::new(Observer::default());
        let waker = Waker::from(Arc::clone(&observer));
        let mut cx = Context::from_waker(&waker);
        let mut pull = std::pin::pin!(state.pull());
        assert!(
            pull.as_mut()
                .poll(&mut Context::from_waker(Waker::noop()))
                .is_pending()
        );
        assert!(pull.as_mut().poll(&mut cx).is_pending());
        if data_received {
            tx.try_send(StreamInput::data(Bytes::from_static(b"x")))
                .unwrap();
            assert!(observer.0.swap(false, Ordering::Relaxed));
            assert!(matches!(
                pull.as_mut().poll(&mut cx),
                Poll::Ready(HttpInboundEvent::Request { .. })
            ));
        }
        signal.finish_response();
        assert_eq!(observer.0.load(Ordering::Relaxed), !data_received);
        if !data_received {
            assert!(matches!(
                pull.as_mut().poll(&mut cx),
                Poll::Ready(HttpInboundEvent::HttpDisconnect)
            ));
        }
    }

    #[test]
    fn response_wait_survives_receive_drop_and_releases_the_observer() {
        let input = RequestInputShared::default();
        let observer = Arc::new(Observer::default());
        let waker = Waker::from(Arc::clone(&observer));
        let cx = Context::from_waker(&waker);
        assert!(input.poll_response_finished(&cx).is_pending());
        input.retire();
        assert!(!observer.0.load(Ordering::Relaxed));
        assert!(!input.response_finished());
        input.finish_response();
        input.retire();
        assert!(observer.0.load(Ordering::Relaxed));
        assert!(input.poll_response_finished(&cx).is_ready());
        drop(waker);
        assert_eq!(Arc::strong_count(&observer), 1);
    }

    #[tokio::test]
    async fn cancellation_of_a_later_receive_does_not_retire_the_first() {
        let signal = Arc::new(RequestInputShared::default());
        let first = signal.begin_wait().unwrap();
        let later = signal.begin_wait().unwrap();
        drop(later);
        let pending = signal.seal_receives().expect("first is still waiting");
        assert!(signal.begin_wait().is_none());
        drop(first);
        pending.wait().await;
        assert!(signal.seal_receives().is_none());
    }

    #[test]
    fn buffered_h2_input_maps_without_releasing_credit_early() {
        let flow = Arc::new(H2InputCreditQueue::default());
        let stream_id = StreamId::new(1).expect("non-zero stream id");
        let (tx, rx) = mpsc::channel(1);
        tx.try_send(StreamInput::BufferedData {
            body: BytesMut::from(&b"coalesced-body"[..]),
            credit: Some(flow.credit(stream_id, NonZeroU32::new(14).unwrap())),
        })
        .unwrap();
        let mut state = receive_state(rx);

        let Some(HttpInboundEvent::Request {
            body,
            more_body: true,
            credit,
        }) = state.try_pull()
        else {
            panic!("buffered data must map to one ordinary request event");
        };
        assert_eq!(body.as_ref(), b"coalesced-body");
        assert!(!flow.has_pending(), "mapping retains the receive credit");
        drop(credit);
        assert_released(&flow, stream_id, 14);
    }

    #[test]
    fn batched_h2_input_preserves_body_length_and_credit() {
        let flow = Arc::new(H2InputCreditQueue::default());
        let stream_id = StreamId::new(1).expect("non-zero stream id");
        let (tx, rx) = mpsc::channel(2);
        tx.try_send(StreamInput::DataBatch {
            bodies: vec![
                Bytes::from_static(b"segmented-"),
                Bytes::from_static(b"body"),
            ],
            body_bytes: b"segmented-body".len(),
            credit: Some(flow.credit(stream_id, NonZeroU32::new(14).unwrap())),
        })
        .unwrap();
        tx.try_send(StreamInput::EndStream).unwrap();
        let mut state = receive_state(rx);

        let Some(HttpInboundEvent::RequestBatch {
            bodies,
            body_bytes,
            more_body: false,
            credit,
        }) = state.try_pull()
        else {
            panic!("batched data must remain one batched request event");
        };
        assert_eq!(body_bytes, b"segmented-body".len());
        assert_eq!(bodies.len(), 2);
        assert_eq!(bodies[0].as_ref(), b"segmented-");
        assert_eq!(bodies[1].as_ref(), b"body");
        assert!(!flow.has_pending(), "mapping retains the receive credit");
        drop(credit);
        assert_released(&flow, stream_id, 14);
    }

    #[test]
    fn terminal_input_drops_the_receiver_and_queued_owners_immediately() {
        let (tx, rx) = mpsc::channel(2);
        tx.try_send(StreamInput::Reset(ErrorCode::CANCEL)).unwrap();
        tx.try_send(StreamInput::data(bytes::Bytes::from_static(b"queued")))
            .unwrap();
        let mut state = receive_state(rx);

        assert!(matches!(
            state.try_pull(),
            Some(HttpInboundEvent::HttpDisconnect)
        ));
        assert!(
            tx.is_closed(),
            "terminal input must drop the receiver immediately"
        );
        assert!(state.disconnect.is_retired());
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute CPython FFI")]
    fn cancelled_receive_requeue_retains_h2_credit_until_conversion() {
        let flow = Arc::new(H2InputCreditQueue::default());
        let stream_id = StreamId::new(1).unwrap();
        let (tx, rx) = mpsc::channel(2);
        tx.try_send(StreamInput::h2_data(
            Bytes::from_static(b"body"),
            flow.credit(stream_id, NonZeroU32::new(4).unwrap()),
        ))
        .unwrap();
        tx.try_send(StreamInput::EndStream).unwrap();
        let mut state = receive_state(rx);
        let event = state.try_pull().unwrap();
        state.requeue(event);
        assert!(!flow.has_pending(), "requeue must retain receive credit");

        let event = state
            .try_pull()
            .expect("final request replays with its EOF");
        assert!(matches!(event, HttpInboundEvent::Request {
            more_body: false,
            ..
        }));
        assert!(
            !flow.has_pending(),
            "pulling alone must retain receive credit"
        );
        Python::initialize();
        Python::attach(|py| build_http_inbound_event(py, event)).expect("event converts");
        assert_released(&flow, stream_id, 4);
        assert!(state.try_pull().is_none());
    }

    #[tokio::test]
    #[cfg_attr(miri, ignore = "Miri cannot execute CPython FFI")]
    #[expect(
        clippy::significant_drop_tightening,
        reason = "the guard must span conversion and a competing receive until requeue consumes it"
    )]
    async fn cancelled_in_flight_receive_requeues_before_a_concurrent_waiter() {
        let flow = Arc::new(H2InputCreditQueue::default());
        let stream_id = StreamId::new(1).unwrap();
        let (tx, rx) = mpsc::channel(1);
        tx.try_send(StreamInput::h2_data(
            Bytes::from_static(b"first"),
            flow.credit(stream_id, NonZeroU32::new(5).unwrap()),
        ))
        .unwrap();
        let state = Arc::new(Mutex::new(receive_state(rx)));
        let mut guard = Arc::clone(&state).lock_owned().await;
        let resolution = Box::new(ReceiveResolve {
            event: guard.pull().await,
            guard,
            build_event: build_http_inbound_event_ref,
        });
        assert!(!flow.has_pending(), "consumption alone retains H2 credit");
        Python::initialize();
        Python::attach(|py| resolution.convert(py)).expect("event converts before publication");
        assert!(
            !flow.has_pending(),
            "unpublished conversion retains H2 credit"
        );

        tx.try_send(StreamInput::data(Bytes::from_static(b"second")))
            .unwrap();
        let mut waiter = std::pin::pin!(async { state.lock().await.pull().await });
        assert!(
            waiter
                .as_mut()
                .poll(&mut Context::from_waker(Waker::noop()))
                .is_pending()
        );
        assert_eq!(tx.capacity(), 0, "the next event remains queued");

        // Cancellation wins after conversion but before the loop publishes it.
        resolution.requeue();
        let first = waiter.await;
        assert_eq!(tx.capacity(), 0, "replay did not consume the next event");
        let HttpInboundEvent::Request { body, .. } = &first else {
            panic!("the first request event is preserved")
        };
        assert_eq!(body.as_ref(), b"first");
        assert!(!flow.has_pending(), "requeue still retains H2 credit");
        Python::attach(|py| build_http_inbound_event(py, first))
            .expect("the requeued event converts");
        assert_released(&flow, stream_id, 5);
        assert!(matches!(
            state.lock().await.try_pull(),
            Some(HttpInboundEvent::Request { body, .. }) if body.as_ref() == b"second"
        ));
        assert!(!flow.has_pending());
    }

    #[rstest::rstest]
    #[case::cancel_before_retire(true)]
    #[case::cancel_after_retire(false)]
    fn input_retirement_releases_queued_and_compensated_credit_once(#[case] cancel_first: bool) {
        let flow = Arc::new(H2InputCreditQueue::default());
        let id = StreamId::new(1).unwrap();
        let (tx, rx) = mpsc::channel(1);
        let send = |body: &'static [u8]| {
            tx.try_send(StreamInput::h2_data(
                Bytes::from_static(body),
                flow.credit(id, NonZeroU32::new(body.len() as u32).unwrap()),
            ))
            .unwrap();
        };
        let mut source = receive_state(rx);
        let signal = Arc::clone(&source.disconnect);
        send(b"first");
        let raw = source.try_pull().unwrap();
        send(b"second"); // Still queued, not coalesced with the first event.
        if cancel_first {
            source.requeue(raw);
            assert!(!flow.has_pending());
            signal.retire();
        } else {
            signal.retire();
            source.requeue(raw);
        }
        assert!(tx.is_closed());

        // The application can keep receive alive without ever calling it again.
        assert_released(&flow, id, 11);
        signal.retire();
        assert!(matches!(
            source.try_pull(),
            Some(HttpInboundEvent::HttpDisconnect)
        ));
        drop(source);
        assert!(!flow.has_pending());
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute CPython FFI")]
    fn retirement_supersedes_body_awaiting_pump_delivery() {
        let flow = Arc::new(H2InputCreditQueue::default());
        let stream_id = StreamId::new(1).unwrap();
        let (tx, rx) = mpsc::channel(1);
        tx.try_send(StreamInput::h2_data(
            Bytes::from_static(b"x"),
            flow.credit(stream_id, NonZeroU32::MIN),
        ))
        .unwrap();
        let state = receive_state(rx);
        let signal = Arc::clone(&state.disconnect);
        let delivery = {
            let mut guard = Arc::new(Mutex::new(state)).try_lock_owned().unwrap();
            ReceiveResolve {
                event: guard.try_pull().unwrap(),
                guard,
                build_event: build_http_inbound_event_ref,
            }
        };
        signal.retire();
        Python::initialize();
        Python::attach(|py| -> PyResult<()> {
            let event = delivery.convert(py)?;
            assert_eq!(
                event.bind(py).get_item("type")?.extract::<String>()?,
                "http.disconnect"
            );
            Ok(())
        })
        .unwrap();
        assert!(!flow.has_pending());
        drop(delivery);
        assert_released(&flow, stream_id, 1);
    }

    #[test]
    fn try_pull_coalesces_consecutive_data_chunks_until_end_stream() {
        let flow = Arc::new(H2InputCreditQueue::default());
        let id = StreamId::new(1).unwrap();
        let (tx, rx) = mpsc::channel(4);
        for chunk in [b"hello ".as_slice(), b"world".as_slice()] {
            tx.try_send(StreamInput::h2_data(
                Bytes::copy_from_slice(chunk),
                flow.credit(id, NonZeroU32::new(chunk.len() as u32).unwrap()),
            ))
            .unwrap();
        }
        tx.try_send(StreamInput::EndStream).unwrap();
        let mut state = receive_state(rx);

        let Some(HttpInboundEvent::RequestBatch {
            bodies,
            body_bytes,
            more_body: false,
            credit,
        }) = state.try_pull()
        else {
            panic!("consecutive data chunks should coalesce into RequestBatch");
        };
        assert_eq!(body_bytes, 11);
        assert_eq!(bodies.len(), 2);
        assert_eq!(bodies[0].as_ref(), b"hello ");
        assert_eq!(bodies[1].as_ref(), b"world");
        drop(credit);

        let mut released = Vec::new();
        flow.drain_into(&mut released);
        assert_eq!(
            released.iter().map(|c| c.bytes.get()).sum::<u32>(),
            11,
            "merged credit must cover all coalesced chunks"
        );

        assert!(state.try_pull().is_none());
    }

    #[test]
    fn ready_end_stream_finishes_a_full_chunk_without_an_empty_receive() {
        let (tx, rx) = mpsc::channel(2);
        let chunk = Bytes::from(vec![b'a'; 64 * 1024]);
        tx.try_send(StreamInput::data(chunk.clone())).unwrap();
        tx.try_send(StreamInput::EndStream).unwrap();
        let mut state = receive_state(rx);
        assert!(matches!(
            state.try_pull(),
            Some(HttpInboundEvent::Request { body, more_body: false, .. }) if body == chunk
        ));
        assert!(state.try_pull().is_none(), "EOF is not a disconnect");
    }

    #[test]
    fn try_pull_coalescing_caps_at_64kib_and_preserves_overflow() {
        let (tx, rx) = mpsc::channel(4);
        let chunk = Bytes::from(vec![b'a'; 40 * 1024]);
        tx.try_send(StreamInput::data(chunk.clone())).unwrap();
        tx.try_send(StreamInput::data(chunk)).unwrap();
        let mut state = receive_state(rx);

        let Some(HttpInboundEvent::Request {
            body,
            more_body: true,
            ..
        }) = state.try_pull()
        else {
            panic!("overflowing second chunk should leave first chunk single");
        };
        assert_eq!(body.len(), 40 * 1024);

        let Some(HttpInboundEvent::Request {
            body,
            more_body: true,
            ..
        }) = state.try_pull()
        else {
            panic!("overflow chunk stored in pending must be returned next");
        };
        assert_eq!(body.len(), 40 * 1024);
    }
}

#[pymethods]
impl PyHttpReceive {
    fn __call__<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        let (body, finished) = match &self.kind {
            HttpReceiveKind::NoBody(finished) => (Bytes::new(), finished),
            HttpReceiveKind::Single { body, finished } => {
                let Some(body) = body.lock().take() else {
                    return disconnect_when_finished(py, &self.shard, finished);
                };
                (body, finished)
            },
            HttpReceiveKind::Stream(state) => {
                return receive_or_await(
                    py,
                    &self.shard,
                    state,
                    build_http_inbound_event_ref,
                    || HttpInboundEvent::HttpDisconnect,
                );
            },
        };
        if !finished.take_buffered_request() {
            return disconnect_when_finished(py, &self.shard, finished);
        }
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
}

#[pymethods]
impl PyHttpSend {
    fn __call__<'py>(
        &self,
        py: Python<'py>,
        message: &Bound<'py, PyDict>,
    ) -> PyResult<Bound<'py, PyAny>> {
        let event = match parse_http_outbound_event(message) {
            Ok(event) => event,
            // Once the stream is closed nothing could have been delivered, so
            // the shape of the message is moot and `send()` after close is the
            // fact worth reporting -- an application catching `OSError` around a
            // late send should not get a `TypeError` because the message it
            // could not have sent was also malformed. Costs a lock only where
            // parsing already failed.
            Err(err) => {
                return Err(if self.state.is_closed() {
                    into_pyerr(AsgiError::SendAfterClose)
                } else {
                    into_pyerr(err)
                });
            },
        };
        if self.shard.strong_count() == 0 {
            return Err(into_pyerr(AsgiError::SendAfterClose));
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
                super::await_http_send(py, shard, waiter)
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
    let ready_disconnect = || {
        ready_awaitable(
            py,
            build_http_inbound_event(py, HttpInboundEvent::HttpDisconnect)?,
        )
    };
    let Some(shard) = shard.upgrade() else {
        return ready_disconnect();
    };
    let fut = new_rust_future(py, &shard)?;
    let waiter_fut = PyWeakrefReference::new(fut.bind(py).as_any())?.unbind();
    let Some(registration) = finished.register_finish_waiter(DisconnectWaiter::Future {
        shard: Arc::downgrade(&shard),
        fut: waiter_fut,
    }) else {
        // A shard may still have owners after its pump has detached. Once
        // the exchange is finished no pump turn is needed or guaranteed.
        return ready_disconnect();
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
                payload: ResolvePayload::Simple(Box::new(|py| {
                    build_http_inbound_event(py, HttpInboundEvent::HttpDisconnect)
                })),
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
