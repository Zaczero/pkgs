use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, OnceLock};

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
    input: HttpReceiveInput,
    disconnect: Arc<RequestInputShared>,
}

#[derive(Debug)]
enum HttpReceiveInput {
    Open,
    Disconnected,
}

#[derive(Debug, Default)]
struct HttpInputQueue {
    receiver: Option<mpsc::Receiver<StreamInput>>,
    pending: Option<StreamInput>,
    waker: Option<std::task::Waker>,
}

#[derive(Debug, Default)]
pub(crate) struct RequestInputShared {
    input: Mutex<HttpInputQueue>,
    retired: AtomicBool,
    app_started: OnceLock<()>,
    started: AtomicU64,
    queued: AtomicU64,
    notify: Notify,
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
        if !self.retired.load(Ordering::Acquire) {
            input.receiver = Some(receiver);
        }
    }

    pub(crate) fn retire(&self) {
        self.retired.store(true, Ordering::Release);
        let mut input = self.input.lock();
        let receiver = input.receiver.take();
        let pending = input.pending.take();
        let waker = input.waker.take();
        drop(input);
        drop(pending);
        drop(receiver);
        if let Some(waker) = waker {
            waker.wake();
        }
    }

    fn is_retired(&self) -> bool {
        self.retired.load(Ordering::Acquire)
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

    pub(crate) fn pending_resolution(self: &Arc<Self>) -> Option<PendingHttpDisconnect> {
        let started = self.started.load(Ordering::Acquire);
        (self.queued.load(Ordering::Acquire) < started).then(|| PendingHttpDisconnect {
            signal: Arc::clone(self),
            generation: started,
        })
    }

    pub(super) fn begin_wait(self: &Arc<Self>) -> HttpReceiveWaitGuard {
        let previous = self
            .started
            .try_update(Ordering::AcqRel, Ordering::Acquire, |started| {
                started.checked_add(1)
            })
            .expect("HTTP receive generation space exhausted");
        let ticket = previous
            .checked_add(1)
            .expect("receive generation update admitted its successor");
        HttpReceiveWaitGuard {
            signal: Arc::clone(self),
            ticket,
        }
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

/// Single-owner proof that a receive resolution was pending when input
/// ownership closed. It cannot be mixed with another request's signal or
/// reused after cancellation has been ordered.
pub(crate) struct PendingHttpDisconnect {
    signal: Arc<RequestInputShared>,
    generation: u64,
}

impl PendingHttpDisconnect {
    pub(crate) async fn wait(self) {
        loop {
            let notified = self.signal.notify.notified();
            if self.signal.queued.load(Ordering::Acquire) >= self.generation {
                return;
            }
            notified.await;
        }
    }
}

pub(super) struct HttpReceiveWaitGuard {
    signal: Arc<RequestInputShared>,
    ticket: u64,
}

impl Drop for HttpReceiveWaitGuard {
    fn drop(&mut self) {
        self.signal.queued.fetch_max(self.ticket, Ordering::Release);
        // `notify_one` retains a permit if the owner observes the generation
        // before its Notified future is first polled. `notify_waiters` would
        // lose that narrow check-to-poll race.
        self.signal.notify.notify_one();
    }
}

enum HttpReceiveKind {
    /// The body is known up front, so there is no channel to await. `finished`
    /// carries the request's terminal signal instead, so a second `receive()`
    /// waits for the response to complete or the peer to leave — the same
    /// thing the streaming kind learns from its channel closing.
    NoBody {
        delivered: AtomicBool,
        finished: HttpSendState,
    },
    Single {
        body: Mutex<Option<Bytes>>,
        finished: HttpSendState,
    },
    Stream(ReceiveDriver<HttpReceiveState>),
}

impl HttpReceiveState {
    fn coalesce_data_locked(
        queue: &mut HttpInputQueue,
        first_body: Bytes,
        mut total_credit: Option<crate::runtime::H2InputCredit>,
    ) -> HttpInboundEvent {
        let mut total_bytes = first_body.len();
        if total_bytes >= HTTP_RECEIVE_COALESCE_MAX_BYTES {
            return HttpInboundEvent::Request {
                body: first_body,
                more_body: true,
                credit: total_credit,
            };
        }
        let mut first_body = Some(first_body);
        let mut bodies = Vec::new();
        while total_bytes < HTTP_RECEIVE_COALESCE_MAX_BYTES {
            let Some(receiver) = queue.receiver.as_mut() else {
                break;
            };
            match receiver.try_recv() {
                Ok(StreamInput::Data { body, credit }) => {
                    let Some(combined) = total_bytes.checked_add(body.len()) else {
                        queue.pending = Some(StreamInput::Data { body, credit });
                        break;
                    };
                    if combined > HTTP_RECEIVE_COALESCE_MAX_BYTES {
                        queue.pending = Some(StreamInput::Data { body, credit });
                        break;
                    }
                    if let Some(first) = first_body.take() {
                        bodies.push(first);
                    }
                    total_bytes = combined;
                    bodies.push(body);
                    merge_h2_input_credit(&mut total_credit, credit);
                },
                Ok(other) => {
                    queue.pending = Some(other);
                    break;
                },
                Err(TryRecvError::Empty | TryRecvError::Disconnected) => break,
            }
        }
        if bodies.is_empty() {
            HttpInboundEvent::Request {
                body: first_body.expect("single chunk remains when nothing coalesced"),
                more_body: true,
                credit: total_credit,
            }
        } else {
            HttpInboundEvent::RequestBatch {
                bodies,
                body_bytes: total_bytes,
                credit: total_credit,
            }
        }
    }

    fn map_input(&mut self, input: Option<StreamInput>) -> HttpInboundEvent {
        match input {
            Some(StreamInput::Data { body, credit }) => HttpInboundEvent::Request {
                body,
                more_body: true,
                credit,
            },
            Some(StreamInput::BufferedData { body, credit }) => HttpInboundEvent::Request {
                body: body.freeze(),
                more_body: true,
                credit,
            },
            Some(StreamInput::DataBatch {
                bodies,
                body_bytes,
                credit,
            }) => HttpInboundEvent::RequestBatch {
                bodies,
                body_bytes,
                credit,
            },
            Some(StreamInput::EndStream) => HttpInboundEvent::Request {
                body: Bytes::new(),
                more_body: false,
                credit: None,
            },
            Some(StreamInput::Reset(_)) | None => {
                // Dropping the receiver here releases queued body owners and
                // their HTTP/2 credits immediately. A separate boolean left
                // an unreachable "disconnected but still retaining input"
                // state until the Python receive object itself was dropped.
                self.input = HttpReceiveInput::Disconnected;
                self.disconnect.retire();
                HttpInboundEvent::HttpDisconnect
            },
        }
    }
}

impl Drop for HttpReceiveState {
    fn drop(&mut self) {
        self.disconnect.retire();
    }
}

impl EventSource for HttpReceiveState {
    type Event = HttpInboundEvent;

    fn try_pull(&mut self) -> Option<Self::Event> {
        let input = match &mut self.input {
            HttpReceiveInput::Disconnected => return Some(HttpInboundEvent::HttpDisconnect),
            HttpReceiveInput::Open => {
                let mut queue = self.disconnect.input.lock();
                let first = if let Some(pending) = queue.pending.take() {
                    Some(pending)
                } else {
                    match queue.receiver.as_mut().map(mpsc::Receiver::try_recv) {
                        Some(Ok(input)) => Some(input),
                        Some(Err(TryRecvError::Empty)) => return None,
                        None | Some(Err(TryRecvError::Disconnected)) => None,
                    }
                };
                if let Some(StreamInput::Data { body, credit }) = first {
                    return Some(Self::coalesce_data_locked(&mut queue, body, credit));
                }
                first
            },
        };
        Some(self.map_input(input))
    }

    async fn pull(&mut self) -> Self::Event {
        let input = match &mut self.input {
            HttpReceiveInput::Disconnected => return HttpInboundEvent::HttpDisconnect,
            HttpReceiveInput::Open => {
                std::future::poll_fn(|cx| {
                    let mut input = self.disconnect.input.lock();
                    if let Some(pending) = input.pending.take() {
                        return std::task::Poll::Ready(Some(pending));
                    }
                    let Some(receiver) = &mut input.receiver else {
                        return std::task::Poll::Ready(None);
                    };
                    let result = receiver.poll_recv(cx);
                    if result.is_pending() {
                        input.waker = Some(cx.waker().clone());
                    }
                    result
                })
                .await
            },
        };
        if let Some(StreamInput::Data { body, credit }) = input {
            let mut queue = self.disconnect.input.lock();
            return Self::coalesce_data_locked(&mut queue, body, credit);
        }
        self.map_input(input)
    }

    fn wait_signal(&self) -> Option<Arc<RequestInputShared>> {
        Some(Arc::clone(&self.disconnect))
    }

    fn is_retired(&self) -> bool {
        self.disconnect.is_retired()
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
            kind: HttpReceiveKind::NoBody {
                delivered: AtomicBool::new(false),
                finished,
            },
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
            kind: HttpReceiveKind::Stream(ReceiveDriver::new(HttpReceiveState {
                input: HttpReceiveInput::Open,
                disconnect,
            })),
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
    use std::sync::atomic::Ordering;

    use bytes::{Bytes, BytesMut};
    use tokio::sync::mpsc;

    use super::{
        EventSource as _, HttpInboundEvent, HttpReceiveInput, HttpReceiveState, RequestInputShared,
    };
    use crate::h2::frame::{ErrorCode, StreamId};
    use crate::runtime::{H2InputCreditQueue, StreamInput};

    fn receive_state(rx: mpsc::Receiver<StreamInput>) -> HttpReceiveState {
        let disconnect = Arc::new(RequestInputShared::default());
        disconnect.bind_input(rx);
        HttpReceiveState {
            input: HttpReceiveInput::Open,
            disconnect,
        }
    }

    #[test]
    fn receive_generation_exhaustion_does_not_wrap_ordering() {
        let signal = Arc::new(RequestInputShared::default());
        signal.started.store(u64::MAX, Ordering::Relaxed);
        signal.queued.store(u64::MAX, Ordering::Relaxed);

        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| signal.begin_wait()));

        assert!(result.is_err());
        assert_eq!(signal.started.load(Ordering::Relaxed), u64::MAX);
        assert_eq!(signal.queued.load(Ordering::Relaxed), u64::MAX);
        assert!(signal.pending_resolution().is_none());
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

        let mut released = Vec::new();
        flow.drain_into(&mut released);
        assert_eq!(released.len(), 1);
        assert_eq!(released[0].stream_id, stream_id);
        assert_eq!(released[0].bytes.get(), 14);
    }

    #[test]
    fn batched_h2_input_preserves_body_length_and_credit() {
        let flow = Arc::new(H2InputCreditQueue::default());
        let stream_id = StreamId::new(1).expect("non-zero stream id");
        let (tx, rx) = mpsc::channel(1);
        tx.try_send(StreamInput::DataBatch {
            bodies: vec![
                Bytes::from_static(b"segmented-"),
                Bytes::from_static(b"body"),
            ],
            body_bytes: b"segmented-body".len(),
            credit: Some(flow.credit(stream_id, NonZeroU32::new(14).unwrap())),
        })
        .unwrap();
        let mut state = receive_state(rx);

        let Some(HttpInboundEvent::RequestBatch {
            bodies,
            body_bytes,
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

        let mut released = Vec::new();
        flow.drain_into(&mut released);
        assert_eq!(released.len(), 1);
        assert_eq!(released[0].stream_id, stream_id);
        assert_eq!(released[0].bytes.get(), 14);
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
        assert!(matches!(state.input, HttpReceiveInput::Disconnected));
    }

    #[test]
    fn input_retirement_releases_queued_and_compensated_credit_once() {
        let flow = Arc::new(H2InputCreditQueue::default());
        let id = StreamId::new(1).unwrap();
        let (tx, rx) = mpsc::channel(2);
        for body in [b"first".as_slice(), b"second".as_slice()] {
            tx.try_send(StreamInput::h2_data(
                Bytes::copy_from_slice(body),
                flow.credit(id, NonZeroU32::new(body.len() as u32).unwrap()),
            ))
            .unwrap();
        }
        let state = receive_state(rx);
        let signal = Arc::clone(&state.disconnect);
        let mut source = crate::bridge::Requeueable::new(state);
        let raw = source.try_next().unwrap();
        assert!(!flow.has_pending());
        signal.retire();
        assert!(tx.is_closed());
        source.requeue(raw);
        signal.retire();
        assert!(matches!(
            source.try_next(),
            Some(HttpInboundEvent::HttpDisconnect)
        ));
        let mut released = Vec::new();
        flow.drain_into(&mut released);
        assert_eq!(
            released
                .iter()
                .map(|credit| credit.bytes.get())
                .sum::<u32>(),
            11
        );
        released.clear();
        flow.drain_into(&mut released);
        assert!(released.is_empty());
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

        let Some(HttpInboundEvent::Request {
            body,
            more_body: false,
            credit: None,
        }) = state.try_pull()
        else {
            panic!("EndStream saved in pending must arrive on next try_pull");
        };
        assert!(body.is_empty());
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
        let event = match &self.kind {
            HttpReceiveKind::NoBody {
                delivered,
                finished,
            } => {
                if delivered.swap(true, Ordering::Relaxed) {
                    return disconnect_when_finished(py, &self.shard, finished);
                }
                HttpInboundEvent::Request {
                    body: Bytes::new(),
                    more_body: false,
                    credit: None,
                }
            },
            HttpReceiveKind::Single { body, finished } => {
                let Some(body) = body.lock().take() else {
                    return disconnect_when_finished(py, &self.shard, finished);
                };
                HttpInboundEvent::Request {
                    body,
                    more_body: false,
                    credit: None,
                }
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
/// ASGI sends `http.disconnect` when the response has been fully sent or the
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
    let waiter_shard = Arc::downgrade(&shard);
    let Some(registration) = finished.register_finish_waiter(move || {
        if let Some(shard) = waiter_shard.upgrade() {
            shard.push(PumpEvent::Resolve {
                fut: waiter_fut,
                payload: ResolvePayload::Simple(Box::new(|py| {
                    build_http_inbound_event(py, HttpInboundEvent::HttpDisconnect)
                })),
            });
        }
    }) else {
        // A shard may still have owners after its pump has detached. Once
        // the exchange is finished no pump turn is needed or guaranteed.
        return ready_disconnect();
    };
    fut.get().set_finished_registration(registration);
    Ok(fut.into_bound(py).into_any())
}
