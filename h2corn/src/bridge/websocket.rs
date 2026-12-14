use std::collections::VecDeque;
use std::sync::{Arc, Weak};

use bytes::Bytes;
use parking_lot::Mutex;
use pyo3::prelude::*;
use pyo3::types::{PyDict, PyWeakrefReference};
use tokio::sync::{OwnedSemaphorePermit, Semaphore, mpsc};

use crate::bridge::{
    ParkedReceive, RequestInputShared, TextFormat, WebSocketInboundEvent, WebSocketOutboundEvent,
    build_websocket_inbound_event_ref, parse_websocket_outbound_event, ready_awaitable,
    try_send_or_await,
};
use crate::buffered_events::BufferedState;
use crate::error::AsgiError;
use crate::http::types::BytesStr;
use crate::pyapi::errors::{IntoPyResult as _, into_pyerr};
use crate::pyloop::{
    CancelTicket, PumpEvent, ResolveOp, ResolvePayload, Shard, WeakShard, new_rust_future,
};
use crate::websocket::{
    RequestedSubprotocols, WebSocketCloseCode, close_code, validate_accepted_subprotocol,
};

/// Ordinary application-visible WebSocket data. Terminal disconnect is a
/// separate plane so a full message queue cannot block peer Close, ping
/// timeout, or transport end.
#[derive(Debug)]
pub(crate) enum WebSocketInboundMessage {
    Bytes(Bytes),
    Text(BytesStr),
}

impl WebSocketInboundMessage {
    pub(crate) fn len(&self) -> usize {
        match self {
            Self::Bytes(bytes) => bytes.len(),
            Self::Text(text) => text.len(),
        }
    }
}

#[derive(Debug)]
struct QueuedWebSocketInboundMessage {
    message: WebSocketInboundMessage,
    // The permit and payload share one owner, so queueing by bytes is exact:
    // removing the message for an ASGI receive releases its reservation.
    _permit: OwnedSemaphorePermit,
}

#[derive(Clone, Debug)]
pub(crate) struct WebSocketDisconnect {
    pub code: WebSocketCloseCode,
    pub reason: BytesStr,
}

/// The session owns the sender. A retained Python receiver or pending
/// receive can outlive it and still observe the implicit disconnect.
pub(crate) struct WebSocketInboundSender {
    receiver: Weak<Inbox>,
    byte_budget: Arc<Semaphore>,
    byte_capacity: u32,
}

pub(crate) struct WebSocketInboundReceiver(Arc<Inbox>);

impl Drop for WebSocketInboundSender {
    fn drop(&mut self) {
        self.disconnect(WebSocketDisconnect {
            code: close_code::NO_STATUS_RECEIVED,
            reason: BytesStr::default(),
        });
    }
}

impl WebSocketInboundSender {
    fn permit_cost(&self, len: usize) -> u32 {
        u32::try_from(len.max(1))
            .unwrap_or(u32::MAX)
            .min(self.byte_capacity)
    }

    /// Return the message only when a live reader needs backpressure. Once
    /// both the callable and any outstanding reads are gone, no application
    /// can consume further data. The session still owns control frames and
    /// outbound replies, even while the coroutine is returning.
    pub(crate) fn try_send(
        &self,
        message: WebSocketInboundMessage,
    ) -> Option<WebSocketInboundMessage> {
        let receiver = self.receiver.upgrade()?;
        let Ok(permit) =
            Arc::clone(&self.byte_budget).try_acquire_many_owned(self.permit_cost(message.len()))
        else {
            return Some(message);
        };
        receiver.push(message, permit);
        None
    }

    /// Wait without retaining the inbox: dropping it releases all queued
    /// permits. The session keeps the pending message across select turns.
    pub(crate) async fn acquire_bytes(&self, len: usize) -> OwnedSemaphorePermit {
        Arc::clone(&self.byte_budget)
            .acquire_many_owned(self.permit_cost(len))
            .await
            .expect("the private byte budget is never closed")
    }

    pub(crate) fn send_reserved(
        &self,
        message: WebSocketInboundMessage,
        permit: OwnedSemaphorePermit,
    ) {
        if let Some(receiver) = self.receiver.upgrade() {
            receiver.push(message, permit);
        }
    }

    /// First-value-wins terminal publication. Never waits on the data queue.
    pub(crate) fn disconnect(&self, disconnect: WebSocketDisconnect) {
        if let Some(receiver) = self.receiver.upgrade() {
            receiver.publish(|state| {
                if !state.disconnected && state.terminal.is_none() {
                    state.terminal = Some(disconnect);
                }
            });
        }
    }
}

#[derive(Clone)]
pub(crate) struct WebSocketSendState {
    shared: Arc<BufferedState<WebSocketSendMode, WebSocketOutboundEvent, 1>>,
}

pub(crate) struct WebSocketSendBuffer {
    shared: Arc<BufferedState<WebSocketSendMode, WebSocketOutboundEvent, 1>>,
}

pub(crate) enum WebSocketSendDisposition {
    Buffered,
    Forward(WebSocketOutboundEvent),
    Closed,
}

enum WebSocketSendMode {
    Handshake,
    Forwarding,
    Closed,
}

impl WebSocketSendState {
    pub(crate) fn new() -> (Self, WebSocketSendBuffer) {
        let shared = Arc::new(BufferedState::new(WebSocketSendMode::Handshake));
        (
            Self {
                shared: Arc::clone(&shared),
            },
            WebSocketSendBuffer { shared },
        )
    }

    pub(crate) fn push_or_forward(
        &self,
        event: WebSocketOutboundEvent,
    ) -> WebSocketSendDisposition {
        let mut inner = self.shared.lock();
        if matches!(inner.state, WebSocketSendMode::Handshake) {
            inner.queue.push_back(event);
            inner.state = WebSocketSendMode::Forwarding;
            drop(inner);
            self.shared.notify_ready();
            return WebSocketSendDisposition::Buffered;
        }
        match &inner.state {
            WebSocketSendMode::Handshake => unreachable!("handshake state returned above"),
            WebSocketSendMode::Forwarding => WebSocketSendDisposition::Forward(event),
            WebSocketSendMode::Closed => WebSocketSendDisposition::Closed,
        }
    }

    /// Whether the transport has already closed this stream's outbound side.
    ///
    /// Only covers a close published through the send state; the outbound
    /// channel closing is the other half, and both are consulted before an
    /// accepted value is judged. A `send()` that races either still reaches
    /// `push_or_forward` and gets the same answer.
    pub(crate) fn is_closed(&self) -> bool {
        matches!(self.shared.lock().state, WebSocketSendMode::Closed)
    }

    pub(crate) fn close(&self) {
        let mut inner = self.shared.lock();
        inner.state = WebSocketSendMode::Closed;
        inner.queue.clear();
        drop(inner);
        self.shared.notify_ready();
    }
}

impl WebSocketSendBuffer {
    pub(crate) fn take_ready(&self) -> Option<WebSocketOutboundEvent> {
        let mut inner = self.shared.lock();
        let event = inner.queue.pop_front();
        drop(inner);
        event
    }

    pub(crate) async fn wait_ready(&self) {
        self.shared.wait_ready().await;
    }
}

/// Frame producers already run on the I/O task. Pair them directly with the
/// oldest parked receive instead of waking a second task to poll two channels.
/// The loop owns at most one uncommitted event. While it converts to Python,
/// later readers park so cancellation can still restore FIFO order.
struct Inbox {
    state: Mutex<WebSocketReceiveState>,
    receive_signal: Option<Arc<RequestInputShared>>,
}

#[derive(Default)]
struct WebSocketReceiveState {
    messages: VecDeque<QueuedWebSocketInboundMessage>,
    waiters: VecDeque<(ParkedReceive, TextFormat)>,
    next_ticket: u64,
    terminal: Option<WebSocketDisconnect>,
    disconnected: bool,
    requeued: Option<WebSocketInboundEvent>,
    resolving: bool,
}

impl WebSocketReceiveState {
    fn try_pull(&mut self) -> Option<WebSocketInboundEvent> {
        if let Some(event) = self.requeued.take() {
            return Some(event);
        }
        if self.disconnected {
            return Some(WebSocketInboundEvent::Disconnect {
                code: close_code::NO_STATUS_RECEIVED,
                reason: None,
            });
        }
        if let Some(queued) = self.messages.pop_front() {
            // Do not retain burst-sized queue storage on a long-lived socket.
            if self.messages.is_empty() && self.messages.capacity() > 32 {
                self.messages = VecDeque::new();
            }
            return Some(match queued.message {
                WebSocketInboundMessage::Bytes(body) => WebSocketInboundEvent::ReceiveBytes(body),
                WebSocketInboundMessage::Text(text) => WebSocketInboundEvent::ReceiveText(text),
            });
        }
        let disconnect = self.terminal.take()?;
        self.disconnected = true;
        Some(WebSocketInboundEvent::Disconnect {
            code: disconnect.code,
            reason: (!disconnect.reason.is_empty()).then_some(disconnect.reason),
        })
    }
}

impl Inbox {
    fn push(self: &Arc<Self>, message: WebSocketInboundMessage, permit: OwnedSemaphorePermit) {
        self.publish(|state| {
            state.messages.push_back(QueuedWebSocketInboundMessage {
                message,
                _permit: permit,
            });
        });
    }

    /// A frame, disconnect, reader registration or pump acknowledgement can
    /// make progress. Never ring the loop or release Python handles under lock.
    fn publish(self: &Arc<Self>, update: impl FnOnce(&mut WebSocketReceiveState)) {
        let mut state = self.state.lock();
        update(&mut state);
        if state.resolving || state.waiters.is_empty() {
            return;
        }
        let Some(event) = state.try_pull() else {
            return;
        };
        let (waiter, format) = state.waiters.pop_front().expect("waiter present");
        state.resolving = true;
        drop(state);
        waiter.shard.push(PumpEvent::Resolve {
            fut: waiter.fut,
            payload: ResolvePayload::Op(Box::new(Delivery {
                inbox: Arc::clone(self),
                event: Some(event),
                format,
            })),
        });
        // A peer-end handler may cancel the request only after the resolution
        // has entered the pump, not merely when we saw the parked reader.
        drop(waiter.wait_guard);
    }
}

impl CancelTicket for Inbox {
    fn cancel(&self, ticket: u64) {
        let mut state = self.state.lock();
        let removed = state
            .waiters
            .iter()
            .position(|(w, _)| w.ticket == ticket)
            .and_then(|i| state.waiters.remove(i));
        drop(state);
        drop(removed);
    }
}

struct Delivery {
    inbox: Arc<Inbox>,
    event: Option<WebSocketInboundEvent>,
    format: TextFormat,
}

impl ResolveOp for Delivery {
    fn convert(&self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        build_websocket_inbound_event_ref(
            py,
            self.event.as_ref().expect("uncommitted event"),
            self.format,
        )
    }

    fn requeue(mut self: Box<Self>) {
        let event = self.event.take();
        self.inbox.publish(|state| {
            state.requeued = event;
            state.resolving = false;
        });
    }
}

impl Drop for Delivery {
    fn drop(&mut self) {
        if self.event.is_some() {
            self.inbox.publish(|state| state.resolving = false);
        }
    }
}

#[pyclass(frozen, immutable_type, name = "_WebSocketReceive")]
pub(crate) struct PyWebSocketReceive {
    shard: WeakShard,
    inbox: Arc<Inbox>,
}

impl PyWebSocketReceive {
    pub(crate) fn new_stream(shard: &Shard, rx: WebSocketInboundReceiver) -> Self {
        Self {
            shard: Arc::downgrade(shard),
            inbox: rx.0,
        }
    }

    fn receive<'py>(&self, py: Python<'py>, format: TextFormat) -> PyResult<Bound<'py, PyAny>> {
        let mut state = self.inbox.state.lock();
        if !state.resolving
            && state.waiters.is_empty()
            && let Some(event) = state.try_pull()
        {
            drop(state);
            return ready_awaitable(py, build_websocket_inbound_event_ref(py, &event, format)?);
        }
        let ticket = state.next_ticket;
        state.next_ticket = ticket.wrapping_add(1);
        drop(state);
        let Some(shard) = self.shard.upgrade() else {
            return ready_awaitable(
                py,
                build_websocket_inbound_event_ref(
                    py,
                    &WebSocketInboundEvent::Disconnect {
                        code: close_code::NO_STATUS_RECEIVED,
                        reason: None,
                    },
                    format,
                )?,
            );
        };
        let wait_guard = self
            .inbox
            .receive_signal
            .as_ref()
            .and_then(RequestInputShared::begin_wait);
        let fut = new_rust_future(py, &shard)?;
        let weak = PyWeakrefReference::new(fut.bind(py).as_any())?.unbind();
        fut.get()
            .set_cancel_ticket(Arc::clone(&self.inbox) as Arc<dyn CancelTicket>, ticket);
        self.inbox.publish(|state| {
            state.waiters.push_back((
                ParkedReceive {
                    ticket,
                    shard,
                    fut: weak,
                    wait_guard,
                },
                format,
            ));
        });
        Ok(fut.into_bound(py).into_any())
    }
}

#[pymethods]
impl PyWebSocketReceive {
    fn __call__<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        self.receive(py, TextFormat::Unicode)
    }

    /// Receive one event, returning text as an h2corn.websocket.utf8 event.
    fn utf8<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        self.receive(py, TextFormat::Utf8)
    }
}

#[pyclass(frozen, immutable_type, name = "_WebSocketSend")]
pub(crate) struct PyWebSocketSend {
    shard: WeakShard,
    ready_none: Py<super::ReadyNone>,
    state: WebSocketSendState,
    tx: mpsc::Sender<WebSocketOutboundEvent>,
    /// Held here so `websocket.accept` can be checked against what the client
    /// offered while the application is still inside `await send(...)`.
    requested_subprotocols: RequestedSubprotocols,
}

impl PyWebSocketSend {
    pub(crate) fn new(
        py: Python<'_>,
        shard: &Shard,
        state: WebSocketSendState,
        tx: mpsc::Sender<WebSocketOutboundEvent>,
        requested_subprotocols: RequestedSubprotocols,
    ) -> Self {
        Self {
            shard: Arc::downgrade(shard),
            ready_none: shard.ready_none().clone_ref(py),
            state,
            tx,
            requested_subprotocols,
        }
    }
}

#[pymethods]
impl PyWebSocketSend {
    fn __call__<'py>(
        &self,
        py: Python<'py>,
        message: &Bound<'py, PyDict>,
    ) -> PyResult<Bound<'py, PyAny>> {
        let event = match parse_websocket_outbound_event(message) {
            Ok(event) => event,
            Err(err) => {
                return Err(if self.state.is_closed() || self.tx.is_closed() {
                    into_pyerr(AsgiError::SendAfterClose)
                } else {
                    into_pyerr(err)
                });
            },
        };
        // Validate the accepted subprotocol here rather than in the session.
        // Deferring it let `await send(...)` return successfully and the
        // request fail afterwards, so the application could neither catch the
        // error nor choose a different subprotocol.
        //
        // Both checks sit inside this arm deliberately: an accept happens once
        // per connection, while `websocket.send` is the hot path and must not
        // pay for a lock the disposition below takes anyway. A closed stream
        // outranks a bad value — reporting `ValueError` for a subprotocol on a
        // connection that had already gone away would name the wrong problem,
        // when every other `send()` on that stream reports `OSError`.
        if let WebSocketOutboundEvent::Accept { subprotocol, .. } = &event {
            if self.state.is_closed() || self.tx.is_closed() {
                return Err(into_pyerr(AsgiError::SendAfterClose));
            }
            validate_accepted_subprotocol(
                &self.requested_subprotocols,
                subprotocol.as_ref().map(AsRef::as_ref),
            )
            .into_pyresult()?;
        }
        if self.shard.strong_count() == 0 {
            return Err(into_pyerr(AsgiError::SendAfterClose));
        }
        match self.state.push_or_forward(event) {
            WebSocketSendDisposition::Buffered => Ok(self.ready_none.bind(py).clone().into_any()),
            WebSocketSendDisposition::Forward(event) => {
                try_send_or_await(py, &self.shard, &self.ready_none, &self.tx, event)
            },
            WebSocketSendDisposition::Closed => Err(into_pyerr(AsgiError::SendAfterClose)),
        }
    }
}

pub(crate) fn websocket_inbound_channel(
    byte_capacity: usize,
    receive_signal: Option<Arc<RequestInputShared>>,
) -> (WebSocketInboundSender, WebSocketInboundReceiver) {
    let byte_capacity = u32::try_from(byte_capacity.max(1)).unwrap_or(u32::MAX);
    let inbox = Arc::new(Inbox {
        state: Mutex::new(WebSocketReceiveState {
            requeued: Some(WebSocketInboundEvent::Connect),
            ..WebSocketReceiveState::default()
        }),
        receive_signal,
    });
    (
        WebSocketInboundSender {
            receiver: Arc::downgrade(&inbox),
            byte_budget: Arc::new(Semaphore::new(byte_capacity as usize)),
            byte_capacity,
        },
        WebSocketInboundReceiver(inbox),
    )
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use bytes::Bytes;
    use tokio::time::timeout;

    use super::{
        Delivery, ResolveOp as _, WebSocketDisconnect, WebSocketInboundEvent,
        WebSocketInboundMessage, WebSocketSendState, websocket_inbound_channel,
    };
    use crate::bridge::{PayloadBytes, WebSocketOutboundEvent};
    use crate::http::types::BytesStr;
    use crate::websocket::close_code;

    #[test]
    fn cancelled_receive_replays_before_the_next_websocket_phase() {
        let (tx, rx) = websocket_inbound_channel(4, None);
        tx.disconnect(WebSocketDisconnect {
            code: close_code::NORMAL,
            reason: BytesStr::from("done"),
        });
        let cancel = || {
            let mut state = rx.0.state.lock();
            let event = state.try_pull().expect("queued event");
            state.resolving = true;
            drop(state);
            Box::new(Delivery {
                inbox: std::sync::Arc::clone(&rx.0),
                event: Some(event),
                format: super::TextFormat::Utf8,
            })
            .requeue();
        };
        cancel();
        assert!(matches!(
            rx.0.state.lock().try_pull(),
            Some(WebSocketInboundEvent::Connect)
        ));
        cancel();
        assert!(matches!(
            rx.0.state.lock().try_pull(),
            Some(WebSocketInboundEvent::Disconnect {
                code: close_code::NORMAL,
                reason: Some(reason),
            }) if reason.as_str() == "done"
        ));
    }

    #[tokio::test]
    async fn releasing_the_last_reader_unblocks_a_full_queue() {
        let (tx, rx) = websocket_inbound_channel(1, None);
        let empty = || WebSocketInboundMessage::Bytes(Bytes::new());
        assert!(tx.try_send(empty()).is_none());
        let message = tx
            .try_send(WebSocketInboundMessage::Text(BytesStr::from("x")))
            .expect("even an empty message consumed the one remaining permit");
        let mut capacity = std::pin::pin!(tx.acquire_bytes(message.len()));
        assert!(
            std::future::poll_fn(|cx| std::task::Poll::Ready(capacity.as_mut().poll(cx)))
                .await
                .is_pending()
        );
        drop(rx);
        tx.send_reserved(
            message,
            timeout(Duration::from_secs(1), capacity)
                .await
                .expect("released queue credit"),
        );
        assert!(tx.try_send(empty()).is_none());
        assert_eq!(tx.byte_budget.available_permits(), 1);
    }

    #[test]
    fn one_inline_handshake_event_then_forwarding() {
        let (send_state, send_buffer) = WebSocketSendState::new();
        assert!(matches!(
            send_state.push_or_forward(WebSocketOutboundEvent::HttpResponseBody {
                body: PayloadBytes::from(Bytes::from_static(b"first")),
                more_body: true,
            }),
            super::WebSocketSendDisposition::Buffered
        ));

        assert!(matches!(
            send_state.push_or_forward(WebSocketOutboundEvent::SendBytes(PayloadBytes::from(
                Bytes::from_static(b"second"),
            ))),
            super::WebSocketSendDisposition::Forward(_)
        ));
        assert!(matches!(
            send_buffer.take_ready(),
            Some(WebSocketOutboundEvent::HttpResponseBody { .. })
        ));
        assert!(send_buffer.take_ready().is_none());
        assert!(matches!(
            send_state.push_or_forward(WebSocketOutboundEvent::Close {
                code: close_code::NORMAL,
                reason: None,
            }),
            super::WebSocketSendDisposition::Forward(WebSocketOutboundEvent::Close { .. })
        ));
    }

    #[test]
    fn forwarding_begins_with_the_first_handshake_event() {
        let (send_state, send_buffer) = WebSocketSendState::new();
        assert!(matches!(
            send_state.push_or_forward(WebSocketOutboundEvent::HttpResponseBody {
                body: PayloadBytes::from(Bytes::new()),
                more_body: true,
            }),
            super::WebSocketSendDisposition::Buffered
        ));
        assert!(send_buffer.take_ready().is_some());

        assert!(matches!(
            send_state.push_or_forward(WebSocketOutboundEvent::Close {
                code: close_code::NORMAL,
                reason: None,
            }),
            super::WebSocketSendDisposition::Forward(WebSocketOutboundEvent::Close { .. })
        ));
    }

    #[tokio::test(flavor = "current_thread")]
    async fn disconnect_completes_while_data_queue_is_full() {
        let (tx, rx) = websocket_inbound_channel(2, None);
        for data in [b"a", b"b"] {
            assert!(
                tx.try_send(WebSocketInboundMessage::Bytes(Bytes::from_static(data)))
                    .is_none()
            );
        }

        // A full data plane must not stall terminal publication.
        timeout(Duration::from_millis(50), async {
            tx.disconnect(WebSocketDisconnect {
                code: close_code::NORMAL,
                reason: BytesStr::from("done"),
            });
        })
        .await
        .expect("disconnect must not await queue capacity");

        let mut state = rx.0.state.lock();
        assert!(matches!(
            state.try_pull(),
            Some(WebSocketInboundEvent::Connect)
        ));
        for expected in [b"a", b"b"] {
            assert!(
                matches!(state.try_pull(), Some(WebSocketInboundEvent::ReceiveBytes(data)) if data.as_ref()==expected)
            );
        }
        assert!(
            matches!(state.try_pull(), Some(WebSocketInboundEvent::Disconnect { code: close_code::NORMAL, reason: Some(reason) }) if reason.as_str() == "done")
        );
        drop(state);
    }

    #[test]
    fn disconnect_is_first_value_wins() {
        let (tx, rx) = websocket_inbound_channel(1, None);
        tx.disconnect(WebSocketDisconnect {
            code: close_code::NORMAL,
            reason: BytesStr::from("first"),
        });
        tx.disconnect(WebSocketDisconnect {
            code: close_code::GOING_AWAY,
            reason: BytesStr::from("second"),
        });
        let mut state = rx.0.state.lock();
        assert!(matches!(
            state.try_pull(),
            Some(WebSocketInboundEvent::Connect)
        ));
        assert!(
            matches!(state.try_pull(), Some(WebSocketInboundEvent::Disconnect { code: close_code::NORMAL, reason: Some(reason) }) if reason.as_str() == "first")
        );
        assert!(matches!(
            state.try_pull(),
            Some(WebSocketInboundEvent::Disconnect {
                code: close_code::NO_STATUS_RECEIVED,
                reason: None
            })
        ));
        drop(state);
    }
}
