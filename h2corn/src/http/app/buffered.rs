use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, OnceLock, Weak};
use std::task::{Context, Poll, Waker};

use parking_lot::Mutex;
use tokio::sync::{mpsc, oneshot, watch};

use crate::app_call::DisableCancellation;
use crate::async_util::{TryPush, try_push};
use crate::bridge::{
    CompleteResponse, DisconnectWaiter, DisconnectWaiters, HTTP_ASGI_QUEUE_CAPACITY,
    HttpOutboundEvent, RequestInputShared, SendFailure,
};
use crate::buffered_events::BufferedStateInner;
#[cfg(unix)]
use crate::config::{PATHSEND_READ_BUFFER_SIZE, QUEUED_FILE_SEGMENT_MIN_CHARGE};
use crate::http::response::{ResponseByteBudget, ResponseBytePermit};
use crate::runtime::ApplicationFailure;

enum HttpSendMode {
    Inline {
        accepted: InlineAdmissions,
        // Only the response driver can wait. After promotion the channel
        // owns all subsequent readiness notifications.
        reader: Option<Waker>,
    },
    Streaming {
        tx: mpsc::Sender<AdmittedHttpOutboundEvent>,
        rx: Option<mpsc::Receiver<AdmittedHttpOutboundEvent>>,
    },
    Closed,
}

/// Exactly the two admissions available before the send path becomes streaming.
#[derive(Clone, Copy)]
enum InlineAdmissions {
    None,
    One,
    Two,
}

impl InlineAdmissions {
    const fn after_admission(self) -> Option<Self> {
        match self {
            Self::None => Some(Self::One),
            Self::One => Some(Self::Two),
            Self::Two => None,
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum HttpSendPhase {
    AwaitingStart,
    // An event other than a hint preceded start. The driver reports it;
    // the whole-response path must not treat it as an untouched response.
    InvalidBeforeStart,
    Body {
        expects_trailers: bool,
        // None before the first body, including a zero-length body. Count
        // cumulatively so a long stream of tiny chunks cannot use the reserve.
        sent: Option<u32>,
    },
    Trailers,
    Terminal,
    // The transport retired this response, even if the driver and ASGI
    // application are still settling. No final wire action remains due.
    Retired,
}

enum AdmissionFailure {
    Closed,
    StaleCredit,
}

impl HttpSendPhase {
    const fn is_closed(self) -> bool {
        matches!(self, Self::Terminal | Self::Retired)
    }

    const fn complete_rejection(self) -> Option<SendFailure> {
        match self {
            Self::AwaitingStart => None,
            Self::Terminal | Self::Retired => Some(SendFailure::Closed),
            Self::InvalidBeforeStart | Self::Body { .. } | Self::Trailers => {
                Some(SendFailure::ResponseStarted)
            },
        }
    }

    fn prior_bytes(self) -> u32 {
        match self {
            Self::Body { sent, .. } => sent.unwrap_or(0),
            Self::AwaitingStart
            | Self::InvalidBeforeStart
            | Self::Trailers
            | Self::Terminal
            | Self::Retired => u32::MAX,
        }
    }

    /// Recheck under the queue lock even after reserving a channel slot:
    /// a competing send can close the gate or spend our prefix while we wait.
    fn next(self, event: &AdmittedHttpOutboundEvent) -> Result<Self, AdmissionFailure> {
        if self.is_closed() {
            return Err(AdmissionFailure::Closed);
        }
        if let Some(credit) = &event.credit
            && !credit.valid_after(self.prior_bytes())
        {
            return Err(AdmissionFailure::StaleCredit);
        }
        Ok(self.after(&event.event))
    }

    fn after(self, event: &HttpOutboundEvent) -> Self {
        match (self, event) {
            (
                Self::AwaitingStart | Self::InvalidBeforeStart,
                HttpOutboundEvent::Start { trailers, .. },
            ) => Self::Body {
                expects_trailers: *trailers,
                sent: None,
            },
            (
                Self::Body {
                    expects_trailers, ..
                },
                HttpOutboundEvent::Body {
                    body,
                    more_body: true,
                },
            ) => Self::Body {
                expects_trailers,
                sent: Some(
                    self.prior_bytes()
                        .saturating_add(body.retained_len().saturating_cast::<u32>()),
                ),
            },
            #[cfg(unix)]
            (
                Self::Body {
                    expects_trailers, ..
                },
                HttpOutboundEvent::ZeroCopySend {
                    more_body: true, ..
                },
            ) => Self::Body {
                expects_trailers,
                sent: Some(u32::MAX),
            },
            (
                Self::Body {
                    expects_trailers, ..
                },
                HttpOutboundEvent::Body {
                    more_body: false, ..
                },
            ) => terminal_or_trailers(expects_trailers),
            #[cfg(unix)]
            (
                Self::Body {
                    expects_trailers, ..
                },
                HttpOutboundEvent::ZeroCopySend {
                    more_body: false, ..
                },
            ) => terminal_or_trailers(expects_trailers),
            (
                Self::Body {
                    expects_trailers,
                    sent: None,
                },
                HttpOutboundEvent::PathSend { .. },
            ) => terminal_or_trailers(expects_trailers),
            (
                Self::Trailers,
                HttpOutboundEvent::Trailers {
                    more_trailers: false,
                    ..
                },
            ) => Self::Terminal,
            (
                Self::Trailers,
                HttpOutboundEvent::Trailers {
                    more_trailers: true,
                    ..
                },
            ) => Self::Trailers,
            (Self::AwaitingStart, HttpOutboundEvent::EarlyHint(_)) => self,
            (Self::AwaitingStart, _) => Self::InvalidBeforeStart,
            _ => self,
        }
    }
}

// Only the controller can commit application output. Admission may already
// have queued a whole body behind an event the controller will reject.
enum Producer {
    Preparing(Option<oneshot::Sender<()>>),
    Committed,
    Flushed,
    FailedBeforeCommit,
}

impl Producer {
    /// Once the writer owns the response, its flush/abort race decides
    /// delivery. Preserve that fact even if failure was reported first.
    fn stop_preparing(&mut self) -> Option<oneshot::Sender<()>> {
        let Self::Preparing(waiter) = self else {
            return None;
        };
        let waiter = waiter.take();
        *self = Self::FailedBeforeCommit;
        waiter
    }
}

struct HttpSendControl {
    mode: HttpSendMode,
    phase: HttpSendPhase,
    producer: Producer,
    close_signal: Option<watch::Sender<bool>>,
    input: RequestInput,
}

/// The ASGI input lifetime is independent of send permission and wire progress.
/// Only buffered requests use finish callbacks. A streamed body already has
/// its own receiver, waiter and credit accounting.
enum RequestInput {
    Buffered(Option<Box<DisconnectWaiters>>),
    Stream(Arc<RequestInputShared>),
    Finished,
}

impl HttpSendControl {
    fn subscribe(&mut self) -> watch::Receiver<bool> {
        self.close_signal
            .get_or_insert_with(|| watch::channel(false).0)
            .subscribe()
    }
}

struct HttpSendShared {
    request: OnceLock<DisableCancellation>,
    events: Mutex<BufferedStateInner<HttpSendControl, AdmittedHttpOutboundEvent, 2>>,
    failure: Option<Arc<dyn ApplicationFailure>>,
    buffered_request_available: AtomicBool,
}

/// Abort admission without owning the response driver or finishing input.
pub(crate) trait HttpSendGate: Send + Sync + pyo3::marker::Ungil {
    fn retire(&self);
    fn response_flushed(&self);
}

/// A pending future only needs to unregister its ticket. Do not couple the
/// loop's future state to the HTTP exchange and its transport owners.
trait FinishRegistry: Send + Sync + pyo3::marker::Ungil {
    fn unregister(&self, slot: usize);
}

pub(crate) struct FinishedRegistration {
    registry: Weak<dyn FinishRegistry>,
    slot: usize,
}

impl Drop for FinishedRegistration {
    fn drop(&mut self) {
        if let Some(registry) = self.registry.upgrade() {
            registry.unregister(self.slot);
        }
    }
}

impl FinishRegistry for HttpSendShared {
    fn unregister(&self, slot: usize) {
        let mut inner = self.events.lock();
        let RequestInput::Buffered(Some(waiters)) = &mut inner.state.input else {
            return;
        };
        let waiter = waiters.remove(slot);
        drop(inner);
        drop(waiter);
    }
}

/// An ASGI event that has already paid its connection-wide body credit. The
/// credit stays attached to the event through response lowering and into the
/// writer's pending DATA chunk.
#[derive(Debug)]
pub(crate) struct AdmittedHttpOutboundEvent {
    pub(crate) event: HttpOutboundEvent,
    pub(crate) credit: Option<ResponseBytePermit>,
}

impl AdmittedHttpOutboundEvent {
    pub(crate) const fn unbounded(event: HttpOutboundEvent) -> Self {
        Self {
            event,
            credit: None,
        }
    }

    pub(crate) const fn with_credit(
        event: HttpOutboundEvent,
        credit: Option<ResponseBytePermit>,
    ) -> Self {
        Self { event, credit }
    }

    pub(crate) fn into_event(self) -> HttpOutboundEvent {
        self.event
    }
}

/// Result of handing an ASGI event to the response driver. Only a full event
/// queue or byte ledger creates a waiter; uncontended sends keep no extra
/// sender or byte-accounting owner alive.
pub(crate) enum HttpSendDisposition {
    Buffered,
    Sent,
    Backpressured(HttpSendWaiter),
    Closed,
}

/// How an admitted event entered the shared state, decided under one lock.
enum Admission {
    /// Held in the inline FIFO; the consumer has been notified.
    Buffered,
    /// The first value of a channel this admission installed; notified.
    Started,
    /// Pushed into a channel that was already streaming.
    Sent,
    /// Streaming, but the channel was full. Only this case clones the sender:
    /// an uncontended send finishes under the lock, so the common path pays no
    /// refcount traffic. The caller decides whether to back-pressure or await.
    Full(
        mpsc::Sender<AdmittedHttpOutboundEvent>,
        AdmittedHttpOutboundEvent,
    ),
    // Another sender committed first while we waited for prefix credit.
    Retry(HttpOutboundEvent),
    Closed,
}

pub(crate) enum CompleteSendOutcome {
    Sent,
    /// Nothing admitted. Only the rare path retains queue and cancellation state.
    Backpressured(Box<CompleteSendWaiter>),
    Rejected(SendFailure),
}

/// The reservation, budget and phase must belong to the same response.
pub(crate) struct CompleteSendWaiter {
    state: HttpSendState,
    response: CompleteResponse,
    stream: Option<mpsc::Sender<AdmittedHttpOutboundEvent>>,
    closed: watch::Receiver<bool>,
}

/// A send that could not enter the bounded event/byte admission path. It
/// acquires byte credit before awaiting a channel slot, so its body remains
/// accounted while the sender is suspended.
pub(crate) struct HttpSendWaiter {
    state: HttpSendState,
    event: HttpOutboundEvent,
}

#[derive(Clone)]
pub(crate) struct HttpSendState {
    shared: Arc<HttpSendShared>,
    budget: Option<ResponseByteBudget>,
}

pub(crate) struct HttpSendBuffer {
    shared: Arc<HttpSendShared>,
    stream_rx: Option<mpsc::Receiver<AdmittedHttpOutboundEvent>>,
}

impl HttpSendState {
    /// Once the reader has delivered EOF, the request task must see
    /// the collected body exactly once, then wait for response completion.
    pub(crate) fn promote_buffered_input(&self) -> bool {
        let mut inner = self.shared.events.lock();
        if !matches!(inner.state.input, RequestInput::Stream(_)) {
            return false;
        }
        let stream = std::mem::replace(&mut inner.state.input, RequestInput::Buffered(None));
        drop(inner);
        stream.finish();
        true
    }

    pub(crate) fn bind_request(&self, request: DisableCancellation) {
        let _request = self.shared.request.set(request);
    }

    #[cfg(test)]
    pub(crate) fn new() -> (Self, HttpSendBuffer) {
        Self::with_control(None, None, None)
    }

    #[cfg(test)]
    pub(crate) fn with_response_budget(budget: ResponseByteBudget) -> (Self, HttpSendBuffer) {
        Self::with_control(None, Some(budget), None)
    }

    pub(crate) fn failure_notification(&self) -> Option<Arc<dyn ApplicationFailure>> {
        self.shared
            .failure
            .as_ref()
            .map(|_| Arc::clone(&self.shared) as Arc<dyn ApplicationFailure>)
    }

    /// The state and its buffer are minted together and the buffer cannot be
    /// minted again: they share one inline queue and one streaming receiver,
    /// and a second buffer would both compete for those and close the outbound
    /// side out from under the first when it dropped.
    pub(crate) fn with_control(
        input: Option<Arc<RequestInputShared>>,
        budget: Option<ResponseByteBudget>,
        failure: Option<Arc<dyn ApplicationFailure>>,
    ) -> (Self, HttpSendBuffer) {
        let shared = Arc::new(HttpSendShared {
            request: OnceLock::new(),
            events: Mutex::new(BufferedStateInner::new(HttpSendControl {
                mode: HttpSendMode::Inline {
                    accepted: InlineAdmissions::None,
                    reader: None,
                },
                phase: HttpSendPhase::AwaitingStart,
                producer: Producer::Preparing(None),
                close_signal: None,
                input: input.map_or(RequestInput::Buffered(None), RequestInput::Stream),
            })),
            failure,
            buffered_request_available: AtomicBool::new(true),
        });
        let buffer = HttpSendBuffer {
            shared: Arc::clone(&shared),
            stream_rx: None,
        };
        (Self { shared, budget }, buffer)
    }

    pub(crate) fn push_or_forward(&self, event: HttpOutboundEvent) -> HttpSendDisposition {
        match self.try_credit(outbound_charge(&event)) {
            Ok(credit) => self.try_forward(AdmittedHttpOutboundEvent::with_credit(event, credit)),
            Err(_) if self.is_closed() => HttpSendDisposition::Closed,
            Err(_) => HttpSendDisposition::Backpressured(HttpSendWaiter {
                state: self.clone(),
                event,
            }),
        }
    }

    /// Admit both events or neither, including after middleware sent early hints.
    pub(crate) fn try_push_complete(&self, response: CompleteResponse) -> CompleteSendOutcome {
        let credit = self.try_credit(Some(response.body.retained_len()));
        self.admit_complete(response, credit, None)
    }

    fn admit_complete(
        &self,
        response: CompleteResponse,
        credit: Result<Option<ResponseBytePermit>, (&ResponseByteBudget, usize)>,
        reserved: Option<mpsc::PermitIterator<'_, AdmittedHttpOutboundEvent>>,
    ) -> CompleteSendOutcome {
        // A terminal send retires input. Wake the reader only after the
        // response admission lock is free, even on an eager loop.
        let (input, reader) = {
            let mut inner = self.shared.events.lock();
            if let Some(reason) = inner.state.phase.complete_rejection() {
                return CompleteSendOutcome::Rejected(reason);
            }
            let pending = match (credit, &inner.state.mode) {
                (_, HttpSendMode::Closed) => {
                    return CompleteSendOutcome::Rejected(SendFailure::Closed);
                },
                (Err(_), _) => Some(response),
                (Ok(credit), HttpSendMode::Streaming { tx, .. }) => {
                    if let Some(mut slots) = reserved.or_else(|| tx.try_reserve_many(2).ok()) {
                        let [start, body] = response.admitted(credit);
                        slots.next().expect("start slot").send(start);
                        slots.next().expect("body slot").send(body);
                        None
                    } else {
                        // A stalled hint queue must not retain connection-wide byte credit.
                        Some(response)
                    }
                },
                (Ok(credit), HttpSendMode::Inline { .. }) => {
                    // The FIFO can spill for up to two preceding hints. No
                    // further admissions are possible after this terminal pair.
                    let [start, body] = response.admitted(credit);
                    inner.queue.push_back(start);
                    inner.queue.push_back(body);
                    None
                },
            };
            if let Some(response) = pending {
                let stream = match &inner.state.mode {
                    HttpSendMode::Streaming { tx, .. } => Some(tx.clone()),
                    HttpSendMode::Inline { .. } | HttpSendMode::Closed => None,
                };
                let closed = inner.state.subscribe();
                drop(inner);
                return CompleteSendOutcome::Backpressured(Box::new(CompleteSendWaiter {
                    state: self.clone(),
                    response,
                    stream,
                    closed,
                }));
            }
            let input = self.publish_admission(&mut inner.state, HttpSendPhase::Terminal);
            let reader = inner.state.mode.take_reader();
            drop(inner);
            (input, reader)
        };
        input.finish_then_wake(reader);
        CompleteSendOutcome::Sent
    }

    /// Either the first receive or ASGI completion claims the sole request
    /// event for a buffered body (including an empty one). No data is
    /// published by this flag; the bridge already owns the body.
    pub(crate) fn take_buffered_request(&self) -> bool {
        self.shared
            .buffered_request_available
            .swap(false, Ordering::Relaxed)
    }

    /// Resolve at the last successful ASGI admission or driver teardown.
    /// A completed send is not an acknowledgment from the peer.
    ///
    /// This is what ASGI's `http.disconnect` names. Running out of *request
    /// body* is a different event and does not belong here: a bodyless GET
    /// whose application calls `receive()` a second time is watching for the
    /// peer to leave, and answering immediately told it the peer had.
    ///
    /// Keep the returned registration alive while the observer is needed;
    /// dropping it unregisters the callback. If the request has already
    /// finished, return `None` without invoking the callback.
    pub(crate) fn register_finish_waiter(
        &self,
        waiter: DisconnectWaiter,
    ) -> Option<FinishedRegistration> {
        let mut inner = self.shared.events.lock();
        let RequestInput::Buffered(waiters) = &mut inner.state.input else {
            return None;
        };
        let slot = waiters.get_or_insert_with(Box::default).insert(waiter);
        drop(inner);
        Some(FinishedRegistration {
            registry: Arc::downgrade(&self.shared) as Weak<dyn FinishRegistry>,
            slot,
        })
    }

    fn try_credit(
        &self,
        charge: Option<usize>,
    ) -> Result<Option<ResponseBytePermit>, (&ResponseByteBudget, usize)> {
        match (&self.budget, charge) {
            (Some(budget), Some(charge)) => {
                budget.try_acquire(charge).map_err(|_| (budget, charge))
            },
            _ => Ok(None),
        }
    }

    /// Whether any further send is already refused, logically or physically.
    pub(crate) fn is_closed(&self) -> bool {
        let inner = self.shared.events.lock();
        inner.state.phase.is_closed()
    }

    /// Admit an event into the shared state under one lock.
    ///
    /// Owns the inline-to-streaming transition: installing the channel and
    /// publishing the consumer wakeup happen together under this lock.
    fn admit(&self, event: AdmittedHttpOutboundEvent) -> Admission {
        let (admission, input, reader) = {
            let mut inner = self.shared.events.lock();
            let next_phase = match inner.state.phase.next(&event) {
                Ok(next) => next,
                Err(AdmissionFailure::Closed) => return Admission::Closed,
                Err(AdmissionFailure::StaleCredit) => {
                    drop(inner);
                    return Admission::Retry(event.into_event());
                },
            };
            let (accepted, reader) = match &mut inner.state.mode {
                HttpSendMode::Inline { accepted, reader } => (*accepted, reader.take()),
                HttpSendMode::Streaming { tx, .. } => {
                    let admission = match try_push(tx, event) {
                        TryPush::Sent => Admission::Sent,
                        TryPush::Full(event) => Admission::Full(tx.clone(), event),
                        TryPush::Closed(_) => Admission::Closed,
                    };
                    if matches!(admission, Admission::Sent) {
                        let input = self.publish_admission(&mut inner.state, next_phase);
                        drop(inner);
                        input.finish();
                    }
                    return admission;
                },
                HttpSendMode::Closed => return Admission::Closed,
            };
            let admission = if let Some(accepted) = accepted.after_admission() {
                inner.queue.push_back(event);
                inner.state.mode = HttpSendMode::Inline {
                    accepted,
                    reader: None,
                };
                Admission::Buffered
            } else {
                let (tx, rx) = mpsc::channel(HTTP_ASGI_QUEUE_CAPACITY);
                // A fresh bounded channel cannot be full. Keeping the first two
                // values in the inline FIFO preserves its cheap fast path; this
                // third accepted event is the first queue admission.
                tx.try_send(event)
                    .expect("a newly created outbound channel has capacity");
                inner.state.mode = HttpSendMode::Streaming { tx, rx: Some(rx) };
                Admission::Started
            };
            let completion = self.publish_admission(&mut inner.state, next_phase);
            drop(inner);
            (admission, completion, reader)
        };
        input.finish_then_wake(reader);
        admission
    }

    /// All successful placements publish under the queue lock, including a
    /// sender resuming with a reserved channel slot. Merely shutting the
    /// gate on error is not a successful final send.
    fn publish_admission(&self, state: &mut HttpSendControl, phase: HttpSendPhase) -> RequestInput {
        Self::publish_phase(state, phase);
        if phase == HttpSendPhase::Terminal {
            self.shared.take_input(state)
        } else {
            RequestInput::Finished
        }
    }

    fn publish_phase(state: &mut HttpSendControl, phase: HttpSendPhase) {
        if state.phase != phase {
            // A whole response loses eligibility as soon as a start wins.
            // Single-event waiters remain eligible until terminal admission.
            if let Some(signal) = &state.close_signal
                && (state.phase == HttpSendPhase::AwaitingStart || phase.is_closed())
            {
                signal.send_replace(phase.is_closed());
            }
            state.phase = phase;
        }
    }

    fn try_forward(&self, event: AdmittedHttpOutboundEvent) -> HttpSendDisposition {
        match self.admit(event) {
            Admission::Buffered => HttpSendDisposition::Buffered,
            Admission::Started | Admission::Sent => HttpSendDisposition::Sent,
            Admission::Full(_, event) => HttpSendDisposition::Backpressured(HttpSendWaiter {
                state: self.clone(),
                event: event.into_event(),
            }),
            Admission::Retry(event) => HttpSendDisposition::Backpressured(HttpSendWaiter {
                state: self.clone(),
                event,
            }),
            Admission::Closed => HttpSendDisposition::Closed,
        }
    }

    /// Snapshot prefix eligibility and subscribe to cancellation under the
    /// same lock. Admission rechecks both after every wait.
    fn watch_close(&self) -> Option<(watch::Receiver<bool>, HttpSendPhase)> {
        let mut inner = self.shared.events.lock();
        if inner.state.phase.is_closed() {
            return None;
        }
        let phase = inner.state.phase;
        let closed = inner.state.subscribe();
        drop(inner);
        Some((closed, phase))
    }

    async fn admit_after_backpressure(
        &self,
        event: HttpOutboundEvent,
    ) -> Option<AdmittedHttpOutboundEvent> {
        let credit = match self.try_credit(outbound_charge(&event)) {
            Ok(credit) => credit,
            Err((budget, charge)) => {
                let (mut closed, phase) = self.watch_close()?;
                let prior = if matches!(event, HttpOutboundEvent::Body { .. }) {
                    phase.prior_bytes()
                } else {
                    u32::MAX
                };
                tokio::select! {
                    credit = budget.acquire_body(charge, prior) => credit.ok()?,
                    _ = closed.wait_for(|closed| *closed) => return None,
                }
            },
        };
        Some(AdmittedHttpOutboundEvent { event, credit })
    }

    #[expect(
        clippy::significant_drop_tightening,
        reason = "publish under the send lock but run finish notifications only after unlocking"
    )]
    async fn send_waiting(&self, mut pending: HttpOutboundEvent) -> bool {
        loop {
            let Some(event) = self.admit_after_backpressure(pending).await else {
                return false;
            };
            match self.admit(event) {
                Admission::Buffered | Admission::Started | Admission::Sent => return true,
                Admission::Retry(event) => pending = event,
                Admission::Closed => return false,
                Admission::Full(tx, event) => {
                    let Some((mut closed, _)) = self.watch_close() else {
                        return false;
                    };
                    let permit = tokio::select! {
                        permit = tx.reserve_owned() => match permit {
                            Ok(permit) => permit,
                            Err(_) => return false,
                        },
                        _ = closed.wait_for(|closed| *closed) => return false,
                    };
                    let mut inner = self.shared.events.lock();
                    let next_phase = match inner.state.phase.next(&event) {
                        Ok(next) => next,
                        Err(AdmissionFailure::Closed) => return false,
                        Err(AdmissionFailure::StaleCredit) => {
                            drop(inner);
                            pending = event.into_event();
                            continue;
                        },
                    };
                    permit.send(event);
                    let input = self.publish_admission(&mut inner.state, next_phase);
                    drop(inner);
                    input.finish();
                    return true;
                },
            }
        }
    }
}

impl HttpSendGate for HttpSendShared {
    fn response_flushed(&self) {
        // A separate writer can finish a driver-generated error before
        // teardown. That is not successful delivery of the application's
        // queued file, nor permission to leave its task running.
        if self.failure.is_some() {
            let mut inner = self.events.lock();
            if !matches!(inner.state.producer, Producer::Committed) {
                return;
            }
            inner.state.producer = Producer::Flushed;
        }
        // The ASGI send gate closes on admission, possibly long before
        // delivery. Only the writer can turn a disconnect into normal cleanup.
        if let Some(request) = self.request.get() {
            request.disable();
        }
    }

    fn retire(&self) {
        let mut inner = self.events.lock();
        inner.state.phase = HttpSendPhase::Retired;
        let preparing = inner.state.producer.stop_preparing();
        let signal = inner.state.close_signal.take();
        let reader = inner.state.mode.take_reader();
        drop(inner);
        // Both preparation and admission treat sender drop as closure.
        // Never wake either under the send queue lock.
        drop(signal);
        drop(preparing);
        drop(reader);
    }
}

impl HttpSendShared {
    /// Claim input once without closing the FIFO or releasing output credit.
    fn take_input(&self, state: &mut HttpSendControl) -> RequestInput {
        let mut input = std::mem::replace(&mut state.input, RequestInput::Finished);
        if let RequestInput::Buffered(waiters) = &mut input {
            self.buffered_request_available
                .store(false, Ordering::Relaxed);
            if let Some(waiters) = waiters {
                waiters.enqueue();
            }
        }
        input
    }
}

impl HttpSendMode {
    const fn take_reader(&mut self) -> Option<Waker> {
        match self {
            Self::Inline { reader, .. } => reader.take(),
            Self::Streaming { .. } | Self::Closed => None,
        }
    }
}

impl RequestInput {
    /// Only after releasing the queue lock, including on channel promotion.
    fn finish_then_wake(self, reader: Option<Waker>) {
        self.finish();
        if let Some(reader) = reader {
            reader.wake();
        }
    }

    fn finish(self) {
        match self {
            Self::Buffered(Some(waiters)) => waiters.notify(),
            Self::Stream(input) => input.finish_response(),
            Self::Buffered(None) | Self::Finished => {},
        }
    }
}

impl ApplicationFailure for HttpSendShared {
    fn application_failed(&self) {
        let mut inner = self.events.lock();
        if inner.state.phase == HttpSendPhase::Retired {
            return;
        }
        HttpSendState::publish_phase(&mut inner.state, HttpSendPhase::Terminal);
        let committed = matches!(inner.state.producer, Producer::Committed);
        let preparing = inner.state.producer.stop_preparing();
        drop(inner);
        // Never wake the driver or call the writer under the queue lock.
        // The writer can retire the send gate in the same call.
        drop(preparing);
        if committed && let Some(failure) = &self.failure {
            failure.application_failed();
        }
    }
}

impl CompleteResponse {
    fn admitted(self, credit: Option<ResponseBytePermit>) -> [AdmittedHttpOutboundEvent; 2] {
        let [start, body] = self.into_events();
        [
            AdmittedHttpOutboundEvent::unbounded(start),
            AdmittedHttpOutboundEvent::with_credit(body, credit),
        ]
    }
}

impl CompleteSendWaiter {
    /// Reserve both stream slots before acquiring any shared byte credit.
    /// A concurrent hint may turn the inline queue into a channel while we
    /// wait for credit. Only that transition can require another wait.
    pub(crate) async fn send(mut self: Box<Self>) -> Result<(), SendFailure> {
        loop {
            let Self {
                state,
                response,
                stream,
                mut closed,
            } = *self;
            let admission = async {
                let slots = match &stream {
                    Some(tx) => Some(tx.reserve_many(2).await.map_err(|_| SendFailure::Closed)?),
                    None => None,
                };
                let credit = match &state.budget {
                    Some(budget) => budget
                        .acquire_body(response.body.retained_len(), 0)
                        .await
                        .map_err(|_| SendFailure::Closed)?,
                    None => None,
                };
                Ok::<_, SendFailure>(state.admit_complete(response, Ok(credit), slots))
            };
            let outcome = tokio::select! {
                result = admission => result?,
                _ = closed.changed() => {
                    // A start or terminal admission invalidates our reservation.
                    // Re-read the phase: teardown may also have won since then.
                    let phase = state.shared.events.lock().state.phase;
                    return Err(phase.complete_rejection().expect("only a phase change wakes a complete send"));
                }
            };
            match outcome {
                CompleteSendOutcome::Sent => return Ok(()),
                CompleteSendOutcome::Rejected(reason) => return Err(reason),
                CompleteSendOutcome::Backpressured(next) => self = next,
            }
        }
    }
}

impl HttpSendWaiter {
    pub(crate) async fn send(self) -> bool {
        self.state.send_waiting(self.event).await
    }
}

impl HttpSendBuffer {
    /// A separate writer can outlive this buffer. Arm its abort before the
    /// first handoff of application headers, never on a driver-generated 500.
    /// If failure won the race, withdraw the output instead of publishing it.
    pub(in crate::http) fn commit_output(&self) -> bool {
        let Some(failure) = &self.shared.failure else {
            return true;
        };
        let mut inner = self.shared.events.lock();
        if inner.state.phase == HttpSendPhase::Retired
            || matches!(inner.state.producer, Producer::Flushed)
        {
            return false;
        }
        if matches!(inner.state.producer, Producer::FailedBeforeCommit) {
            drop(inner);
            failure.application_failed();
            return false;
        }
        let previous = std::mem::replace(&mut inner.state.producer, Producer::Committed);
        drop(inner);
        drop(previous);
        true
    }

    /// An early hint or path open can block behind a sibling before the
    /// controller decides whether there is application output to abort.
    /// Subscribe before starting that work, never for ordinary body events.
    pub(in crate::http) async fn until_failed<F: Future>(
        source: Option<&Self>,
        work: F,
    ) -> Option<F::Output> {
        let Some(buffer) = source.filter(|buffer| buffer.shared.failure.is_some()) else {
            return Some(work.await);
        };
        tokio::select! {
            biased;
            () = buffer.preparation_cancelled() => None,
            result = work => Some(result),
        }
    }

    async fn preparation_cancelled(&self) {
        let (previous, rx) = {
            let mut inner = self.shared.events.lock();
            let Producer::Preparing(waiter) = &mut inner.state.producer else {
                return;
            };
            let (tx, rx) = oneshot::channel();
            (waiter.replace(tx), rx)
        };
        drop(previous);
        let _closed = rx.await;
    }

    pub(in crate::http) fn flushed(&self) -> bool {
        matches!(self.shared.events.lock().state.producer, Producer::Flushed)
    }

    pub(super) fn flushed_inline(&self) {
        // HTTP/2 installs a separate writer gate and reports its own flush.
        if self.shared.failure.is_none() {
            self.shared.response_flushed();
        }
    }

    /// Stop application admission without tearing down the driver's queue or
    /// request-finished observers. Finalization may await transport work, but
    /// no send that begins after finalization starts can belong to the response.
    /// Return false if the transport has already retired the response.
    pub(super) fn close_send_gate(&self) -> bool {
        let mut inner = self.shared.events.lock();
        if inner.state.phase == HttpSendPhase::Retired {
            return false;
        }
        HttpSendState::publish_phase(&mut inner.state, HttpSendPhase::Terminal);
        true
    }

    pub(crate) fn retire(&self) {
        self.shared.retire();
    }

    pub(crate) fn send_gate(&self) -> Weak<dyn HttpSendGate> {
        Arc::downgrade(&self.shared) as Weak<dyn HttpSendGate>
    }

    /// Reject new app sends and wake any sender currently waiting on a full
    /// streaming channel. Events accepted before closure remain available so
    /// the response driver can report their original ASGI contract error.
    pub(super) fn close_outbound(&mut self) {
        self.close(false);
    }

    fn close(&mut self, discard_queued: bool) {
        let (input, close_signal, queued, mode) = {
            let mut inner = self.shared.events.lock();
            if inner.state.phase != HttpSendPhase::Retired {
                inner.state.phase = HttpSendPhase::Terminal;
            }
            let mode = std::mem::replace(&mut inner.state.mode, HttpSendMode::Closed);
            let close_signal = inner.state.close_signal.take();
            let queued = (discard_queued && !inner.queue.is_empty())
                .then(|| std::mem::take(&mut inner.queue));
            let completion = self.shared.take_input(&mut inner.state);
            drop(inner);
            (completion, close_signal, queued, mode)
        };
        // Release any cancelled reader and the last sender outside the lock.
        if let HttpSendMode::Streaming { rx, .. } = mode
            && self.stream_rx.is_none()
        {
            self.stream_rx = rx;
        }
        input.finish();
        if let Some(rx) = &mut self.stream_rx {
            rx.close();
        }
        if let Some(close_signal) = close_signal {
            close_signal.send_replace(true);
        }
        drop(queued);
    }

    pub(crate) fn take_ready(&mut self) -> Option<AdmittedHttpOutboundEvent> {
        match self.poll_ready(None) {
            Poll::Ready(event) => event,
            Poll::Pending => None,
        }
    }

    #[cfg(test)]
    pub(crate) async fn wait_ready(&mut self) -> Option<AdmittedHttpOutboundEvent> {
        std::future::poll_fn(|cx| self.poll_ready(Some(cx))).await
    }

    /// Poll alongside application completion. `None` drains admitted events
    /// without registering. Transport retirement cancels the subscription;
    /// application settlement or cancellation still wakes the driver.
    pub(super) fn poll_ready(
        &mut self,
        cx: Option<&mut Context<'_>>,
    ) -> Poll<Option<AdmittedHttpOutboundEvent>> {
        // Clone before locking and drop the cancelled or superseded waiter
        // after unlocking: both operations can invoke executor code.
        let next = if self.stream_rx.is_none() {
            cx.as_ref().map(|cx| cx.waker().clone())
        } else {
            None
        };
        let mut inner = self.shared.events.lock();
        if inner.state.phase == HttpSendPhase::Retired {
            // No consumer remains. Leave queued payloads to buffer teardown.
            return Poll::Ready(None);
        }
        if let Some(event) = inner.queue.pop_front() {
            return Poll::Ready(Some(event));
        }

        if self.stream_rx.is_none() {
            match &mut inner.state.mode {
                HttpSendMode::Inline { reader, .. } => {
                    let previous = std::mem::replace(reader, next);
                    drop(inner);
                    drop(previous);
                    return Poll::Pending;
                },
                HttpSendMode::Streaming { rx, .. } => self.stream_rx = rx.take(),
                HttpSendMode::Closed => return Poll::Ready(None),
            }
        }
        drop(inner);
        let rx = self
            .stream_rx
            .as_mut()
            .expect("stream receiver transferred once");
        // Drain queued sends even if the task exhausted its cooperative budget.
        match rx.try_recv() {
            Ok(event) => Poll::Ready(Some(event)),
            Err(mpsc::error::TryRecvError::Empty) if let Some(cx) = cx => rx.poll_recv(cx),
            Err(_) => Poll::Ready(None),
        }
    }
}

impl Drop for HttpSendBuffer {
    fn drop(&mut self) {
        self.close(true);
    }
}

const fn terminal_or_trailers(expects_trailers: bool) -> HttpSendPhase {
    if expects_trailers {
        HttpSendPhase::Trailers
    } else {
        HttpSendPhase::Terminal
    }
}

/// What one outbound event costs against the connection's response budget.
///
/// A file pins a descriptor and at most one rolling buffer, not its length
/// on disk. Keep the descriptor floor even for empty ranges. Pathsend
/// reserves separately at open time, not when the app submits a path.
pub(crate) fn outbound_charge(event: &HttpOutboundEvent) -> Option<usize> {
    match event {
        HttpOutboundEvent::Body { body, .. } => Some(body.retained_len()),
        #[cfg(unix)]
        HttpOutboundEvent::ZeroCopySend { len, .. } => {
            Some((*len).clamp(QUEUED_FILE_SEGMENT_MIN_CHARGE, PATHSEND_READ_BUFFER_SIZE))
        },
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use std::future::poll_fn;
    use std::path::PathBuf;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::{Arc, Barrier};
    use std::task::{Context, Poll, Wake, Waker};

    use bytes::Bytes;
    use tokio::time::{Duration, timeout};

    use super::{
        CompleteResponse, CompleteSendOutcome, CompleteSendWaiter, HttpSendDisposition,
        HttpSendGate as _, HttpSendState,
    };
    use crate::bridge::{
        DisconnectWaiter, HTTP_ASGI_QUEUE_CAPACITY, HttpOutboundEvent, PayloadBytes,
        RequestInputShared, SendFailure,
    };
    use crate::http::header::ResponseConnectionDirective;
    use crate::http::response::ResponseByteBudget;
    use crate::http::types::{
        EarlyHintLinks, FinalResponseStatus, ResponseHeaders, ResponseTrailers, status_code,
    };
    use crate::runtime::ApplicationFailure;

    fn body_event(body: &'static [u8]) -> HttpOutboundEvent {
        HttpOutboundEvent::Body {
            body: PayloadBytes::from(Bytes::from_static(body)),
            more_body: true,
        }
    }

    fn final_body(body: &'static [u8]) -> HttpOutboundEvent {
        HttpOutboundEvent::Body {
            body: PayloadBytes::from(Bytes::from_static(body)),
            more_body: false,
        }
    }

    fn start_event(trailers: bool) -> HttpOutboundEvent {
        HttpOutboundEvent::Start {
            status: FinalResponseStatus::new(status_code::OK).expect("status is final"),
            headers: ResponseHeaders::new(),
            trailers,
            directive: ResponseConnectionDirective::default(),
        }
    }

    fn trailers_event(more_trailers: bool) -> HttpOutboundEvent {
        HttpOutboundEvent::Trailers {
            headers: ResponseTrailers::new(),
            more_trailers,
        }
    }

    struct FailureSignal(AtomicBool);

    impl ApplicationFailure for FailureSignal {
        fn application_failed(&self) {
            self.0.store(true, Ordering::Relaxed);
        }
    }

    #[rstest::rstest]
    #[case::start_only(false, false)]
    #[case::body_started(true, true)]
    fn failure_notification_preserves_the_response_commit_boundary(
        #[case] body_started: bool,
        #[case] expected_notification: bool,
        #[values(false, true)] after_driver_close: bool,
    ) {
        let signal = Arc::new(FailureSignal(AtomicBool::new(false)));
        let (send, buffer) = HttpSendState::with_control(
            None,
            Some(ResponseByteBudget::new(64)),
            Some(Arc::clone(&signal) as Arc<dyn ApplicationFailure>),
        );
        assert!(matches!(
            send.push_or_forward(start_event(false)),
            HttpSendDisposition::Buffered
        ));
        if body_started {
            assert_admitted(send.push_or_forward(body_event(b"body")));
            assert!(buffer.commit_output());
        }
        if after_driver_close {
            // A driver error can queue an empty 500 and cancel the app.
            // That cancellation must not withdraw the driver's own response.
            assert!(buffer.close_send_gate());
            drop(buffer);
            assert!(send.is_closed());
        }
        send.failure_notification()
            .expect("the response has a failure observer")
            .application_failed();
        assert_eq!(signal.0.load(Ordering::Relaxed), expected_notification);
        // The writer can have won the completion race before notifying
        // the HTTP side. That result still belongs to the original owner.
        send.shared.response_flushed();
        assert_eq!(
            matches!(
                send.shared.events.lock().state.producer,
                super::Producer::Flushed
            ),
            body_started
        );
    }

    #[rstest::rstest]
    #[case::application_failed(false)]
    #[case::retired(true)]
    #[tokio::test]
    async fn stalled_preparation_stops_before_work_resumes(#[case] retired: bool) {
        let signal = Arc::new(FailureSignal(AtomicBool::new(false)));
        let (send, buffer) = HttpSendState::with_control(
            None,
            None,
            Some(Arc::clone(&signal) as Arc<dyn ApplicationFailure>),
        );
        {
            let reader = Arc::new(ResponseReader {
                send: send.clone(),
                finished_input: None,
                woke: AtomicBool::new(false),
            });
            let waker = Waker::from(Arc::clone(&reader));
            let mut cx = Context::from_waker(&waker);
            let mut started = false;
            let mut work = std::pin::pin!(super::HttpSendBuffer::until_failed(
                Some(&buffer),
                poll_fn(|_| {
                    assert!(!started, "resumed work after cancellation");
                    started = true;
                    Poll::<()>::Pending
                })
            ));
            assert!(work.as_mut().poll(&mut cx).is_pending());
            if retired {
                buffer.retire();
            } else {
                send.failure_notification().unwrap().application_failed();
            }
            assert!(reader.woke.load(Ordering::SeqCst));
            drop(reader);
            assert_eq!(work.as_mut().poll(&mut cx), Poll::Ready(None));
        }
        let result = super::HttpSendBuffer::until_failed(Some(&buffer), async { true }).await;
        assert_eq!(result, None);
        if retired {
            assert!(!buffer.commit_output());
        }
        assert!(!signal.0.load(Ordering::Relaxed));
    }

    fn assert_admitted(disposition: HttpSendDisposition) {
        let admitted = matches!(
            &disposition,
            HttpSendDisposition::Buffered | HttpSendDisposition::Sent
        );
        drop(disposition);
        assert!(admitted);
    }

    fn fill_streaming_channel(send_state: &HttpSendState) {
        assert_admitted(send_state.push_or_forward(start_event(false)));
        assert_admitted(send_state.push_or_forward(body_event(b"inline")));
        assert_admitted(send_state.push_or_forward(body_event(b"streaming")));
        for _ in 0..HTTP_ASGI_QUEUE_CAPACITY - 1 {
            assert_admitted(send_state.push_or_forward(body_event(b"queued")));
        }
    }

    fn assert_body_event(event: super::AdmittedHttpOutboundEvent, expected: &[u8]) {
        match event.event {
            HttpOutboundEvent::Body { body, more_body } => {
                assert_eq!(body.as_ref(), expected);
                assert!(more_body);
            },
            other @ (HttpOutboundEvent::Start { .. }
            | HttpOutboundEvent::PathSend { .. }
            | HttpOutboundEvent::ZeroCopySend { .. }
            | HttpOutboundEvent::Trailers { .. }
            | HttpOutboundEvent::EarlyHint(_)) => {
                panic!("expected buffered HTTP body event, got {other:?}")
            },
        }
    }

    #[test]
    fn http_send_buffer_two_inline_then_bounded_channel() {
        let (send_state, mut send_buffer) = HttpSendState::new();
        assert!(matches!(
            send_state.push_or_forward(body_event(b"first")),
            HttpSendDisposition::Buffered
        ));
        assert!(matches!(
            send_state.push_or_forward(body_event(b"second")),
            HttpSendDisposition::Buffered
        ));

        assert_body_event(
            send_buffer
                .take_ready()
                .expect("first buffered event is available"),
            b"first",
        );
        assert_body_event(
            send_buffer
                .take_ready()
                .expect("second buffered event is available"),
            b"second",
        );
        assert!(
            send_buffer.take_ready().is_none(),
            "only the inline FIFO is populated before the third send"
        );

        assert!(matches!(
            send_state.push_or_forward(body_event(b"third")),
            HttpSendDisposition::Sent
        ));
        for _ in 0..HTTP_ASGI_QUEUE_CAPACITY - 1 {
            assert!(matches!(
                send_state.push_or_forward(body_event(b"queued")),
                HttpSendDisposition::Sent
            ));
        }
        assert!(matches!(
            send_state.push_or_forward(body_event(b"backpressured")),
            HttpSendDisposition::Backpressured(_)
        ));
        assert_body_event(
            send_buffer
                .take_ready()
                .expect("the streaming receiver owns the directly sent event"),
            b"third",
        );
    }

    #[test]
    fn a_third_event_starts_streaming_after_two_inline_events() {
        let (send_state, mut send_buffer) = HttpSendState::new();
        assert!(matches!(
            send_state.push_or_forward(body_event(b"one")),
            HttpSendDisposition::Buffered
        ));
        assert!(matches!(
            send_state.push_or_forward(body_event(b"two")),
            HttpSendDisposition::Buffered
        ));
        assert!(matches!(
            send_state.push_or_forward(body_event(b"live")),
            HttpSendDisposition::Sent
        ));
        assert_body_event(
            send_buffer.take_ready().expect("first inline event"),
            b"one",
        );
        assert_body_event(
            send_buffer.take_ready().expect("second inline event"),
            b"two",
        );
        assert_body_event(
            send_buffer
                .take_ready()
                .expect("the streaming receiver owns the directly sent event"),
            b"live",
        );
    }

    /// No send retains a sender clone — not an uncontended one, and not a
    /// backpressure waiter.
    ///
    /// This counts what is *held*, which a clone made and dropped inside one
    /// call would not show. That the uncontended path makes no clone at all is
    /// structural instead: `admit` pushes under the lock it already holds and
    /// clones only on the `Full` arm.
    #[test]
    fn no_send_retains_a_streaming_sender_clone() {
        let (send_state, mut send_buffer) = HttpSendState::new();
        assert!(matches!(
            send_state.push_or_forward(body_event(b"one")),
            HttpSendDisposition::Buffered
        ));
        assert!(matches!(
            send_state.push_or_forward(body_event(b"two")),
            HttpSendDisposition::Buffered
        ));
        assert!(matches!(
            send_state.push_or_forward(body_event(b"three")),
            HttpSendDisposition::Sent
        ));
        assert_body_event(
            send_buffer.take_ready().expect("first inline event"),
            b"one",
        );
        assert_body_event(
            send_buffer.take_ready().expect("second inline event"),
            b"two",
        );
        assert_body_event(
            send_buffer.take_ready().expect("first streaming event"),
            b"three",
        );

        let internal_count = || {
            let inner = send_state.shared.events.lock();
            match &inner.state.mode {
                super::HttpSendMode::Streaming { tx, .. } => tx.strong_count(),
                super::HttpSendMode::Inline { .. } | super::HttpSendMode::Closed => {
                    panic!("streaming mode was enabled")
                },
            }
        };
        assert_eq!(internal_count(), 1);
        for _ in 0..HTTP_ASGI_QUEUE_CAPACITY {
            assert!(matches!(
                send_state.push_or_forward(body_event(b"queued")),
                HttpSendDisposition::Sent
            ));
            assert_eq!(internal_count(), 1, "an uncontended send retains no clone");
        }

        let HttpSendDisposition::Backpressured(waiter) =
            send_state.push_or_forward(body_event(b"waiting"))
        else {
            panic!("a full channel creates a backpressure waiter")
        };
        assert_eq!(internal_count(), 1, "the waiter owns no sender clone");
        drop(waiter);
        assert_eq!(internal_count(), 1);
    }

    fn complete(bytes: &'static [u8]) -> CompleteResponse {
        CompleteResponse {
            status: FinalResponseStatus::new(status_code::OK).unwrap(),
            headers: ResponseHeaders::new(),
            directive: ResponseConnectionDirective::default(),
            body: Bytes::from_static(bytes).into(),
        }
    }

    #[expect(
        clippy::unnecessary_box_returns,
        reason = "the test exercises the boxed waiter returned to the caller"
    )]
    fn deferred_complete(send: &HttpSendState, bytes: &'static [u8]) -> Box<CompleteSendWaiter> {
        let CompleteSendOutcome::Backpressured(response) = send.try_push_complete(complete(bytes))
        else {
            panic!("expected a deferred response")
        };
        response
    }

    #[test]
    fn a_body_before_start_is_not_an_early_hint() {
        let (send, mut buffer) = HttpSendState::new();
        assert_admitted(send.push_or_forward(body_event(b"wrong order")));
        assert!(buffer.take_ready().is_some());
        assert!(matches!(
            send.try_push_complete(complete(b"data")),
            CompleteSendOutcome::Rejected(SendFailure::ResponseStarted)
        ));
        assert!(buffer.take_ready().is_none());
    }

    #[test]
    fn complete_after_hints_immediately_takes_available_stream_slots() {
        let (send, mut buffer) = HttpSendState::new();
        for _ in 0..3 {
            assert_admitted(
                send.push_or_forward(HttpOutboundEvent::EarlyHint(EarlyHintLinks::new(vec![]))),
            );
        }
        assert!(matches!(
            send.try_push_complete(complete(b"done")),
            CompleteSendOutcome::Sent
        ));
        assert!(send.is_closed());
        for _ in 0..3 {
            assert!(matches!(
                buffer.take_ready().unwrap().event,
                HttpOutboundEvent::EarlyHint(_)
            ));
        }
        assert!(matches!(
            buffer.take_ready().unwrap().event,
            HttpOutboundEvent::Start { .. }
        ));
        assert!(matches!(buffer.take_ready().unwrap().event,
            HttpOutboundEvent::Body { body, more_body: false } if body.as_slice() == b"done"));
    }

    #[tokio::test]
    async fn complete_after_hints_waits_for_both_stream_slots() {
        let budget = ResponseByteBudget::new(4);
        let (send, mut buffer) = HttpSendState::with_response_budget(budget.clone());
        for _ in 0..HTTP_ASGI_QUEUE_CAPACITY + 2 {
            assert_admitted(
                send.push_or_forward(HttpOutboundEvent::EarlyHint(EarlyHintLinks::new(vec![]))),
            );
        }
        let mut attempt = Box::pin(deferred_complete(&send, b"ok").send());
        // Consume two inline hints and just one channel item.
        for _ in 0..3 {
            assert!(buffer.take_ready().is_some());
        }
        assert!(
            poll_fn(|cx| Poll::Ready(attempt.as_mut().poll(cx)))
                .await
                .is_pending()
        );
        assert_eq!(budget.available(), 4, "no byte credit behind a full queue");
        assert!(buffer.take_ready().is_some());
        assert_eq!(
            timeout(Duration::from_secs(1), attempt).await.unwrap(),
            Ok(())
        );
        assert_eq!(budget.available(), 2);
        assert!(send.is_closed());
    }

    #[tokio::test]
    async fn complete_waiter_loses_to_a_start_or_retirement_without_spending_credit() {
        let budget = ResponseByteBudget::new(4);
        let _held = budget.try_acquire(4).unwrap();
        for retire in [false, true] {
            let (send, mut buffer) = HttpSendState::with_response_budget(budget.clone());
            let mut attempt = Box::pin(deferred_complete(&send, b"oversized").send());
            assert!(
                poll_fn(|cx| Poll::Ready(attempt.as_mut().poll(cx)))
                    .await
                    .is_pending()
            );
            assert!(buffer.take_ready().is_none());
            if retire {
                buffer.retire();
            } else {
                assert_admitted(send.push_or_forward(start_event(false)));
                assert!(matches!(
                    buffer.take_ready().unwrap().event,
                    HttpOutboundEvent::Start { .. }
                ));
            }
            let expected = if retire {
                SendFailure::Closed
            } else {
                SendFailure::ResponseStarted
            };
            assert_eq!(
                timeout(Duration::from_secs(1), attempt).await.unwrap(),
                Err(expected)
            );
            assert!(matches!(
                send.try_push_complete(complete(b"data")),
                CompleteSendOutcome::Rejected(reason) if reason == expected
            ));
            assert!(buffer.take_ready().is_none());
        }
    }

    #[tokio::test]
    async fn cancelling_a_complete_send_leaves_the_prefix_available_for_a_short_response() {
        let budget = ResponseByteBudget::with_prefix(16, 4);
        let _held = budget.try_acquire(8).unwrap();
        let (send, mut buffer) = HttpSendState::with_response_budget(budget);
        let mut attempt = Box::pin(deferred_complete(&send, b"oversized response").send());
        assert!(
            poll_fn(|cx| Poll::Ready(attempt.as_mut().poll(cx)))
                .await
                .is_pending()
        );
        drop(attempt);
        assert!(buffer.take_ready().is_none());
        let short = deferred_complete(&send, b"done");
        assert_eq!(
            timeout(Duration::from_secs(1), short.send()).await.unwrap(),
            Ok(())
        );
        assert!(matches!(
            buffer.take_ready().unwrap().event,
            HttpOutboundEvent::Start { .. }
        ));
        let body = buffer.take_ready().unwrap();
        assert!(body.credit.is_some());
        assert!(
            matches!(body.event, HttpOutboundEvent::Body { body, more_body: false } if body.as_slice() == b"done")
        );
        assert!(send.is_closed());
    }

    #[tokio::test]
    async fn a_former_sibling_cannot_occupy_both_prefixes_after_taking_over() {
        let budget = ResponseByteBudget::with_prefix(16, 4);
        let first = budget.try_acquire(8).unwrap();
        let (second, _buffer) = HttpSendState::with_response_budget(budget.clone());
        assert_admitted(second.push_or_forward(start_event(false)));
        assert!(second.send_waiting(body_event(b"1234")).await);
        drop(first);
        assert_admitted(second.push_or_forward(body_event(b"abcdefgh")));
        let mut tail = Box::pin(second.send_waiting(final_body(b"!")));
        assert!(
            poll_fn(|cx| Poll::Ready(tail.as_mut().poll(cx)))
                .await
                .is_pending()
        );
        let (third, _third_buffer) = HttpSendState::with_response_budget(budget);
        assert_admitted(third.push_or_forward(start_event(false)));
        assert!(
            timeout(
                Duration::from_secs(1),
                third.send_waiting(final_body(b"done"))
            )
            .await
            .unwrap()
        );
    }

    #[tokio::test]
    async fn delayed_prefix_cannot_be_spent_after_another_sender_commits() {
        let budget = ResponseByteBudget::with_prefix(16, 4);
        let bulk = budget.try_acquire(8).unwrap();
        let (send, _buffer) = HttpSendState::with_response_budget(budget.clone());
        assert_admitted(send.push_or_forward(start_event(false)));
        // Both senders qualified before either committed to the ASGI queue.
        let first = send
            .admit_after_backpressure(body_event(b"123"))
            .await
            .unwrap();
        let last = send
            .admit_after_backpressure(final_body(b"45"))
            .await
            .unwrap();
        assert_admitted(send.try_forward(first));
        let HttpSendDisposition::Backpressured(waiter) = send.try_forward(last) else {
            panic!("response would spend more than its prefix")
        };
        let mut retry = Box::pin(waiter.send());
        assert!(
            poll_fn(|cx| Poll::Ready(retry.as_mut().poll(cx)))
                .await
                .is_pending()
        );
        assert_eq!(budget.available(), 5);
        drop(bulk);
        assert!(retry.await);
    }

    #[tokio::test]
    async fn a_reserved_channel_slot_does_not_authorize_stale_prefix_credit() {
        let budget = ResponseByteBudget::with_prefix(16, 4);
        let ordinary = budget.try_acquire(8).unwrap();
        let (send, mut buffer) = HttpSendState::with_response_budget(budget.clone());
        assert_admitted(send.push_or_forward(start_event(false)));
        for _ in 0..=HTTP_ASGI_QUEUE_CAPACITY {
            assert_admitted(send.push_or_forward(body_event(b"")));
        }
        let mut first = std::pin::pin!(send.send_waiting(body_event(b"123")));
        let mut last = std::pin::pin!(send.send_waiting(final_body(b"45")));
        let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
        assert!(first.as_mut().poll(&mut cx).is_pending());
        assert!(last.as_mut().poll(&mut cx).is_pending());
        assert_eq!(budget.available(), 3);
        // Drain both inline events and free a channel slot for each sender.
        for _ in 0..4 {
            assert!(buffer.take_ready().is_some());
        }
        assert_eq!(first.as_mut().poll(&mut cx), Poll::Ready(true));
        assert!(last.as_mut().poll(&mut cx).is_pending());
        assert_eq!(budget.available(), 5);
        assert!(!send.is_closed());
        drop(ordinary);
        assert!(last.await);
        assert!(send.is_closed());
    }

    struct ResponseReader {
        send: HttpSendState,
        finished_input: Option<Arc<RequestInputShared>>,
        woke: AtomicBool,
    }

    impl Wake for ResponseReader {
        fn wake(self: Arc<Self>) {
            assert!(self.send.shared.events.try_lock().is_some());
            if let Some(input) = &self.finished_input {
                assert!(input.response_finished());
            }
            self.woke.store(true, Ordering::SeqCst);
        }
    }

    impl Drop for ResponseReader {
        fn drop(&mut self) {
            assert!(self.send.shared.events.try_lock().is_some());
        }
    }

    #[test]
    fn complete_response_wakes_the_latest_reader_after_finishing_input() {
        let input = Arc::new(RequestInputShared::default());
        let (send, mut buffer) = HttpSendState::with_control(Some(Arc::clone(&input)), None, None);
        let reader = Arc::new(ResponseReader {
            send: send.clone(),
            finished_input: Some(input),
            woke: AtomicBool::new(false),
        });
        {
            assert!(
                buffer
                    .poll_ready(Some(&mut Context::from_waker(Waker::noop())))
                    .is_pending()
            );
            let waker = Waker::from(Arc::clone(&reader));
            let mut cx = Context::from_waker(&waker);
            assert!(buffer.poll_ready(Some(&mut cx)).is_pending());
            std::thread::spawn(move || {
                assert!(matches!(
                    send.try_push_complete(complete(b"done")),
                    CompleteSendOutcome::Sent
                ));
            })
            .join()
            .unwrap();
            assert!(reader.woke.load(Ordering::SeqCst));
            drop(reader);
            assert!(
                matches!(buffer.poll_ready(Some(&mut cx)), Poll::Ready(Some(event)) if matches!(event.event, HttpOutboundEvent::Start { .. }))
            );
        }
        assert!(matches!(
            buffer.take_ready().unwrap().event,
            HttpOutboundEvent::Body {
                more_body: false,
                ..
            }
        ));
    }

    #[rstest::rstest]
    fn cancelled_reader_is_released_on_repoll_drain_or_teardown(
        #[values(false, true)] retire: bool,
    ) {
        let (send, mut buffer) = HttpSendState::new();
        let register = |buffer: &mut super::HttpSendBuffer| {
            let reader = Arc::new(ResponseReader {
                send: send.clone(),
                finished_input: None,
                woke: AtomicBool::new(false),
            });
            let weak = Arc::downgrade(&reader);
            let waker = Waker::from(reader);
            assert!(
                buffer
                    .poll_ready(Some(&mut Context::from_waker(&waker)))
                    .is_pending()
            );
            weak
        };
        let first = register(&mut buffer);
        let second = register(&mut buffer);
        assert!(first.upgrade().is_none());
        assert!(buffer.take_ready().is_none());
        assert!(second.upgrade().is_none());
        let last = register(&mut buffer);
        if retire {
            buffer.retire();
            assert!(last.upgrade().is_none());
            assert!(matches!(
                buffer.poll_ready(Some(&mut Context::from_waker(Waker::noop()))),
                Poll::Ready(None)
            ));
        } else {
            drop(buffer);
        }
        assert!(last.upgrade().is_none());
        assert!(send.is_closed());
    }

    #[tokio::test]
    async fn a_byte_blocked_send_wakes_the_consumer_when_it_starts_streaming() {
        // The inline FIFO holds two events, so the third installs the
        // streaming channel. Reaching that transition from the byte-budget
        // waiter — rather than from an uncontended send — is the case that
        // used to install the channel without publishing a wakeup, parking
        // the consumer in `wait_ready` forever while the app stayed alive.
        let budget = ResponseByteBudget::new(4);
        let (send_state, mut send_buffer) = HttpSendState::with_response_budget(budget);
        for body in [b"aa", b"bb"] {
            assert!(matches!(
                send_state.push_or_forward(body_event(body)),
                HttpSendDisposition::Buffered
            ));
        }

        let HttpSendDisposition::Backpressured(waiter) =
            send_state.push_or_forward(body_event(b"cc"))
        else {
            panic!("the third body waits for the exhausted byte budget")
        };
        let mut blocked = std::pin::pin!(waiter.send());
        assert!(
            blocked
                .as_mut()
                .poll(&mut Context::from_waker(Waker::noop()))
                .is_pending()
        );

        // Hold both permits while arming the reader. A timeout alone can
        // re-poll a forgotten waiter and hide a missed wake.
        let first = send_buffer.take_ready().expect("the first inline event");
        let second = send_buffer.take_ready().expect("the second inline event");
        let reader = Arc::new(ResponseReader {
            send: send_state,
            finished_input: None,
            woke: AtomicBool::new(false),
        });
        let waker = Waker::from(Arc::clone(&reader));
        assert!(
            send_buffer
                .poll_ready(Some(&mut Context::from_waker(&waker)))
                .is_pending()
        );
        drop((first, second));
        assert_eq!(
            blocked
                .as_mut()
                .poll(&mut Context::from_waker(Waker::noop())),
            Poll::Ready(true)
        );
        assert!(reader.woke.load(Ordering::SeqCst));
        drop(reader);
        assert_body_event(send_buffer.take_ready().unwrap(), b"cc");
    }

    #[test]
    fn unbounded_sends_never_arm_a_close_signal() {
        let (send_state, _send_buffer) = HttpSendState::new();
        assert!(
            send_state.shared.events.lock().state.close_signal.is_none(),
            "unbounded HTTP/1 sends have no byte waiter to wake"
        );
    }

    #[tokio::test]
    async fn closing_before_a_byte_waiter_arms_observes_closed() {
        let budget = ResponseByteBudget::new(1);
        let (send_state, mut send_buffer) = HttpSendState::with_response_budget(budget);
        assert!(matches!(
            send_state.push_or_forward(body_event(b"a")),
            HttpSendDisposition::Buffered
        ));
        let _retained = send_buffer
            .take_ready()
            .expect("the budget-filling body is admitted");
        let HttpSendDisposition::Backpressured(waiter) =
            send_state.push_or_forward(body_event(b"b"))
        else {
            panic!("the second body waits for byte credit")
        };

        send_buffer.close_outbound();
        assert!(
            send_state.shared.events.lock().state.close_signal.is_none(),
            "closing before the wait leaves no signal to allocate"
        );
        assert!(
            !timeout(Duration::from_secs(1), waiter.send())
                .await
                .expect("a waiter started after close returns immediately"),
            "a closed request does not acquire a byte permit"
        );
    }

    #[tokio::test]
    async fn closing_after_arming_wakes_all_byte_waiters() {
        let budget = ResponseByteBudget::new(1);
        let (send_state, mut send_buffer) = HttpSendState::with_response_budget(budget);
        assert!(matches!(
            send_state.push_or_forward(body_event(b"a")),
            HttpSendDisposition::Buffered
        ));
        let _retained = send_buffer
            .take_ready()
            .expect("the budget-filling body is admitted");

        let mut blocked = Vec::new();
        for body in [b"b", b"c", b"d"] {
            let HttpSendDisposition::Backpressured(waiter) =
                send_state.push_or_forward(body_event(body))
            else {
                panic!("every body waits for the exhausted byte budget")
            };
            blocked.push(tokio::spawn(waiter.send()));
        }
        tokio::task::yield_now().await;
        assert!(
            send_state.shared.events.lock().state.close_signal.is_some(),
            "the first blocked byte acquisition arms the shared close signal"
        );

        send_buffer.close_outbound();
        for waiter in blocked {
            assert!(
                !timeout(Duration::from_secs(1), waiter)
                    .await
                    .expect("closure wakes every byte waiter")
                    .expect("waiter task joins"),
                "a byte waiter cannot send after close"
            );
        }
    }

    #[tokio::test]
    async fn closing_streaming_output_wakes_a_blocked_sender_and_retains_accepted_events() {
        let (send_state, mut send_buffer) = HttpSendState::new();
        assert!(matches!(
            send_state.push_or_forward(body_event(b"one")),
            HttpSendDisposition::Buffered
        ));
        assert!(matches!(
            send_state.push_or_forward(body_event(b"two")),
            HttpSendDisposition::Buffered
        ));
        assert!(matches!(
            send_state.push_or_forward(body_event(b"three")),
            HttpSendDisposition::Sent
        ));
        for expected in [b"one".as_slice(), b"two", b"three"] {
            assert_body_event(send_buffer.take_ready().expect("initial event"), expected);
        }

        for _ in 0..HTTP_ASGI_QUEUE_CAPACITY {
            assert!(matches!(
                send_state.push_or_forward(body_event(b"accepted")),
                HttpSendDisposition::Sent
            ));
        }
        let HttpSendDisposition::Backpressured(waiter) =
            send_state.push_or_forward(body_event(b"blocked"))
        else {
            panic!("the full streaming channel backpressures one sender")
        };
        let blocked = tokio::spawn(async move { waiter.send().await });
        tokio::task::yield_now().await;
        assert!(!blocked.is_finished());

        send_buffer.close_outbound();
        assert!(
            !timeout(Duration::from_secs(1), blocked)
                .await
                .expect("closing a full streaming output wakes the blocked sender")
                .expect("blocked send task completes"),
            "receiver closure wakes the blocked send with SendAfterClose"
        );
        assert!(matches!(
            send_state.push_or_forward(body_event(b"late")),
            HttpSendDisposition::Closed
        ));

        for _ in 0..HTTP_ASGI_QUEUE_CAPACITY {
            assert_body_event(
                send_buffer
                    .take_ready()
                    .expect("an event accepted before close remains visible"),
                b"accepted",
            );
        }
        assert!(send_buffer.take_ready().is_none());
    }

    #[tokio::test]
    async fn response_byte_credit_blocks_until_written_bytes_are_released() {
        let budget = ResponseByteBudget::new(64 * 1024);
        let (send_state, mut send_buffer) = HttpSendState::with_response_budget(budget);

        assert!(matches!(
            send_state.push_or_forward(HttpOutboundEvent::Body {
                body: PayloadBytes::from(Bytes::from(vec![b'a'; 64 * 1024])),
                more_body: true,
            }),
            HttpSendDisposition::Buffered
        ));
        let mut first = send_buffer
            .take_ready()
            .expect("the budget-filling body is admitted");
        let HttpSendDisposition::Backpressured(waiter) =
            send_state.push_or_forward(HttpOutboundEvent::Body {
                body: PayloadBytes::from(Bytes::from(vec![b'b'; 64 * 1024])),
                more_body: true,
            })
        else {
            panic!("the next body must wait behind a full byte budget")
        };

        let blocked = tokio::spawn(waiter.send());
        tokio::task::yield_now().await;
        assert!(!blocked.is_finished(), "no byte credit is available yet");
        assert!(
            send_state.shared.events.lock().state.close_signal.is_some(),
            "a blocked byte acquisition arms the close signal"
        );

        first
            .credit
            .as_mut()
            .expect("body carries its response byte credit")
            .release_written(64 * 1024);
        assert!(
            timeout(Duration::from_secs(1), blocked)
                .await
                .expect("one released DATA frame wakes one sender")
                .expect("sender task joins"),
            "the released credit admits exactly the waiting send"
        );
    }

    #[tokio::test]
    async fn one_oversized_body_occupies_the_full_response_budget() {
        let budget = ResponseByteBudget::new(64 * 1024);
        let (send_state, mut send_buffer) = HttpSendState::with_response_budget(budget);

        assert!(matches!(
            send_state.push_or_forward(HttpOutboundEvent::Body {
                body: PayloadBytes::from(Bytes::from(vec![b'a'; 128 * 1024])),
                more_body: true,
            }),
            HttpSendDisposition::Buffered
        ));
        let first = send_buffer
            .take_ready()
            .expect("one oversized event is admitted");
        assert!(matches!(
            send_state.push_or_forward(body_event(b"later")),
            HttpSendDisposition::Backpressured(_)
        ));
        drop(first);
        assert_eq!(
            send_state
                .budget
                .as_ref()
                .expect("bounded state retains its byte budget")
                .available(),
            64 * 1024
        );
    }

    #[tokio::test]
    async fn dropping_a_request_buffer_wakes_a_byte_blocked_send() {
        let budget = ResponseByteBudget::new(64);
        let (send_state, mut send_buffer) = HttpSendState::with_response_budget(budget);
        assert!(matches!(
            send_state.push_or_forward(HttpOutboundEvent::Body {
                body: PayloadBytes::from(Bytes::from(vec![b'a'; 64])),
                more_body: true,
            }),
            HttpSendDisposition::Buffered
        ));
        let _retained = send_buffer
            .take_ready()
            .expect("the first body keeps the full budget");
        let HttpSendDisposition::Backpressured(waiter) =
            send_state.push_or_forward(HttpOutboundEvent::Body {
                body: PayloadBytes::from(Bytes::from_static(b"next")),
                more_body: true,
            })
        else {
            panic!("the second body waits for byte credit")
        };
        let blocked = tokio::spawn(waiter.send());
        tokio::task::yield_now().await;
        assert!(!blocked.is_finished());
        assert!(send_state.shared.events.lock().state.close_signal.is_some());

        drop(send_buffer);
        assert!(
            !timeout(Duration::from_secs(1), blocked)
                .await
                .expect("connection teardown wakes byte waiter")
                .expect("waiter task joins"),
            "a torn-down request must not leave an ASGI send waiting for credit"
        );
    }

    #[test]
    fn dropping_request_buffer_releases_inline_credit_with_retained_sender() {
        let budget = ResponseByteBudget::new(64);
        let (send, buffer) = HttpSendState::with_response_budget(budget.clone());
        assert!(matches!(
            send.push_or_forward(HttpOutboundEvent::Body {
                body: Bytes::from(vec![0x61; 64]).into(),
                more_body: true,
            }),
            HttpSendDisposition::Buffered
        ));
        assert_eq!(budget.available(), 0);
        drop(buffer);
        assert!(send.is_closed());
        assert_eq!(budget.available(), 64);
    }

    #[test]
    fn terminal_body_closes_gate_in_inline_and_streaming_modes() {
        let (inline_state, mut inline_buffer) = HttpSendState::new();
        assert_admitted(inline_state.push_or_forward(start_event(false)));
        assert_admitted(inline_state.push_or_forward(final_body(b"done")));
        assert!(!inline_state.take_buffered_request());
        assert!(inline_buffer.take_ready().is_some());
        assert!(inline_buffer.take_ready().is_some());
        assert!(matches!(
            inline_state.push_or_forward(final_body(b"late")),
            HttpSendDisposition::Closed
        ));

        let (stream_state, mut stream_buffer) = HttpSendState::new();
        assert_admitted(stream_state.push_or_forward(start_event(false)));
        assert_admitted(stream_state.push_or_forward(body_event(b"one")));
        assert_admitted(stream_state.push_or_forward(final_body(b"done")));
        assert!(!stream_state.take_buffered_request());
        for _ in 0..3 {
            assert!(stream_buffer.take_ready().is_some());
        }
        assert!(matches!(
            stream_state.push_or_forward(final_body(b"late")),
            HttpSendDisposition::Closed
        ));
    }

    #[test]
    fn terminal_gate_is_visible_under_concurrent_sender_contention() {
        let (send_state, _send_buffer) = HttpSendState::new();
        assert_admitted(send_state.push_or_forward(start_event(false)));
        assert_admitted(send_state.push_or_forward(final_body(b"done")));
        let barrier = Arc::new(Barrier::new(21));
        let mut threads = Vec::new();
        for _ in 0..20 {
            let state = send_state.clone();
            let barrier = Arc::clone(&barrier);
            threads.push(std::thread::spawn(move || {
                barrier.wait();
                matches!(
                    state.push_or_forward(final_body(b"late")),
                    HttpSendDisposition::Closed
                )
            }));
        }
        barrier.wait();
        for thread in threads {
            assert!(thread.join().expect("sender thread joins"));
        }
    }

    #[test]
    fn declared_trailers_keep_gate_open_until_final_trailers() {
        let (send_state, _send_buffer) = HttpSendState::new();
        let fired = Arc::new(AtomicBool::new(false));
        let flag = Arc::clone(&fired);
        let _registration = send_state.register_finish_waiter(DisconnectWaiter::Flag(flag));
        for event in [
            start_event(true),
            final_body(b"done"),
            trailers_event(true),
            trailers_event(false),
        ] {
            assert!(!fired.load(Ordering::SeqCst));
            assert_admitted(send_state.push_or_forward(event));
        }
        assert!(fired.load(Ordering::SeqCst));
        assert!(
            send_state
                .register_finish_waiter(DisconnectWaiter::Flag(Arc::default()))
                .is_none()
        );
        for event in [trailers_event(false), final_body(b"late")] {
            assert!(matches!(
                send_state.push_or_forward(event),
                HttpSendDisposition::Closed
            ));
        }
    }

    #[test]
    fn pathsend_closes_only_without_declared_trailers() {
        let pathsend = || HttpOutboundEvent::PathSend {
            written: None,
            path: PathBuf::from("/tmp/h2corn-phase-test"),
        };
        let (plain_state, _plain_buffer) = HttpSendState::new();
        assert_admitted(plain_state.push_or_forward(start_event(false)));
        assert_admitted(plain_state.push_or_forward(pathsend()));
        assert!(matches!(
            plain_state.push_or_forward(final_body(b"late")),
            HttpSendDisposition::Closed
        ));

        let (trailer_state, _trailer_buffer) = HttpSendState::new();
        assert_admitted(trailer_state.push_or_forward(start_event(true)));
        assert_admitted(trailer_state.push_or_forward(pathsend()));
        assert_admitted(trailer_state.push_or_forward(trailers_event(false)));
        assert!(matches!(
            trailer_state.push_or_forward(trailers_event(false)),
            HttpSendDisposition::Closed
        ));
    }

    #[cfg(unix)]
    #[test]
    fn zerocopysend_respects_more_body_and_declared_trailers() {
        use std::fs::File;

        let segment = |more_body| HttpOutboundEvent::ZeroCopySend {
            written: None,
            file: File::open("/dev/null").expect("null device opens"),
            start: 0,
            len: 0,
            more_body,
        };
        let (plain_state, _plain_buffer) = HttpSendState::new();
        assert_admitted(plain_state.push_or_forward(start_event(false)));
        assert_admitted(plain_state.push_or_forward(segment(true)));
        assert_admitted(plain_state.push_or_forward(segment(false)));
        assert!(matches!(
            plain_state.push_or_forward(final_body(b"late")),
            HttpSendDisposition::Closed
        ));

        let (trailer_state, _trailer_buffer) = HttpSendState::new();
        assert_admitted(trailer_state.push_or_forward(start_event(true)));
        assert_admitted(trailer_state.push_or_forward(segment(false)));
        assert_admitted(trailer_state.push_or_forward(trailers_event(false)));
        assert!(matches!(
            trailer_state.push_or_forward(final_body(b"late")),
            HttpSendDisposition::Closed
        ));
    }

    #[tokio::test]
    async fn backpressured_terminal_admission_publishes_before_success_returns() {
        let (send_state, mut send_buffer) = HttpSendState::new();
        fill_streaming_channel(&send_state);
        let HttpSendDisposition::Backpressured(waiter) =
            send_state.push_or_forward(final_body(b"done"))
        else {
            panic!("terminal event waits for channel capacity")
        };
        let terminal = tokio::spawn(waiter.send());
        for _ in 0..3 {
            assert!(send_buffer.take_ready().is_some());
        }
        assert!(terminal.await.expect("terminal waiter joins"));
        assert!(!send_state.take_buffered_request());
        assert!(matches!(
            send_state.push_or_forward(body_event(b"late")),
            HttpSendDisposition::Closed
        ));
    }

    #[tokio::test]
    async fn cancelled_terminal_waiter_does_not_close_gate() {
        let (send_state, mut send_buffer) = HttpSendState::new();
        fill_streaming_channel(&send_state);
        let HttpSendDisposition::Backpressured(waiter) =
            send_state.push_or_forward(final_body(b"cancelled"))
        else {
            panic!("terminal event waits for channel capacity")
        };
        let mut send = Box::pin(waiter.send());
        let poll = poll_fn(|cx| Poll::Ready(send.as_mut().poll(cx))).await;
        assert!(poll.is_pending(), "terminal sender is waiting for capacity");
        drop(send);
        for _ in 0..3 {
            assert!(send_buffer.take_ready().is_some());
        }
        assert!(send_state.take_buffered_request());
        assert_admitted(send_state.push_or_forward(body_event(b"still open")));
    }

    #[tokio::test]
    async fn terminal_admission_wakes_existing_capacity_waiters() {
        let (send_state, mut send_buffer) = HttpSendState::new();
        fill_streaming_channel(&send_state);
        let HttpSendDisposition::Backpressured(terminal) =
            send_state.push_or_forward(final_body(b"done"))
        else {
            panic!("terminal event waits for channel capacity")
        };
        let terminal = tokio::spawn(terminal.send());
        tokio::task::yield_now().await;
        let mut later = Vec::new();
        for _ in 0..3 {
            let HttpSendDisposition::Backpressured(waiter) =
                send_state.push_or_forward(body_event(b"later"))
            else {
                panic!("later event waits for channel capacity")
            };
            later.push(tokio::spawn(waiter.send()));
        }
        tokio::task::yield_now().await;
        for _ in 0..3 {
            assert!(send_buffer.take_ready().is_some());
        }
        assert!(terminal.await.expect("terminal waiter joins"));
        assert!(!send_state.take_buffered_request());
        for waiter in later {
            assert!(
                !timeout(Duration::from_secs(1), waiter)
                    .await
                    .expect("logical closure wakes capacity waiter")
                    .expect("capacity waiter joins")
            );
        }
    }

    #[test]
    fn terminal_gate_short_circuits_exhausted_byte_budget() {
        let budget = ResponseByteBudget::new(1);
        let (send_state, mut send_buffer) = HttpSendState::with_response_budget(budget);
        assert_admitted(send_state.push_or_forward(start_event(false)));
        assert_admitted(send_state.push_or_forward(body_event(b"x")));
        let _retained = send_buffer.take_ready().expect("start remains queued");
        let _retained = send_buffer.take_ready().expect("body retains credit");
        assert_admitted(send_state.push_or_forward(final_body(b"")));
        assert!(matches!(
            send_state.push_or_forward(body_event(b"charged")),
            HttpSendDisposition::Closed
        ));
    }

    #[tokio::test]
    async fn terminal_admission_wakes_byte_budget_waiters() {
        let budget = ResponseByteBudget::new(1);
        let (send_state, mut send_buffer) = HttpSendState::with_response_budget(budget);
        assert_admitted(send_state.push_or_forward(start_event(false)));
        assert_admitted(send_state.push_or_forward(body_event(b"x")));
        let _start = send_buffer.take_ready().expect("start remains queued");
        let _retained = send_buffer.take_ready().expect("body retains credit");
        let HttpSendDisposition::Backpressured(waiter) =
            send_state.push_or_forward(body_event(b"blocked"))
        else {
            panic!("charged event waits for byte credit")
        };
        let blocked = tokio::spawn(waiter.send());
        tokio::task::yield_now().await;
        assert_admitted(send_state.push_or_forward(final_body(b"")));
        assert!(
            !timeout(Duration::from_secs(1), blocked)
                .await
                .expect("logical closure wakes byte waiter")
                .expect("byte waiter joins")
        );
    }

    #[tokio::test]
    async fn logical_close_does_not_resolve_the_request_finished_waiters() {
        // An error may close the send gate without any terminal ASGI event.
        // In that case only driver teardown can complete the exchange.
        let (send_state, mut send_buffer) = HttpSendState::new();
        send_buffer.close_send_gate();
        assert!(send_state.is_closed(), "the gate is shut");
        assert!(
            send_state.take_buffered_request(),
            "closing send admission must not retire buffered input"
        );

        // Registered *after* logical closure: this is the arm that decides
        // whether shutting the gate counts as "finished". It must not.
        let fired = Arc::new(AtomicBool::new(false));
        let flag = Arc::clone(&fired);
        let _registration = send_state.register_finish_waiter(DisconnectWaiter::Flag(flag));
        assert!(
            !fired.load(Ordering::SeqCst),
            "a closed send gate is not a finished request"
        );

        send_buffer.close_outbound();
        assert!(
            fired.load(Ordering::SeqCst),
            "physical closure finishes the request"
        );
    }

    #[test]
    fn finished_waiter_removal_preserves_other_observers() {
        let (send_state, mut send_buffer) = HttpSendState::new();
        let cancelled = Arc::new(AtomicBool::new(false));
        let active = Arc::new(AtomicBool::new(false));
        let flag = Arc::clone(&cancelled);
        let first = send_state.register_finish_waiter(DisconnectWaiter::Flag(flag));
        drop(first);
        let flag = Arc::clone(&active);
        let second = send_state.register_finish_waiter(DisconnectWaiter::Flag(flag));

        send_buffer.close_outbound();
        drop(second);
        assert!(!cancelled.load(Ordering::SeqCst));
        assert!(active.load(Ordering::SeqCst));
    }

    #[test]
    fn finished_waiter_cancellation_races_with_completion() {
        for _ in 0..100 {
            let (send_state, mut send_buffer) = HttpSendState::new();
            let active = Arc::new(AtomicBool::new(false));
            let flag = Arc::clone(&active);
            let retained = send_state.register_finish_waiter(DisconnectWaiter::Flag(flag));
            let discarded =
                send_state.register_finish_waiter(DisconnectWaiter::Flag(Arc::default()));
            let barrier = Arc::new(Barrier::new(2));
            std::thread::scope(|scope| {
                let other_barrier = Arc::clone(&barrier);
                scope.spawn(move || {
                    other_barrier.wait();
                    drop(discarded);
                });
                barrier.wait();
                send_buffer.close_outbound();
            });
            assert!(active.load(Ordering::SeqCst));
            drop(retained);
        }
    }

    #[test]
    fn finished_waiter_registration_races_with_completion() {
        for _ in 0..100 {
            let (send_state, mut send_buffer) = HttpSendState::new();
            let fired = Arc::new(AtomicBool::new(false));
            let flag = Arc::clone(&fired);
            let barrier = Arc::new(Barrier::new(2));
            std::thread::scope(|scope| {
                let other_barrier = Arc::clone(&barrier);
                let registration = scope.spawn(move || {
                    other_barrier.wait();
                    send_state.register_finish_waiter(DisconnectWaiter::Flag(flag))
                });
                barrier.wait();
                send_buffer.close_outbound();
                let registration = registration.join().unwrap();
                assert_eq!(fired.load(Ordering::SeqCst), registration.is_some());
            });
        }
    }

    #[tokio::test]
    async fn cancelled_byte_budget_terminal_waiter_does_not_close_gate() {
        let budget = ResponseByteBudget::new(1);
        let (send_state, mut send_buffer) = HttpSendState::with_response_budget(budget);
        assert_admitted(send_state.push_or_forward(start_event(false)));
        assert_admitted(send_state.push_or_forward(body_event(b"x")));
        let start = send_buffer.take_ready().expect("start remains queued");
        drop(start);
        let retained = send_buffer.take_ready().expect("body retains credit");
        let HttpSendDisposition::Backpressured(waiter) =
            send_state.push_or_forward(final_body(b"terminal"))
        else {
            panic!("nonempty terminal body waits for byte credit")
        };
        let mut send = Box::pin(waiter.send());
        let poll = poll_fn(|cx| Poll::Ready(send.as_mut().poll(cx))).await;
        assert!(
            poll.is_pending(),
            "byte-budget sender is waiting for credit"
        );
        drop(send);
        drop(retained);

        assert!(send_state.take_buffered_request());
        assert_admitted(send_state.push_or_forward(body_event(b"still open")));
    }

    #[test]
    fn closing_buffered_output_retains_events_and_rejects_new_sends() {
        let (send_state, mut send_buffer) = HttpSendState::new();
        assert!(matches!(
            send_state.push_or_forward(body_event(b"first")),
            HttpSendDisposition::Buffered
        ));
        assert!(matches!(
            send_state.push_or_forward(body_event(b"second")),
            HttpSendDisposition::Buffered
        ));

        send_buffer.close_outbound();
        assert!(matches!(
            send_state.push_or_forward(body_event(b"late")),
            HttpSendDisposition::Closed
        ));
        assert_body_event(
            send_buffer.take_ready().expect("first retained event"),
            b"first",
        );
        assert_body_event(
            send_buffer.take_ready().expect("second retained event"),
            b"second",
        );
        assert!(send_buffer.take_ready().is_none());
    }
}
