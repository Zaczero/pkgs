use std::mem::{swap, take};
use std::num::{NonZeroU32, NonZeroU64, NonZeroUsize};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, OnceLock, Weak};

use bytes::{Bytes, BytesMut};
use parking_lot::Mutex;
use pyo3::prelude::*;
use pyo3::sync::PyOnceLock;
use pyo3::types::{PyDict, PyTuple};
use tokio::sync::{Notify, OwnedSemaphorePermit, Semaphore, mpsc};

use crate::app_call::AppCallArgs;
use crate::config::ServerConfig;
use crate::error::H2CornError;
use crate::h2::frame::{ErrorCode, StreamId};
use crate::http::scope::{default_client, default_server};
use crate::http::types::RequestHead;
use crate::proxy_protocol::ConnectionInfo;
use crate::pyloop::{PumpEvent, Shard, ShardHandle, SlotFuture, TaskSlot};
use crate::tls::ConnectionSecurity;

pub(crate) struct AppRuntime {
    /// Loop shards; exactly one on GIL builds, `loop_threads` on
    /// free-threaded builds. Index 0 is the main (caller's) loop, which
    /// also owns lifespan and the shutdown trigger.
    pub shards: Box<[Shard]>,
    next_shard: AtomicUsize,
    pub limits: Option<Arc<RuntimeLimits>>,
    /// Counts every scoped `AppRuntime` owner — connection shares and
    /// request task guards — from construction to drop. Independently owned
    /// so each token can settle after releasing the `AppRuntime` owner it
    /// guards; see [`ConnectionShared`] and [`RequestTaskGuard`].
    scoped_owners: Arc<ScopedOwnerTracker>,
}

impl AppRuntime {
    pub(crate) fn new(shards: Box<[Shard]>, limits: Option<Arc<RuntimeLimits>>) -> Self {
        debug_assert!(!shards.is_empty());
        Self {
            shards,
            next_shard: AtomicUsize::new(0),
            limits,
            scoped_owners: Arc::default(),
        }
    }

    /// The caller's loop: lifespan, shutdown trigger, server-done future.
    pub(crate) fn main_shard(&self) -> Shard {
        Arc::clone(self.shards.first().expect("runtime has a main shard"))
    }

    /// Round-robin shard pick; every Python object of one request binds to
    /// the picked shard so the request runs entirely on one loop.
    pub(crate) fn pick_shard(&self) -> Shard {
        match self.shards.as_ref() {
            [single] => Arc::clone(single),
            shards => {
                let index = self.next_shard.fetch_add(1, Ordering::Relaxed);
                let count = std::num::NonZeroUsize::new(shards.len())
                    .expect("runtime has at least one shard");
                Arc::clone(
                    shards
                        .get(index % count)
                        .expect("round-robin index fits shard count"),
                )
            },
        }
    }

    pub(crate) fn into_teardown(self) -> (Option<Arc<RuntimeLimits>>, Box<[Shard]>) {
        (self.limits, self.shards)
    }

    /// Ordered with request disconnects on each loop's own queue.
    pub(crate) fn end_request_grace(&self, pending: Option<&Arc<Notify>>) {
        for shard in &self.shards {
            shard.push(PumpEvent::EndRequestGrace {
                pending: pending.cloned(),
            });
        }
    }

    /// Wait until every scoped `AppRuntime` owner — connection shares and
    /// request task guards, wherever they live — has been fully dropped.
    /// This covers hard-aborted H2 children that die between admission and
    /// guard construction (they own a `ConnectionShared`) and a guard's
    /// Python owners (the task done-callback) releasing on their loop
    /// thread. Every token decrement is ordered after the `AppRuntime`
    /// release of the struct it guards, so `Arc::try_unwrap` in teardown
    /// cannot observe a stale owner.
    pub(crate) async fn wait_for_scoped_owners(&self) {
        self.scoped_owners.wait().await;
    }
}

/// Scoped worker state. Clones are confined to connection/request ownership
/// boundaries and disappear when an embedded `serve()` has fully drained.
pub(crate) type AppRuntimeHandle = Arc<AppRuntime>;

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub(crate) enum ShutdownKind {
    #[default]
    Stop,
    Restart,
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub(crate) enum ShutdownState {
    #[default]
    Running,
    Graceful(ShutdownKind),
}

impl ShutdownState {
    pub(crate) const fn kind(self) -> Option<ShutdownKind> {
        match self {
            Self::Running => None,
            Self::Graceful(kind) => Some(kind),
        }
    }
}

impl ShutdownKind {
    pub(crate) fn from_wire(value: &str) -> Option<Self> {
        match value {
            "stop" => Some(Self::Stop),
            "restart" => Some(Self::Restart),
            _ => None,
        }
    }
}

pub(crate) struct ConnectionScopeCache {
    default_server: PyOnceLock<Py<PyAny>>,
    default_client: PyOnceLock<Option<Py<PyAny>>>,
    /// Private TLS extension template. Scopes share its immutable values, not the dict.
    tls_template: PyOnceLock<Py<PyDict>>,
}

impl Default for ConnectionScopeCache {
    fn default() -> Self {
        Self {
            default_server: PyOnceLock::new(),
            default_client: PyOnceLock::new(),
            tls_template: PyOnceLock::new(),
        }
    }
}

pub(crate) struct RuntimeLimits {
    concurrency: Option<Arc<Semaphore>>,
    request_limit: Option<RequestLimit>,
}

struct RequestLimit {
    max_requests: NonZeroU64,
    completed_tasks: AtomicU64,
    /// Taken exactly once, by whichever request completion crosses
    /// `max_requests`. `None` afterwards, which is also the "already retired"
    /// flag — one state instead of a counter plus a separate bool.
    retirement: Mutex<Option<WorkerRetirement>>,
}

/// Everything needed to ask the supervisor to retire this worker.
struct WorkerRetirement {
    /// Weak so a retained retirement cannot keep the loop shard alive past an
    /// embedded `serve()`.
    shard: Weak<ShardHandle>,
    trigger: Py<PyAny>,
}

impl RuntimeLimits {
    pub(crate) fn new(
        limit_concurrency: Option<NonZeroUsize>,
        max_requests: Option<NonZeroU64>,
        shard: &Shard,
        retire_trigger: Option<Py<PyAny>>,
    ) -> Option<Self> {
        if limit_concurrency.is_none() && max_requests.is_none() {
            return None;
        }
        Some(Self {
            concurrency: limit_concurrency.map(|limit| Arc::new(Semaphore::new(limit.get()))),
            request_limit: max_requests.map(|max_requests| RequestLimit {
                max_requests,
                completed_tasks: AtomicU64::new(0),
                retirement: Mutex::new(retire_trigger.map(|trigger| WorkerRetirement {
                    shard: Arc::downgrade(shard),
                    trigger,
                })),
            }),
        })
    }

    fn try_reserve(self: &Arc<Self>) -> Option<RequestReservation> {
        let permit = match &self.concurrency {
            Some(semaphore) => Some(Arc::clone(semaphore).try_acquire_owned().ok()?),
            None => None,
        };
        Some(RequestReservation {
            permit,
            limits: self.request_limit.as_ref().map(|_| Arc::clone(self)),
        })
    }

    fn on_task_complete(&self) {
        let Some(limit) = &self.request_limit else {
            return;
        };
        if limit.completed_tasks.fetch_add(1, Ordering::Relaxed)
            < limit
                .max_requests
                .get()
                .checked_sub(1)
                .expect("request limit is positive")
        {
            return;
        }
        // Past the threshold every completion takes this lock once and finds
        // it empty; the retiring completion is the only one that does work.
        let Some(retirement) = limit.retirement.lock().take() else {
            return;
        };
        // This drop can land on any tokio thread, so the Python call goes
        // through the pump rather than attaching here.
        if let Some(shard) = retirement.shard.upgrade() {
            shard.push(PumpEvent::CallTrigger {
                trigger: retirement.trigger,
            });
        }
    }
}

/// Capacity held while the transport is still accepting the request. A
/// cancelled or failed interim write releases it without retiring a worker.
pub(crate) struct RequestReservation {
    permit: Option<OwnedSemaphorePermit>,
    limits: Option<Arc<RuntimeLimits>>,
}

impl RequestReservation {
    pub(crate) fn admit(self) -> RequestAdmission {
        RequestAdmission {
            permit: self.permit,
            completion: RequestCompletion(self.limits),
            settlement: RequestSettlement::default(),
        }
    }
}

pub(crate) struct RequestAdmission {
    // Fields drop in declaration order: return the concurrency permit before
    // completion can request worker retirement.
    #[expect(dead_code, reason = "RAII: releases the concurrency permit on drop")]
    permit: Option<OwnedSemaphorePermit>,
    #[expect(dead_code, reason = "RAII: records worker completion on drop")]
    completion: RequestCompletion,
    settlement: RequestSettlement,
}

struct ScopedOwnerTracker {
    active: AtomicUsize,
    settled: Notify,
}

impl Default for ScopedOwnerTracker {
    fn default() -> Self {
        Self {
            active: AtomicUsize::new(0),
            settled: Notify::new(),
        }
    }
}

impl ScopedOwnerTracker {
    fn activate(&self) {
        let previous = self.active.fetch_add(1, Ordering::Relaxed);
        debug_assert_ne!(previous, usize::MAX, "request settlement count overflow");
    }

    async fn wait(&self) {
        // Connection shares are constructed only while listeners accept and
        // request guards only from a live (tracked) connection share, so once
        // every connection task has joined, `active` cannot reopen from zero.
        // (It may still tick up while positive — a surviving child
        // constructing its guard — so the invariant is zero-closure, not
        // monotonic decrease.)
        loop {
            // Register the waiter before observing the count. The unique
            // guard whose atomic decrement transitions 1 -> 0 uses
            // `notify_one`, which retains a permit if it wins this race.
            let settled = self.settled.notified();
            tokio::pin!(settled);
            settled.as_mut().enable();
            if self.active.load(Ordering::Acquire) == 0 {
                return;
            }
            settled.await;
        }
    }

    fn settle(&self) {
        let previous = self.active.fetch_sub(1, Ordering::Release);
        debug_assert_ne!(previous, 0, "request settlement count underflow");
        if previous == 1 {
            self.settled.notify_one();
        }
    }
}

/// A WebSocket tunnel can still owe the closing handshake when the
/// application returns; a cancelled application can also outlive the tunnel.
/// Retire H2 input and release its task slot only after *both* owners finish.
/// Plain HTTP keeps the inline, single-owner completion path.
#[derive(Default)]
enum RequestSettlement {
    #[default]
    None,
    Owned(
        #[expect(dead_code, reason = "RAII: publishes request completion")]
        RequestSettlementCompletion,
    ),
    Shared(
        #[expect(dead_code, reason = "RAII: application half of tunnel settlement")]
        Arc<RequestSettlementCompletion>,
    ),
}

// Sharing a completion must not grow admission on the ordinary HTTP path.
#[cfg(all(test, target_pointer_width = "64"))]
const _: () =
    assert!(size_of::<RequestSettlement>() <= size_of::<Option<RequestSettlementCompletion>>());

pub(crate) struct RequestSettlementCompletion {
    stream_id: StreamId,
    permit: Option<mpsc::OwnedPermit<StreamId>>,
}

impl RequestSettlementCompletion {
    pub(crate) const fn new(stream_id: StreamId, permit: mpsc::OwnedPermit<StreamId>) -> Self {
        Self {
            stream_id,
            permit: Some(permit),
        }
    }
}

impl Drop for RequestSettlementCompletion {
    fn drop(&mut self) {
        // Capacity is reserved before the task starts, so completion cannot
        // be lost even during cancellation bursts. More importantly, this
        // owner lives at least through RequestAdmission: a reset keeps consuming
        // the H2 task budget until the Python task's done-callback releases
        // the slot guard, including async CancelledError cleanup.
        if let Some(permit) = self.permit.take() {
            permit.send(self.stream_id);
        }
    }
}

impl RequestAdmission {
    pub(crate) fn track_completion(&mut self, completion: RequestSettlementCompletion) {
        debug_assert!(matches!(self.settlement, RequestSettlement::None));
        self.settlement = RequestSettlement::Owned(completion);
    }

    pub(crate) fn share_completion(
        &mut self,
        completion: RequestSettlementCompletion,
    ) -> Arc<RequestSettlementCompletion> {
        debug_assert!(matches!(self.settlement, RequestSettlement::None));
        let session = Arc::new(completion);
        self.settlement = RequestSettlement::Shared(Arc::clone(&session));
        session
    }
}

/// The input queue consumes its one notification before polling for bytes.
/// Delivery cannot suspend the Python loop or wait for outbound capacity.
pub(crate) trait InputDemand: Send + Sync + std::fmt::Debug + pyo3::marker::Ungil {
    fn start_reading(&self);
}

pub(crate) trait ApplicationFailure: Send + Sync + pyo3::marker::Ungil {
    fn application_failed(&self);
}

/// Slot-owned request state, retained until the native application driver and
/// the Python task have both settled.
///
/// A request keeps its **connection** alive rather than taking owners of its
/// own: the connection already holds the `AppRuntime` handle and the one
/// tracker token that teardown waits on, so a request costs a single
/// connection-local refcount instead of two global ones plus two counter
/// updates.
///
/// Field order is the settlement protocol: the failure observer drops before
/// `admission` releases capacity,
/// records worker completion, and publishes the protocol-specific completion;
/// `connection` drops last, and its own field order then releases the
/// `AppRuntime` owner before the tracker token wakes teardown. Teardown's
/// `Arc::try_unwrap` therefore never observes a guard-held owner after the
/// tracker drains.
pub(crate) struct RequestTaskGuard {
    failure: Option<Arc<dyn ApplicationFailure>>,
    #[expect(
        dead_code,
        reason = "RAII: settles admission state in field order on drop"
    )]
    admission: RequestAdmission,
    #[expect(
        dead_code,
        reason = "RAII: releases the connection after admission settlement"
    )]
    connection: ConnectionContext,
}

impl RequestTaskGuard {
    pub(crate) const fn new(
        admission: RequestAdmission,
        connection: ConnectionContext,
        failure: Option<Arc<dyn ApplicationFailure>>,
    ) -> Self {
        Self {
            failure,
            admission,
            connection,
        }
    }

    pub(crate) fn application_failed(&self) {
        if let Some(failure) = &self.failure {
            failure.application_failed();
        }
    }
}

/// One tracked entry in a [`ScopedOwnerTracker`]; decrements on drop.
///
/// Declare it as the LAST field of the struct whose `AppRuntime` owner it
/// guards: field-drop order then releases the owner before this wakes
/// teardown.
struct TrackedOwner(Arc<ScopedOwnerTracker>);

impl TrackedOwner {
    fn track(tracker: &Arc<ScopedOwnerTracker>) -> Self {
        tracker.activate();
        Self(Arc::clone(tracker))
    }
}

impl Drop for TrackedOwner {
    fn drop(&mut self) {
        // All request-visible effects — including the AppRuntime owner
        // release — happen-before this Release decrement.
        self.0.settle();
    }
}

#[derive(Default)]
struct RequestCompletion(Option<Arc<RuntimeLimits>>);

impl RequestCompletion {
    fn complete(&mut self) {
        if let Some(limits) = self.0.take() {
            limits.on_task_complete();
        }
    }
}

impl Drop for RequestCompletion {
    fn drop(&mut self) {
        self.complete();
    }
}

pub(crate) struct ConnectionShared {
    pub app: AppRuntimeHandle,
    pub config: Arc<ServerConfig>,
    pub info: ConnectionInfo,
    /// One security plane for the connection. Plaintext omits the ASGI TLS
    /// extension; TLS carries the session identity used for scheme and scope.
    pub security: ConnectionSecurity,
    scope_cache: ConnectionScopeCache,
    /// The access-log client label for this connection's socket peer, built on
    /// first use. Only requests that do not override the client with trusted
    /// proxy headers may read it -- see `ConnectionShared::default_client_label`.
    default_client_label: OnceLock<Box<str>>,
    /// Last field: settles the tracker only after `app` above has released,
    /// covering every context clone — including request children hard-aborted
    /// before they construct a [`RequestTaskGuard`].
    #[expect(dead_code, reason = "RAII: wakes teardown last, after the owner above")]
    owner_token: TrackedOwner,
}

/// A connection's shared state, held by the connection task and by every
/// request it launches. Keeping the connection alive keeps its `AppRuntime`
/// owner and tracker token alive, so a request needs no owner of its own.
pub(crate) type ConnectionContext = Arc<ConnectionShared>;

impl ConnectionShared {
    pub(crate) fn new(
        app: AppRuntimeHandle,
        config: Arc<ServerConfig>,
        info: ConnectionInfo,
        security: ConnectionSecurity,
    ) -> ConnectionContext {
        let owner_token = TrackedOwner::track(&app.scoped_owners);
        Arc::new(Self {
            app,
            config,
            info,
            security,
            scope_cache: ConnectionScopeCache::default(),
            default_client_label: OnceLock::new(),
            owner_token,
        })
    }

    /// Format only the connection peer here. A trusted per-request override
    /// must never enter this connection-wide cache.
    pub(crate) fn default_client_label(&self) -> &str {
        self.default_client_label
            .get_or_init(|| crate::log::format_peer_label(self.config.log_format, &self.info))
    }

    /// A scope-local ASGI TLS extension dict, or `None` on plaintext.
    ///
    /// `client_cert_name` is the leaf subject (RFC 4514) when the peer presented
    /// a verified chain, and `None` when optional auth left the chain empty.
    /// `client_cert_error` stays `None`: rustls ends failed authentication
    /// before a request scope is built.
    pub(crate) fn tls_scope_extension<'py>(
        &self,
        py: Python<'py>,
    ) -> PyResult<Option<Bound<'py, PyDict>>> {
        let ConnectionSecurity::Tls(tls) = &self.security else {
            return Ok(None);
        };
        let template = self.scope_cache.tls_template.get_or_try_init(py, || {
            let (chain, name) = match tls.client.as_ref() {
                Some(client) => (
                    PyTuple::new(py, client.certificate_chain.iter().map(Box::as_ref))?,
                    Some(client.subject.as_ref()),
                ),
                None => (PyTuple::empty(py), None),
            };
            Ok::<_, PyErr>(
                pyo3_extra::dict!(py, {
                    "server_cert" => tls.server_certificate.as_ref(),
                    "client_cert_chain" => chain,
                    "client_cert_name" => name,
                    "client_cert_error" => py.None(),
                    "tls_version" => tls.version,
                    "cipher_suite" => tls.cipher_suite,
                })
                .unbind(),
            )
        })?;
        Ok(Some(template.bind(py).copy()?))
    }

    pub(crate) fn default_server_scope_value<'py>(&self, py: Python<'py>) -> Bound<'py, PyAny> {
        let value = self.scope_cache.default_server.get_or_init(py, || {
            let server = default_server(&self.config, &self.info);
            server.0.with_text(|host| {
                (host, server.1)
                    .into_pyobject(py)
                    .expect("server scope tuple should be constructible")
                    .into_any()
                    .unbind()
            })
        });
        value.clone_ref(py).into_bound(py)
    }

    pub(crate) fn default_client_scope_value<'py>(
        &self,
        py: Python<'py>,
    ) -> Option<Bound<'py, PyAny>> {
        let value = self.scope_cache.default_client.get_or_init(py, || {
            default_client(&self.info).map(|(host, port)| {
                host.with_text(|host| {
                    (host, port)
                        .into_pyobject(py)
                        .expect("client scope tuple should be constructible")
                        .into_any()
                        .unbind()
                })
            })
        });
        value
            .as_ref()
            .map(|value| value.clone_ref(py).into_bound(py))
    }
}

pub(crate) struct RequestContext {
    pub connection: ConnectionContext,
    pub request: RequestHead,
}

impl RequestContext {
    /// Boxed at creation: moving this by value through the
    /// per-request future chain would otherwise replicate it in every
    /// suspended layer of the spawned task.
    pub(crate) fn new(connection: ConnectionContext, request: RequestHead) -> Box<Self> {
        Box::new(Self {
            connection,
            request,
        })
    }
}

#[derive(Debug)]
pub(crate) struct ReleasedH2InputCredit {
    pub(crate) stream_id: StreamId,
    pub(crate) bytes: NonZeroU32,
}

/// Cross-thread handoff from ASGI input consumption back to the owning H2
/// connection. Releases are coalesced behind one notification so the
/// connection wakes once and touches only streams that made progress.
#[derive(Debug, Default)]
pub(crate) struct H2InputCreditQueue {
    released: Mutex<Vec<ReleasedH2InputCredit>>,
    pending: AtomicBool,
    notify: Notify,
}

impl H2InputCreditQueue {
    pub(crate) fn credit(
        self: &Arc<Self>,
        stream_id: StreamId,
        bytes: NonZeroU32,
    ) -> H2InputCredit {
        H2InputCredit {
            flow: Arc::clone(self),
            stream_id,
            remaining_bytes: Some(bytes),
        }
    }

    fn release(&self, stream_id: StreamId, bytes: NonZeroU32) {
        let mut released = self.released.lock();
        if let Some(last) = released.last_mut()
            && last.stream_id == stream_id
            && let Some(combined) = last.bytes.checked_add(bytes.get())
        {
            last.bytes = combined;
        } else {
            released.push(ReleasedH2InputCredit { stream_id, bytes });
        }
        // The queue and its wakeup state are one synchronization domain. If
        // the transition happened after unlocking, a drainer could clear
        // `pending` after this producer suppressed its notification and leave
        // receive-window credit stranded indefinitely.
        let notify = !self.pending.swap(true, Ordering::AcqRel);
        drop(released);
        if notify {
            self.notify.notify_one();
        }
    }

    pub(crate) fn has_pending(&self) -> bool {
        self.pending.load(Ordering::Acquire)
    }

    pub(crate) async fn notified(&self) {
        self.notify.notified().await;
    }

    pub(crate) fn drain_into(&self, target: &mut Vec<ReleasedH2InputCredit>) {
        self.drain_into_inner(target, || {});
    }

    #[expect(
        clippy::significant_drop_tightening,
        reason = "the queue lock must cover the pending-state transition to prevent lost wakeups"
    )]
    fn drain_into_inner(&self, target: &mut Vec<ReleasedH2InputCredit>, drained: impl FnOnce()) {
        debug_assert!(target.is_empty());
        let mut released = self.released.lock();
        swap(&mut *released, target);
        drained();
        self.pending.store(false, Ordering::Release);
    }
}

/// Ownership token for bytes charged against an H2 receive window. Moving
/// the token through the channel and cancellation requeue keeps the charge;
/// successful ASGI materialization or any drop path returns it exactly once.
#[derive(Debug)]
pub(crate) struct H2InputCredit {
    flow: Arc<H2InputCreditQueue>,
    stream_id: StreamId,
    remaining_bytes: Option<NonZeroU32>,
}

impl H2InputCredit {
    /// Merge adjacent credit from the same stream into this ownership token.
    /// Request-body batching never crosses a stream, so a mismatch is an
    /// internal flow-control corruption rather than a recoverable condition.
    fn merge(&mut self, mut other: Self) {
        debug_assert!(
            Arc::ptr_eq(&self.flow, &other.flow) && self.stream_id == other.stream_id,
            "HTTP/2 input credit cannot cross a connection or stream"
        );
        let left = self
            .remaining_bytes
            .expect("live credit has a non-zero charge");
        let right = other
            .remaining_bytes
            .take()
            .expect("live credit has a non-zero charge");
        let combined = left
            .checked_add(right.get())
            .expect("batched credit cannot exceed the receive-window charge");
        self.remaining_bytes = Some(combined);
    }

    pub(crate) fn release(self) {
        drop(self);
    }
}

impl Drop for H2InputCredit {
    fn drop(&mut self) {
        if let Some(bytes) = self.remaining_bytes.take() {
            self.flow.release(self.stream_id, bytes);
        }
    }
}

#[derive(Debug)]
pub(crate) enum StreamInput {
    Data {
        body: Bytes,
        credit: Option<H2InputCredit>,
    },
    /// Adjacent DATA payloads coalesced only after the bounded app-input
    /// channel fills. Keeping the mutable allocation here lets a slow HTTP or
    /// WebSocket consumer retain a byte-bounded number of queue nodes instead
    /// of one node per peer frame.
    BufferedData {
        body: BytesMut,
        credit: Option<H2InputCredit>,
    },
    /// Adjacent already-backlogged DATA frames whose handles retain payloads
    /// without copying or growing every channel slot. HTTP materializes the
    /// batch once; WebSocket decoding consumes its original segments.
    DataBatch {
        bodies: Vec<Bytes>,
        body_bytes: usize,
        credit: Option<H2InputCredit>,
    },
    EndStream,
    Reset(ErrorCode),
}

// Bytes, BytesMut, and Vec all keep payload storage out of line, so app-channel
// slots carry handles rather than payload bytes during backlog compaction.
impl StreamInput {
    pub(crate) const fn data(body: Bytes) -> Self {
        Self::Data { body, credit: None }
    }

    pub(crate) const fn h2_data(body: Bytes, credit: H2InputCredit) -> Self {
        Self::Data {
            body,
            credit: Some(credit),
        }
    }

    pub(crate) fn try_coalesce_data(
        &mut self,
        next: Self,
        max_fragment_bytes: usize,
        max_chunk_bytes: usize,
    ) -> Result<(), Self> {
        let (second_body, second_credit) = match next {
            Self::Data { body, credit } => (body, credit),
            other @ (Self::BufferedData { .. }
            | Self::DataBatch { .. }
            | Self::EndStream
            | Self::Reset(_)) => return Err(other),
        };

        let first_len = match self {
            Self::Data { body, .. } if body.len() <= max_fragment_bytes => body.len(),
            Self::BufferedData { body, .. } => body.len(),
            Self::Data { .. } | Self::DataBatch { .. } | Self::EndStream | Self::Reset(_) => {
                return Err(Self::Data {
                    body: second_body,
                    credit: second_credit,
                });
            },
        };
        let Some(combined_len) = first_len.checked_add(second_body.len()) else {
            return Err(Self::Data {
                body: second_body,
                credit: second_credit,
            });
        };
        if combined_len > max_chunk_bytes {
            return Err(Self::Data {
                body: second_body,
                credit: second_credit,
            });
        }

        match self {
            Self::Data {
                body: first_body,
                credit: first_credit,
            } => {
                let first_body = take(first_body);
                let mut body = first_body.try_into_mut().unwrap_or_else(|first_body| {
                    let mut body = BytesMut::with_capacity(combined_len);
                    body.extend_from_slice(&first_body);
                    body
                });
                body.reserve(second_body.len());
                body.extend_from_slice(&second_body);
                merge_h2_input_credit(first_credit, second_credit);
                let credit = first_credit.take();
                *self = Self::BufferedData { body, credit };
            },
            Self::BufferedData { body, credit } => {
                body.extend_from_slice(&second_body);
                merge_h2_input_credit(credit, second_credit);
            },
            Self::DataBatch { .. } | Self::EndStream | Self::Reset(_) => {
                unreachable!("data variants checked above")
            },
        }
        Ok(())
    }

    pub(crate) fn try_batch_data(
        &mut self,
        next: Self,
        min_fragment_bytes: usize,
        max_bytes: usize,
    ) -> Result<(), Self> {
        let (second_body, second_credit) = match next {
            Self::Data { body, credit } => (body, credit),
            other @ (Self::BufferedData { .. }
            | Self::DataBatch { .. }
            | Self::EndStream
            | Self::Reset(_)) => return Err(other),
        };
        if second_body.len() <= min_fragment_bytes {
            return Err(Self::Data {
                body: second_body,
                credit: second_credit,
            });
        }

        match self {
            Self::Data {
                body: first_body,
                credit: first_credit,
            } if first_body.len() > min_fragment_bytes => {
                let Some(body_bytes) = first_body.len().checked_add(second_body.len()) else {
                    return Err(Self::Data {
                        body: second_body,
                        credit: second_credit,
                    });
                };
                if body_bytes > max_bytes {
                    return Err(Self::Data {
                        body: second_body,
                        credit: second_credit,
                    });
                }
                let mut bodies = if body_bytes == max_bytes {
                    // A full two-segment batch cannot grow. Avoid Vec's
                    // four-element minimum allocation for this common pair.
                    Vec::with_capacity(2)
                } else {
                    Vec::new()
                };
                bodies.push(take(first_body));
                bodies.push(second_body);
                merge_h2_input_credit(first_credit, second_credit);
                let credit = first_credit.take();
                *self = Self::DataBatch {
                    bodies,
                    body_bytes,
                    credit,
                };
                Ok(())
            },
            Self::DataBatch {
                bodies,
                body_bytes,
                credit,
            } => {
                let Some(combined_bytes) = body_bytes.checked_add(second_body.len()) else {
                    return Err(Self::Data {
                        body: second_body,
                        credit: second_credit,
                    });
                };
                if combined_bytes > max_bytes {
                    return Err(Self::Data {
                        body: second_body,
                        credit: second_credit,
                    });
                }
                bodies.push(second_body);
                *body_bytes = combined_bytes;
                merge_h2_input_credit(credit, second_credit);
                Ok(())
            },
            Self::Data { .. } | Self::BufferedData { .. } | Self::EndStream | Self::Reset(_) => {
                Err(Self::Data {
                    body: second_body,
                    credit: second_credit,
                })
            },
        }
    }
}

pub(crate) fn merge_h2_input_credit(
    current: &mut Option<H2InputCredit>,
    additional: Option<H2InputCredit>,
) {
    match (current, additional) {
        (Some(current), Some(additional)) => current.merge(additional),
        (slot @ None, Some(additional)) => *slot = Some(additional),
        (Some(_) | None, None) => {},
    }
}

pub(crate) fn try_reserve_request_admission(app: &AppRuntime) -> Option<RequestReservation> {
    app.limits.as_ref().map_or_else(
        || {
            Some(RequestReservation {
                permit: None,
                limits: None,
            })
        },
        RuntimeLimits::try_reserve,
    )
}

pub(crate) fn try_acquire_request_admission(app: &AppRuntime) -> Option<RequestAdmission> {
    try_reserve_request_admission(app).map(RequestReservation::admit)
}

/// Hand the request to the pump: the scope build, the app vectorcall, and
/// task construction all run on the loop thread. This function never touches
/// Python and never fails — startup errors arrive through the returned
/// future like any other app failure.
pub(crate) fn start_app_call(
    shard: Shard,
    connection: ConnectionContext,
    args: Box<AppCallArgs>,
    admission: RequestAdmission,
    failure: Option<Arc<dyn ApplicationFailure>>,
) -> SlotFuture<Result<(), H2CornError>> {
    let guard = RequestTaskGuard::new(admission, connection, failure);
    let slot = TaskSlot::with_guard(guard);
    shard.push(PumpEvent::StartTask {
        args,
        slot: Arc::clone(&slot),
    });
    slot.wait(shard)
}

#[cfg(test)]
pub(crate) mod test_fixtures {
    use std::net::{IpAddr, Ipv4Addr, SocketAddr};
    use std::num::NonZeroU32;
    use std::sync::Arc;
    use std::time::Duration;

    use pyo3::Python;

    use super::{
        AppRuntime, AppRuntimeHandle, ConnectionContext, ConnectionShared, RequestTaskGuard,
        try_acquire_request_admission,
    };
    use crate::config::{
        BindTarget, ForwardedFields, Http1Config, Http2Config, LogFormat, ProxyConfig,
        ResponseHeaderConfig, ServerConfig, WebSocketConfig,
    };
    use crate::h2::frame::DEFAULT_MAX_FRAME_SIZE;
    use crate::http::policy::RequestPolicies;
    use crate::proxy_protocol::{
        ConnectionInfo, ConnectionPeer, ProxyProtocolMode, ServerAddr, ServerEndpoint,
    };
    use crate::pyloop::ShardHandle;

    /// Capture just this test's native stderr, not other tests' diagnostics
    /// or the Rust test runner's panic-hook output from unrelated tasks.
    pub(crate) fn diagnostic_stderr(name: &str) -> Option<String> {
        const CHILD: &str = "H2CORN_DIAGNOSTIC_TEST";
        if std::env::var_os(CHILD).is_some() {
            return None;
        }
        let output = std::process::Command::new(std::env::current_exe().unwrap())
            .args(["--exact", name, "--nocapture"])
            .env(CHILD, "1")
            .output()
            .unwrap();
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(output.status.success(), "child failed: {stderr}");
        Some(stderr.into_owned())
    }

    pub(crate) fn server_config() -> Arc<ServerConfig> {
        Arc::new(server_config_parts())
    }

    /// The same configuration, unwrapped so a test can adjust one field.
    pub(crate) fn server_config_parts() -> ServerConfig {
        ServerConfig {
            binds: Box::new([BindTarget::Tcp {
                host: Box::from("127.0.0.1"),
                port: 8000,
            }]),
            backlog: 1024,
            access_log: false,
            log_format: LogFormat::Text,
            root_path: Box::from(""),
            stripped_prefix_len: 0,
            root_path_scope: pyo3::sync::PyOnceLock::new(),
            limit_request_fields: None,
            http1: Http1Config {
                enabled: true,
                ..Default::default()
            },
            http2: Http2Config {
                max_concurrent_streams: NonZeroU32::new(8).expect("non-zero"),
                max_inbound_frame_size: NonZeroU32::new(DEFAULT_MAX_FRAME_SIZE as u32)
                    .expect("default HTTP/2 frame size is non-zero"),
                ..Default::default()
            },
            request_policies: RequestPolicies::default(),
            timeout_graceful_shutdown: Duration::from_secs(30),
            timeout_keep_alive: None,
            timeout_request_header: None,
            limit_concurrency: None,
            limit_connections: None,
            max_requests: None,
            runtime_threads: 2,
            loop_threads: 1,
            websocket: WebSocketConfig::default(),
            proxy: ProxyConfig {
                trust_headers: false,
                trusted_peers: Box::new([]),
                forwarded_fields: ForwardedFields::default(),
                protocol: ProxyProtocolMode::Off,
            },
            tls: None,
            timeout_handshake: Some(Duration::from_secs(5)),
            response_headers: ResponseHeaderConfig::default(),
        }
    }

    pub(crate) fn connection_context(py: Python<'_>) -> ConnectionContext {
        connection_context_for(app_runtime(py))
    }

    /// A connection whose configuration the caller has adjusted.
    pub(crate) fn connection_context_with(
        py: Python<'_>,
        config: Arc<ServerConfig>,
    ) -> ConnectionContext {
        ConnectionShared::new(
            app_runtime(py),
            config,
            connection_info(),
            crate::tls::ConnectionSecurity::Plaintext,
        )
    }

    pub(crate) fn connection_context_for(app: AppRuntimeHandle) -> ConnectionContext {
        ConnectionShared::new(
            app,
            server_config(),
            connection_info(),
            crate::tls::ConnectionSecurity::Plaintext,
        )
    }

    fn connection_info() -> ConnectionInfo {
        let config = server_config();
        ConnectionInfo::from_peer(
            ConnectionPeer::Tcp(SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 54321)),
            Some(ServerEndpoint::Tcp(ServerAddr {
                ip: IpAddr::V4(Ipv4Addr::LOCALHOST),
                port: Some(std::num::NonZeroU16::new(8000).expect("8000 is non-zero")),
            })),
            &config.proxy,
        )
    }

    pub(crate) fn app_runtime(py: Python<'_>) -> AppRuntimeHandle {
        Arc::new(AppRuntime::new(
            Box::new([ShardHandle::test_stub(py)]),
            None,
        ))
    }

    pub(crate) fn request_task_guard(app: &AppRuntimeHandle) -> RequestTaskGuard {
        RequestTaskGuard::new(
            try_acquire_request_admission(app)
                .expect("the unlimited test runtime admits every request"),
            connection_context_for(Arc::clone(app)),
            None,
        )
    }
}

#[cfg(test)]
mod tests {
    #[cfg(Py_GIL_DISABLED)]
    mod free_threaded {
        use std::sync::{Arc, Barrier};

        use pyo3::{PyResult, Python};

        use super::super::test_fixtures;

        #[test]
        #[cfg_attr(miri, ignore = "Miri cannot execute CPython FFI")]
        fn connection_scope_cache_initializes_concurrently_while_attached() {
            const THREADS: usize = 8;
            const ITERATIONS: usize = 1_000;

            Python::initialize();
            let connection = Arc::new(Python::attach(test_fixtures::connection_context));
            let barrier = Arc::new(Barrier::new(THREADS));
            let workers = std::array::from_fn::<_, THREADS, _>(|_| {
                let connection = Arc::clone(&connection);
                let barrier = Arc::clone(&barrier);
                std::thread::spawn(move || -> PyResult<(usize, usize)> {
                    barrier.wait();
                    Python::attach(|py| {
                        let mut pointers = None;
                        for _ in 0..ITERATIONS {
                            let server = connection.default_server_scope_value(py);
                            let client = connection
                                .default_client_scope_value(py)
                                .expect("test connection has a client address");
                            let current = (server.as_ptr() as usize, client.as_ptr() as usize);
                            assert_eq!(*pointers.get_or_insert(current), current);
                        }
                        Ok(pointers.expect("at least one cache lookup runs"))
                    })
                })
            });

            let pointers = workers.map(|worker| {
                worker
                    .join()
                    .expect("scope-cache worker does not panic")
                    .expect("scope-cache lookup succeeds")
            });
            assert!(
                pointers
                    .array_windows::<2>()
                    .all(|[left, right]| left == right)
            );
        }
    }

    use std::future::Future as _;
    use std::num::{NonZeroU32, NonZeroU64};
    use std::sync::atomic::{AtomicU64, Ordering};
    use std::sync::{Arc, Barrier, mpsc};
    use std::task::Poll;
    use std::thread;
    use std::time::Duration;

    use tokio::sync::{Semaphore, mpsc as async_mpsc};
    use tokio::time::timeout;

    use super::test_fixtures::request_task_guard;
    use super::{
        AppRuntimeHandle, H2InputCreditQueue, RequestAdmission, RequestCompletion,
        RequestSettlement, RuntimeLimits, ScopedOwnerTracker,
    };
    use crate::h2::frame::StreamId;
    use crate::pyloop::TaskSlot;

    fn active_owners(tracker: &ScopedOwnerTracker) -> usize {
        tracker.active.load(Ordering::Acquire)
    }

    fn test_app_runtime() -> AppRuntimeHandle {
        pyo3::Python::initialize();
        pyo3::Python::attach(super::test_fixtures::app_runtime)
    }

    #[test]
    fn shared_completion_retires_once_after_both_owners() {
        for app_first in [true, false] {
            let (tx, mut rx) = async_mpsc::channel(1);
            let semaphore = Arc::new(Semaphore::new(1));
            let mut admission = RequestAdmission {
                permit: Some(Arc::clone(&semaphore).try_acquire_owned().unwrap()),
                completion: RequestCompletion::default(),
                settlement: RequestSettlement::default(),
            };
            let stream = StreamId::new(1).unwrap();
            let session = admission.share_completion(super::RequestSettlementCompletion::new(
                stream,
                tx.try_reserve_owned().unwrap(),
            ));
            if app_first {
                drop(admission);
                assert_eq!(semaphore.available_permits(), 1);
                assert!(rx.is_empty());
                drop(session);
            } else {
                drop(session);
                assert_eq!(semaphore.available_permits(), 0);
                assert!(rx.is_empty());
                drop(admission);
            }
            assert_eq!(rx.try_recv().unwrap(), stream);
            assert!(rx.is_empty());
        }
    }

    #[test]
    fn only_a_committed_reservation_counts_towards_retirement() {
        let semaphore = Arc::new(Semaphore::new(1));
        let limits = Arc::new(RuntimeLimits {
            concurrency: Some(Arc::clone(&semaphore)),
            request_limit: Some(super::RequestLimit {
                max_requests: NonZeroU64::new(2).unwrap(),
                completed_tasks: AtomicU64::new(0),
                retirement: parking_lot::Mutex::new(None),
            }),
        });
        let completed = &limits.request_limit.as_ref().unwrap().completed_tasks;
        let reservation = limits.try_reserve().unwrap();
        assert!(limits.try_reserve().is_none());
        drop(reservation);
        assert_eq!(completed.load(Ordering::Relaxed), 0);
        let admission = limits.try_reserve().unwrap().admit();
        assert_eq!(semaphore.available_permits(), 0);
        assert_eq!(completed.load(Ordering::Relaxed), 0);
        drop(admission);
        assert_eq!(semaphore.available_permits(), 1);
        assert_eq!(completed.load(Ordering::Relaxed), 1);
    }

    #[tokio::test(flavor = "current_thread")]
    #[cfg_attr(miri, ignore = "Miri cannot execute CPython FFI")]
    async fn request_settlement_waits_for_the_done_callback_owner() {
        let app = test_app_runtime();
        let slot = crate::pyloop::RequestSlot::with_guard(request_task_guard(&app));
        let done_callback_owner = Arc::clone(&slot);
        let shard = app.main_shard();

        drop(Arc::clone(&slot).wait(shard));
        assert_eq!(active_owners(&app.scoped_owners), 1);
        drop(slot);
        assert_eq!(
            active_owners(&app.scoped_owners),
            1,
            "native ownership alone cannot acknowledge Python cleanup"
        );
        let mut settlement = Box::pin(app.scoped_owners.wait());
        let first_poll = std::future::poll_fn(|cx| Poll::Ready(settlement.as_mut().poll(cx))).await;
        assert!(first_poll.is_pending());

        drop(done_callback_owner);
        settlement.await;
        assert_eq!(active_owners(&app.scoped_owners), 0);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn request_settlement_keeps_a_last_drop_notification_before_wait() {
        let tracker = Arc::new(ScopedOwnerTracker::default());
        tracker.activate();

        // The old waiting-flag protocol could suppress this notification and
        // then race its Arc count observation with the drop. `notify_one`
        // retains the final transition until the waiter consumes it.
        tracker.settle();
        timeout(Duration::from_secs(1), tracker.wait())
            .await
            .expect("a pre-wait final drop cannot be lost");
    }

    #[tokio::test(flavor = "current_thread")]
    async fn request_settlement_concurrent_final_drops_wake_the_waiter() {
        for _ in 0..64 {
            let tracker = Arc::new(ScopedOwnerTracker::default());
            tracker.activate();
            tracker.activate();
            let mut settlement = Box::pin(tracker.wait());
            let first_poll =
                std::future::poll_fn(|cx| Poll::Ready(settlement.as_mut().poll(cx))).await;
            assert!(first_poll.is_pending());

            let barrier = Arc::new(Barrier::new(2));
            thread::scope(|scope| {
                let first = Arc::clone(&tracker);
                let second = Arc::clone(&tracker);
                let first_barrier = Arc::clone(&barrier);
                scope.spawn(move || {
                    first_barrier.wait();
                    first.settle();
                });
                scope.spawn(move || {
                    barrier.wait();
                    second.settle();
                });
            });

            timeout(Duration::from_secs(1), settlement)
                .await
                .expect("the unique 1 -> 0 decrement must wake teardown");
            assert_eq!(active_owners(&tracker), 0);
        }
    }

    #[tokio::test(flavor = "current_thread")]
    #[cfg_attr(miri, ignore = "Miri cannot execute CPython FFI")]
    async fn request_settlement_normal_completion_releases_on_final_owner_drop() {
        let app = test_app_runtime();
        let slot = TaskSlot::with_guard(request_task_guard(&app));
        slot.fill_request(Ok(()))
            .expect("runtime-test slot has a waiter");
        let shard = app.main_shard();

        Arc::clone(&slot)
            .wait(shard)
            .await
            .expect("successful request");
        assert_eq!(
            active_owners(&app.scoped_owners),
            1,
            "a completed-but-owned request still pins teardown"
        );
        drop(slot);
        assert_eq!(active_owners(&app.scoped_owners), 0);
        app.scoped_owners.wait().await;
        drop(app);
    }

    #[tokio::test(flavor = "current_thread")]
    #[expect(
        clippy::significant_drop_tightening,
        reason = "the settlement future must borrow `app` across the final assertion"
    )]
    #[cfg_attr(miri, ignore = "Miri cannot execute CPython FFI")]
    async fn settlement_wake_orders_after_the_app_owner_release() {
        let app = test_app_runtime();
        let guard = request_task_guard(&app);
        assert_eq!(active_owners(&app.scoped_owners), 1);
        assert_eq!(Arc::strong_count(&app), 2);

        let mut settlement = Box::pin(app.scoped_owners.wait());
        let first_poll = std::future::poll_fn(|cx| Poll::Ready(settlement.as_mut().poll(cx))).await;
        assert!(first_poll.is_pending());

        drop(guard);
        settlement.await;
        assert_eq!(
            Arc::strong_count(&app),
            1,
            "the tracker drains only after the guard's AppRuntime owner is gone"
        );
    }

    #[tokio::test(flavor = "current_thread")]
    #[expect(
        clippy::significant_drop_tightening,
        reason = "the wait future must borrow `app` across the final assertion"
    )]
    #[cfg_attr(miri, ignore = "Miri cannot execute CPython FFI")]
    async fn connection_share_pins_teardown_until_every_clone_drops() {
        let app = test_app_runtime();
        let connection = super::test_fixtures::connection_context_for(Arc::clone(&app));
        // A hard-aborted H2 request child owns only a context clone — it dies
        // between admission and guard construction, so no guard exists.
        let orphaned_child_context = Arc::clone(&connection);
        drop(connection);
        assert_eq!(active_owners(&app.scoped_owners), 1);

        let mut wait = Box::pin(app.scoped_owners.wait());
        let first_poll = std::future::poll_fn(|cx| Poll::Ready(wait.as_mut().poll(cx))).await;
        assert!(
            first_poll.is_pending(),
            "an owner-holding child pins teardown"
        );

        drop(orphaned_child_context);
        wait.await;
        assert_eq!(
            Arc::strong_count(&app),
            1,
            "the tracker drains only after the connection share's owner is gone"
        );
    }

    #[tokio::test(flavor = "current_thread")]
    #[cfg_attr(miri, ignore = "Miri cannot execute CPython FFI")]
    async fn request_settlement_tracks_abandonment_after_task_assignment() {
        let app = test_app_runtime();
        let slot = crate::pyloop::RequestSlot::with_guard(request_task_guard(&app));
        pyo3::Python::attach(|py| {
            assert!(slot.set_task(py.None()).is_none());
        });
        let done_callback_owner = Arc::clone(&slot);
        let shard = app.main_shard();

        drop(Arc::clone(&slot).wait(shard));
        assert_eq!(active_owners(&app.scoped_owners), 1);
        drop(slot);
        assert_eq!(active_owners(&app.scoped_owners), 1);

        drop(done_callback_owner);
        app.scoped_owners.wait().await;
        assert_eq!(active_owners(&app.scoped_owners), 0);
    }

    #[test]
    fn explicit_release_enqueues_exactly_once() {
        let flow = Arc::new(H2InputCreditQueue::default());
        flow.credit(StreamId::new(1).unwrap(), NonZeroU32::new(16).unwrap())
            .release();

        let mut released = Vec::new();
        flow.drain_into(&mut released);
        assert_eq!(released.len(), 1);
        assert_eq!(released[0].stream_id, StreamId::new(1).unwrap());
        assert_eq!(released[0].bytes.get(), 16);
    }

    #[test]
    fn merged_credit_releases_the_exact_combined_charge_once() {
        let flow = Arc::new(H2InputCreditQueue::default());
        let stream_id = StreamId::new(1).unwrap();
        let mut credit = flow.credit(stream_id, NonZeroU32::new(7).unwrap());
        credit.merge(flow.credit(stream_id, NonZeroU32::new(11).unwrap()));
        assert!(!flow.has_pending(), "merging must retain ownership");
        assert_eq!(
            Arc::strong_count(&flow),
            2,
            "merging must release the consumed token's flow reference"
        );

        credit.release();
        assert_eq!(Arc::strong_count(&flow), 1);

        let mut released = Vec::new();
        flow.drain_into(&mut released);
        assert_eq!(released.len(), 1);
        assert_eq!(released[0].stream_id, stream_id);
        assert_eq!(released[0].bytes.get(), 18);
    }

    #[tokio::test]
    async fn concurrent_release_after_drain_keeps_its_wakeup() {
        let flow = Arc::new(H2InputCreditQueue::default());
        let stream_id = StreamId::new(1).unwrap();
        flow.credit(stream_id, NonZeroU32::new(7).unwrap())
            .release();
        // Consume the first release's permit so only the concurrent release
        // can satisfy the notification checked below.
        flow.notified().await;

        let (start_tx, start_rx) = mpsc::channel();
        let (attempting_tx, attempting_rx) = mpsc::channel();
        let (finished_tx, finished_rx) = mpsc::channel();
        let producer_flow = Arc::clone(&flow);
        let producer = thread::spawn(move || {
            start_rx.recv().unwrap();
            attempting_tx.send(()).unwrap();
            producer_flow
                .credit(stream_id, NonZeroU32::new(11).unwrap())
                .release();
            finished_tx.send(()).unwrap();
        });

        let mut first = Vec::new();
        flow.drain_into_inner(&mut first, || {
            start_tx.send(()).unwrap();
            attempting_rx.recv().unwrap();
            assert!(
                finished_rx.try_recv().is_err(),
                "a producer cannot change wakeup state while the queue drains"
            );
        });
        producer.join().unwrap();

        timeout(Duration::from_secs(1), flow.notified())
            .await
            .expect("the concurrent release must publish a new wakeup");
        let mut second = Vec::new();
        flow.drain_into(&mut second);
        assert_eq!(first[0].bytes.get(), 7);
        assert_eq!(second[0].bytes.get(), 11);
    }
}
