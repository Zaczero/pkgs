//! Rust-owned thread-safe pool state machine on Gres's static Tokio runtime.
//!
//! Hot-path checkout and return lock a compact `parking_lot::Mutex` for ~50 ns without
//! spawning Python tasks or background threads. Idle-loss watchers, `max_idle` expiry,
//! `min_size` replenishment, deferred post-release `RESET`, and close draining all run as
//! lightweight Tokio tasks on the shared runtime.
use std::collections::VecDeque;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use parking_lot::Mutex;
use pyo3::class::gc::{PyTraverseError, PyVisit};
use pyo3::prelude::*;
use pyo3::types::PyWeakrefReference;
#[cfg(unix)]
use rustix::event::PollFlags;
use tokio::runtime::Runtime;
use tokio::sync::{OwnedSemaphorePermit, Semaphore, oneshot, watch};

use crate::auth;
#[cfg(unix)]
use crate::blocking::direct::poll_idle_fds;
use crate::blocking::{self, WaitError};
use crate::failure::Failure;
use crate::pool::PoolSlot;
use crate::provider::Callbacks;
use crate::startup::{Parameters, Route};
#[cfg(unix)]
use crate::supervisor::direct::{
    IdleDrainOutcome, IdleProbe, PendingResetResult, ResetSendOutcome,
};
use crate::supervisor::{SessionHandle, runtime};
use crate::tls::Tls;

/// Immutable startup blueprint shared by every physical connection created by a `SyncPool`.
#[pyclass(frozen, weakref, module = "gres._lib")]
pub(crate) struct SessionTemplate {
    route: Py<Route>,
    tls: Option<Py<Tls>>,
    parameters: Py<Parameters>,
    cleanup: Duration,
    auth: auth::Options,
    mode: String,
    provider: Option<Callbacks>,
    max_value_bytes: Option<u32>,
    metered: bool,
    auto_prepare: Option<bool>,
}
#[pymethods]
impl SessionTemplate {
    #[new]
    #[pyo3(signature=(route,tls,parameters,cleanup,auth,mode,provider=None,max_value_bytes=None,metered=false,auto_prepare=None))]
    fn new(
        route: Py<Route>,
        tls: Option<Py<Tls>>,
        parameters: Py<Parameters>,
        cleanup: f64,
        auth: auth::Options,
        mode: String,
        provider: Option<Callbacks>,
        max_value_bytes: Option<u32>,
        metered: bool,
        auto_prepare: Option<bool>,
    ) -> PyResult<Self> {
        let cleanup = Duration::try_from_secs_f64(cleanup)
            .map_err(|_| Failure::Input("invalid cleanup timeout").python(false, false))?;
        Ok(Self {
            route,
            tls,
            parameters,
            cleanup,
            auth,
            mode,
            provider,
            max_value_bytes,
            metered,
            auto_prepare,
        })
    }
    #[expect(clippy::same_name_method, reason = "PyO3 garbage collector slot")]
    fn __traverse__(&self, visit: PyVisit<'_>) -> Result<(), PyTraverseError> {
        visit.call(&self.route)?;
        visit.call(&self.tls)?;
        visit.call(&self.parameters)?;
        if let Some((a, b, c)) = &self.provider {
            visit.call(a)?;
            visit.call(b)?;
            visit.call(c)?;
        }
        Ok(())
    }
}

impl SessionTemplate {
    fn spawn_session(&self, py: Python<'_>, rt: &'static Runtime) -> PyResult<Py<SessionHandle>> {
        let provider = self.provider.as_ref().map(|(a, b, c)| {
            (
                a.as_ref().map(|x| x.clone_ref(py)),
                b.as_ref().map(|x| x.clone_ref(py)),
                c.as_ref().map(|x| x.clone_ref(py)),
            )
        });
        let handle = SessionHandle::start_from_parts(
            rt,
            self.route.clone_ref(py),
            self.tls.as_ref().map(|t| t.clone_ref(py)),
            self.parameters.clone_ref(py),
            self.cleanup,
            self.auth.clone(),
            &self.mode,
            provider,
            self.max_value_bytes,
            self.metered,
            self.auto_prepare,
            true,
        )?;
        Py::new(py, handle)
    }
}

struct PoolState {
    idle: VecDeque<(Py<SessionHandle>, Instant)>,
    checked_out: Vec<Py<SessionHandle>>,
    connecting: usize,
    resetting: usize,
    closing: usize,
    refill: Option<oneshot::Sender<()>>,
    retry_at: Option<Instant>,
    closed: bool,
    timer: Option<tokio::task::JoinHandle<()>>,
    #[cfg(unix)]
    idle_sweep: Option<tokio::task::JoinHandle<()>>,
}

struct PoolInner {
    rt: &'static Runtime,
    gate: Arc<Semaphore>,
    waiting: AtomicUsize,
    max_waiters: usize,
    min_size: usize,
    max_size: usize,
    max_idle: Option<Duration>,
    open_timeout: Option<Duration>,
    cleanup_timeout: Duration,
    transaction_mode: bool,
    template: Py<PyWeakrefReference>,
    state: Mutex<PoolState>,
    drained: watch::Sender<bool>,
    drained_rx: watch::Receiver<bool>,
    reset_failures: AtomicU64,
    pid: u32,
}

impl PoolInner {
    const fn is_drained(s: &PoolState) -> bool {
        s.closed
            && s.idle.is_empty()
            && s.checked_out.is_empty()
            && s.connecting == 0
            && s.resetting == 0
            && s.closing == 0
    }

    fn signal_if_drained(&self, s: &PoolState) {
        if Self::is_drained(s) {
            self.drained.send_replace(true);
        }
    }

    // The completion channel identifies one physical session. Retaining the
    // handle here would root its Python caches until the session disconnects.
    fn watch_idle(self: &Arc<Self>, mut rx: watch::Receiver<()>) {
        let inner = Arc::clone(self);
        self.rt.spawn(async move {
            let _changed = rx.changed().await;
            let removed = {
                let mut s = inner.state.lock();
                let pos = s.idle.iter().position(|(item, _)| {
                    item.get()
                        .tokio_finished_rx()
                        .is_some_and(|other| other.same_channel(&rx))
                });
                let evicted = pos.and_then(|idx| s.idle.remove(idx));
                drop(s);
                let found = evicted.is_some();
                drop(evicted);
                found
            };
            if removed {
                inner.maintain();
            }
        });
    }

    /// Ensure the lightweight 150 ms direct idle-liveness sweep is running whenever `s.idle`
    /// holds at least one direct session. Exits automatically as soon as `s.idle` becomes empty.
    #[cfg(unix)]
    fn ensure_idle_sweep(self: &Arc<Self>, s: &mut PoolState) {
        if s.closed || s.idle_sweep.is_some() {
            return;
        }
        let has_direct = s
            .idle
            .iter()
            .any(|(sess, _)| sess.get().direct_state().is_some());
        if !has_direct {
            return;
        }
        let inner = Arc::clone(self);
        s.idle_sweep =
            Some(self.rt.spawn(async move {
                const SWEEP_INTERVAL: Duration = Duration::from_millis(150);
                loop {
                    tokio::time::sleep(SWEEP_INTERVAL).await;
                    let suspicious: Vec<(
                        Py<SessionHandle>,
                        Option<PollFlags>,
                        OwnedSemaphorePermit,
                    )> = {
                        let mut s = inner.state.lock();
                        if s.closed || s.idle.is_empty() {
                            s.idle_sweep = None;
                            return;
                        }
                        let mut fds = Vec::new();
                        let mut fd_indices = Vec::new();
                        let mut to_remove: Vec<(usize, Option<PollFlags>)> = Vec::new();
                        for (idx, (sess, _)) in s.idle.iter().enumerate() {
                            let Some(direct) = sess.get().direct_state() else {
                                continue;
                            };
                            if let Some(fd) = direct.raw_fd_if_idle() {
                                fds.push(fd);
                                fd_indices.push(idx);
                            } else {
                                to_remove.push((idx, None));
                            }
                        }
                        if fds.is_empty() && to_remove.is_empty() {
                            s.idle_sweep = None;
                            return;
                        }
                        if let Ok(ready) = poll_idle_fds(&fds) {
                            for (fd_pos, revents) in ready {
                                if let Some(&idx) = fd_indices.get(fd_pos) {
                                    to_remove.push((idx, Some(revents)));
                                }
                            }
                        }
                        to_remove.sort_unstable_by_key(|a| std::cmp::Reverse(a.0));
                        to_remove.dedup_by_key(|(idx, _)| *idx);
                        let mut popped = Vec::with_capacity(to_remove.len());
                        for (idx, revents) in to_remove {
                            let Ok(permit) = Arc::clone(&inner.gate).try_acquire_owned() else {
                                // A concurrent checkout already holds this capacity permit.
                                continue;
                            };
                            if let Some((sess, _)) = s.idle.remove(idx) {
                                s.resetting = s.resetting.saturating_add(1);
                                popped.push((sess, revents, permit));
                            } else {
                                drop(permit);
                            }
                        }
                        drop(s);
                        popped
                    };
                    if suspicious.is_empty() {
                        continue;
                    }
                    let cleanup = inner.cleanup_timeout;
                    let inner_bg = Arc::clone(&inner);
                    let _joined = inner
                        .rt
                        .spawn_blocking(move || {
                            let mut need_maintain = false;
                            for (sess, revents, permit) in suspicious {
                                let outcome = if let Some(flags) = revents
                                    && !flags.intersects(
                                        PollFlags::ERR | PollFlags::HUP | PollFlags::NVAL,
                                    )
                                    && flags.contains(PollFlags::IN)
                                    && let Some(direct) = sess.get().direct_state()
                                {
                                    direct.drain_idle_detached(cleanup)
                                } else {
                                    IdleDrainOutcome::Dead
                                };
                                if outcome == IdleDrainOutcome::ResetFailed {
                                    inner_bg.reset_failures.fetch_add(1, Ordering::Relaxed);
                                }
                                if outcome == IdleDrainOutcome::Alive {
                                    let to_retire = {
                                        let mut s = inner_bg.state.lock();
                                        s.resetting = s.resetting.saturating_sub(1);
                                        if s.closed {
                                            s.closing = s.closing.saturating_add(1);
                                            Some(sess)
                                        } else {
                                            s.idle.push_back((sess, Instant::now()));
                                            None
                                        }
                                    };
                                    if let Some(sess) = to_retire {
                                        inner_bg.spawn_retire(sess, Some(permit));
                                    } else {
                                        drop(permit);
                                    }
                                } else {
                                    {
                                        let mut s = inner_bg.state.lock();
                                        s.resetting = s.resetting.saturating_sub(1);
                                        s.closing = s.closing.saturating_add(1);
                                        drop(s);
                                    }
                                    inner_bg.spawn_retire(sess, Some(permit));
                                    need_maintain = true;
                                }
                            }
                            if need_maintain {
                                inner_bg.maintain();
                            }
                        })
                        .await;
                }
            }));
    }

    fn maintain(self: &Arc<Self>) {
        let mut s = self.state.lock();
        if let Some(handle) = s.timer.take() {
            handle.abort();
        }
        if s.closed {
            self.signal_if_drained(&s);
            return;
        }
        #[cfg(unix)]
        self.ensure_idle_sweep(&mut s);
        let now = Instant::now();
        let healthy = s
            .idle
            .len()
            .saturating_add(s.checked_out.len())
            .saturating_add(s.connecting)
            .saturating_add(s.resetting);
        let total = healthy.saturating_add(s.closing);

        if healthy < self.min_size {
            if s.refill.is_some() || total >= self.max_size {
                return;
            }
            if let Some(retry_at) = s.retry_at
                && retry_at > now
            {
                let inner = Arc::clone(self);
                let wait = retry_at.saturating_duration_since(now);
                s.timer = Some(self.rt.spawn(async move {
                    tokio::time::sleep(wait).await;
                    inner.maintain();
                }));
                return;
            }
            let Ok(permit) = Arc::clone(&self.gate).try_acquire_owned() else {
                return;
            };
            let (stop, stopped) = oneshot::channel();
            s.refill = Some(stop);
            s.connecting = s.connecting.saturating_add(1);
            drop(s);
            self.spawn_refill(permit, stopped);
        } else if healthy > self.min_size
            && let Some(max_idle) = self.max_idle
            && let Some((_, inserted)) = s.idle.front()
        {
            if let Some(expires) = inserted.checked_add(max_idle)
                && expires > now
            {
                let inner = Arc::clone(self);
                let wait = expires.saturating_duration_since(now);
                s.timer = Some(self.rt.spawn(async move {
                    tokio::time::sleep(wait).await;
                    inner.maintain();
                }));
                return;
            }
            let Ok(permit) = Arc::clone(&self.gate).try_acquire_owned() else {
                return;
            };
            let Some((session, _)) = s.idle.pop_front() else {
                drop(permit);
                return;
            };
            s.closing = s.closing.saturating_add(1);
            drop(s);
            self.spawn_retire(session, Some(permit));
        }
    }

    fn spawn_refill(
        self: &Arc<Self>,
        permit: OwnedSemaphorePermit,
        stopped: oneshot::Receiver<()>,
    ) {
        let inner = Arc::clone(self);
        self.rt.spawn(async move {
            let session = Python::try_attach(|py| {
                if inner.gate.is_closed() {
                    return Ok(None);
                }
                let Some(template) = inner.template.bind(py).upgrade_as::<SessionTemplate>()?
                else {
                    return Ok(None);
                };
                template.get().spawn_session(py, inner.rt).map(Some)
            });
            let Some(Ok(Some(session))) = session else {
                let mut s = inner.state.lock();
                s.connecting = s.connecting.saturating_sub(1);
                s.refill = None;
                let retry = matches!(session, Some(Err(_))) && !s.closed;
                if retry {
                    s.retry_at = Instant::now().checked_add(Duration::from_secs(1));
                }
                inner.signal_if_drained(&s);
                drop(s);
                drop(permit);
                if retry {
                    inner.maintain();
                }
                return;
            };
            // Closing interrupts even an unbounded startup. The refill still
            // owns retirement and drain accounting until the socket is gone.
            let opening = session.get().wait_ready_internal();
            let ready = tokio::select! {
                biased;
                _ = stopped => false,
                ready = async {
                    match inner.open_timeout {
                        Some(t) => matches!(tokio::time::timeout(t, opening).await, Ok(Ok(()))),
                        None => opening.await.is_ok(),
                    }
                } => ready,
            };
            if ready {
                let mut s = inner.state.lock();
                s.connecting = s.connecting.saturating_sub(1);
                s.refill = None;
                if !s.closed && !session.get().is_retiring() {
                    let finished = session.get().tokio_finished_rx();
                    s.idle.push_back((session, Instant::now()));
                    drop(s);
                    if let Some(rx) = finished {
                        inner.watch_idle(rx);
                    }
                    drop(permit);
                    inner.maintain();
                } else {
                    s.closing = s.closing.saturating_add(1);
                    drop(s);
                    inner.spawn_retire(session, Some(permit));
                }
            } else {
                session.get().retire_internal();
                inner.wait_retired(session.get()).await;
                let mut s = inner.state.lock();
                s.connecting = s.connecting.saturating_sub(1);
                s.refill = None;
                s.retry_at = Instant::now().checked_add(Duration::from_secs(1));
                inner.signal_if_drained(&s);
                drop(s);
                drop(permit);
                inner.maintain();
            }
        });
    }

    async fn wait_retired(&self, session: &SessionHandle) {
        #[cfg(unix)]
        if let Some(direct) = session.direct_state() {
            direct.close_detached(self.cleanup_timeout).await;
            return;
        }
        if let Some(mut rx) = session.tokio_finished_rx() {
            let _changed = rx.changed().await;
        }
    }

    fn spawn_retire(
        self: &Arc<Self>,
        session: Py<SessionHandle>,
        permit: Option<OwnedSemaphorePermit>,
    ) {
        let inner = Arc::clone(self);
        session.get().retire_internal();
        self.rt.spawn(async move {
            inner.wait_retired(session.get()).await;
            let mut s = inner.state.lock();
            s.closing = s.closing.saturating_sub(1);
            let drained = Self::is_drained(&s);
            drop(s);
            if drained {
                inner.drained.send_replace(true);
            }
            drop(permit);
            drop(session);
            inner.maintain();
        });
    }

    fn spawn_background_reset(
        self: &Arc<Self>,
        session: Py<SessionHandle>,
        permit: OwnedSemaphorePermit,
    ) {
        let inner = Arc::clone(self);
        #[cfg(unix)]
        if let Some(direct) = session.get().direct_state().cloned() {
            let cleanup = self.cleanup_timeout;
            self.rt.spawn_blocking(move || {
                let ok = direct.reset_detached(cleanup).is_ok();
                if ok {
                    let retire_session = {
                        let mut s = inner.state.lock();
                        s.resetting = s.resetting.saturating_sub(1);
                        if !s.closed && !session.get().is_retiring() {
                            s.idle.push_back((session, Instant::now()));
                            drop(s);
                            None
                        } else {
                            s.closing = s.closing.saturating_add(1);
                            drop(s);
                            Some(session)
                        }
                    };
                    if let Some(session) = retire_session {
                        inner.spawn_retire(session, Some(permit));
                    } else {
                        drop(permit);
                        inner.maintain();
                    }
                } else {
                    inner.reset_failures.fetch_add(1, Ordering::Relaxed);
                    {
                        let mut s = inner.state.lock();
                        s.resetting = s.resetting.saturating_sub(1);
                        s.closing = s.closing.saturating_add(1);
                    }
                    inner.spawn_retire(session, Some(permit));
                }
            });
            return;
        }
        self.rt.spawn(async move {
            let reset =
                tokio::time::timeout(inner.cleanup_timeout, session.get().reset_internal()).await;
            if matches!(reset, Ok(Ok(()))) {
                let retire_session = {
                    let mut s = inner.state.lock();
                    s.resetting = s.resetting.saturating_sub(1);
                    if !s.closed && !session.get().is_retiring() {
                        s.idle.push_back((session, Instant::now()));
                        drop(s);
                        None
                    } else {
                        s.closing = s.closing.saturating_add(1);
                        drop(s);
                        Some(session)
                    }
                };
                if let Some(session) = retire_session {
                    inner.spawn_retire(session, Some(permit));
                } else {
                    drop(permit);
                    inner.maintain();
                }
            } else {
                inner.reset_failures.fetch_add(1, Ordering::Relaxed);
                {
                    let mut s = inner.state.lock();
                    s.resetting = s.resetting.saturating_sub(1);
                    s.closing = s.closing.saturating_add(1);
                }
                inner.spawn_retire(session, Some(permit));
            }
        });
    }

    fn acquire_permit_sync(
        &self,
        py: Python<'_>,
        timeout: Option<Duration>,
    ) -> PyResult<OwnedSemaphorePermit> {
        crate::pool::acquire_permit_blocking(
            py,
            &self.gate,
            &self.waiting,
            self.max_waiters,
            timeout,
        )
    }
}

#[pyclass(frozen, module = "gres._lib")]
pub(crate) struct SyncPoolCore {
    // Only the Python owner holds the template strongly. A native refill must
    // acquire its own Python reference before it can call credential providers.
    template: Py<SessionTemplate>,
    inner: Arc<PoolInner>,
}

#[pymethods]
impl SyncPoolCore {
    #[new]
    #[pyo3(signature=(template, min_size, max_size, max_idle, max_waiters, open_timeout, cleanup_timeout, transaction_mode))]
    fn new(
        py: Python<'_>,
        template: Py<SessionTemplate>,
        min_size: usize,
        max_size: usize,
        max_idle: Option<f64>,
        max_waiters: usize,
        open_timeout: Option<f64>,
        cleanup_timeout: f64,
        transaction_mode: bool,
    ) -> PyResult<Self> {
        if max_size == 0 || max_size > Semaphore::MAX_PERMITS {
            return Err(Failure::Input("invalid physical pool capacity").python(false, false));
        }
        let rt = runtime(py)?;
        let max_idle = blocking::timeout_duration(max_idle)?;
        let open_timeout = blocking::timeout_duration(open_timeout)?;
        let cleanup_timeout =
            blocking::timeout_duration(Some(cleanup_timeout))?.expect("cleanup timeout duration");
        let (drained, drained_rx) = watch::channel(false);
        let weak_template = PyWeakrefReference::new(template.bind(py))?.unbind();
        Ok(Self {
            template,
            inner: Arc::new(PoolInner {
                rt,
                gate: Arc::new(Semaphore::new(max_size)),
                waiting: AtomicUsize::new(0),
                max_waiters,
                min_size,
                max_size,
                max_idle,
                open_timeout,
                cleanup_timeout,
                transaction_mode,
                template: weak_template,
                state: Mutex::new(PoolState {
                    idle: VecDeque::with_capacity(max_size),
                    checked_out: Vec::with_capacity(max_size),
                    connecting: 0,
                    resetting: 0,
                    closing: 0,
                    refill: None,
                    retry_at: None,
                    closed: false,
                    timer: None,
                    #[cfg(unix)]
                    idle_sweep: None,
                }),
                drained,
                drained_rx,
                reset_failures: AtomicU64::new(0),
                pid: std::process::id(),
            }),
        })
    }

    /// Warm `min_size.max(1)` sessions concurrently on the Tokio runtime, observing `open_timeout` and SIGINT.
    fn warm_sync(&self, py: Python<'_>) -> PyResult<()> {
        if self.inner.pid != std::process::id() {
            return Err(Failure::Interface("pool belongs to another process").python(false, false));
        }
        let count = self.inner.min_size.max(1);
        let deadline = self
            .inner
            .open_timeout
            .and_then(|d| Instant::now().checked_add(d));
        let mut started: Vec<(Py<SessionHandle>, OwnedSemaphorePermit)> = Vec::with_capacity(count);
        for _ in 0..count {
            let permit = match Arc::clone(&self.inner.gate).try_acquire_owned() {
                Ok(permit) => permit,
                Err(tokio::sync::TryAcquireError::Closed) => {
                    self.abort_warm(py, started);
                    return Err(Failure::Interface("pool is closed").python(false, false));
                },
                Err(tokio::sync::TryAcquireError::NoPermits) => {
                    self.abort_warm(py, started);
                    return Err(
                        Failure::Interface("pool has no capacity to warm").python(false, false)
                    );
                },
            };
            match self.template.get().spawn_session(py, self.inner.rt) {
                Ok(session) => {
                    let mut s = self.inner.state.lock();
                    s.connecting = s.connecting.saturating_add(1);
                    drop(s);
                    started.push((session, permit));
                },
                Err(err) => {
                    drop(permit);
                    self.abort_warm(py, started);
                    return Err(err);
                },
            }
        }
        let mut ready_list: Vec<(Py<SessionHandle>, OwnedSemaphorePermit)> =
            Vec::with_capacity(count);
        let mut iter = started.into_iter();
        while let Some((session, permit)) = iter.next() {
            let remaining = match deadline {
                Some(end) => {
                    let now = Instant::now();
                    if now >= end {
                        let mut rest = vec![(session, permit)];
                        rest.extend(iter);
                        rest.extend(ready_list);
                        self.abort_warm(py, rest);
                        return Err(blocking::timeout_error(
                            py,
                            "opening deadline expired",
                            false,
                            false,
                        ));
                    }
                    Some(end.saturating_duration_since(now).as_secs_f64())
                },
                None => None,
            };
            match session.get().ready_sync(py, remaining) {
                Ok(()) => ready_list.push((session, permit)),
                Err(err) => {
                    let mut rest = vec![(session, permit)];
                    rest.extend(iter);
                    rest.extend(ready_list);
                    self.abort_warm(py, rest);
                    return Err(err);
                },
            }
        }
        let now = Instant::now();
        let mut to_watch = Vec::with_capacity(ready_list.len());
        let mut to_retire = Vec::new();
        let mut to_drop_permits = Vec::new();
        {
            let mut s = self.inner.state.lock();
            for (session, permit) in ready_list {
                s.connecting = s.connecting.saturating_sub(1);
                if !s.closed && !session.get().is_retiring() {
                    if let Some(rx) = session.get().tokio_finished_rx() {
                        to_watch.push(rx);
                    }
                    s.idle.push_back((session, now));
                    to_drop_permits.push(permit);
                } else {
                    s.closing = s.closing.saturating_add(1);
                    to_retire.push((session, permit));
                }
            }
            drop(s);
        }
        drop(to_drop_permits);
        for rx in to_watch {
            self.inner.watch_idle(rx);
        }
        for (session, permit) in to_retire {
            self.inner.spawn_retire(session, Some(permit));
        }
        self.inner.maintain();
        Ok(())
    }

    /// Checkout one live session. Returns `(session, slot, created)`.
    #[pyo3(signature=(timeout=None))]
    fn checkout_sync(
        &self,
        py: Python<'_>,
        timeout: Option<f64>,
    ) -> PyResult<(Py<SessionHandle>, PoolSlot, bool)> {
        if self.inner.pid != std::process::id() {
            return Err(Failure::Interface("pool belongs to another process").python(false, false));
        }
        let timeout = blocking::timeout_duration(timeout)?;
        let deadline = timeout.and_then(|d| Instant::now().checked_add(d));
        let permit = self.inner.acquire_permit_sync(py, timeout)?;
        loop {
            enum Popped {
                Ready(Py<SessionHandle>),
                Dead(Py<SessionHandle>),
                #[cfg(unix)]
                PendingReset(Py<SessionHandle>),
                #[cfg(unix)]
                NeedsDrain(Py<SessionHandle>),
                Connect,
            }
            let popped = {
                let mut s = self.inner.state.lock();
                if s.closed {
                    drop(s);
                    drop(permit);
                    return Err(Failure::Interface("pool is closed").python(false, false));
                }
                if let Some((session, _)) = s.idle.pop_back() {
                    if session.get().is_retiring() {
                        s.closing = s.closing.saturating_add(1);
                        Popped::Dead(session)
                    } else {
                        #[cfg(unix)]
                        let direct_status = session
                            .get()
                            .direct_state()
                            .map(|d| d.probe_idle_for_checkout());
                        #[cfg(not(unix))]
                        let direct_status: Option<()> = None;
                        match direct_status {
                            #[cfg(unix)]
                            Some(IdleProbe::Dead) => {
                                s.closing = s.closing.saturating_add(1);
                                Popped::Dead(session)
                            },
                            #[cfg(unix)]
                            Some(IdleProbe::PendingReset) => {
                                s.resetting = s.resetting.saturating_add(1);
                                Popped::PendingReset(session)
                            },
                            #[cfg(unix)]
                            Some(IdleProbe::Readable) => {
                                s.resetting = s.resetting.saturating_add(1);
                                Popped::NeedsDrain(session)
                            },
                            _ => {
                                s.checked_out.push(session.clone_ref(py));
                                Popped::Ready(session)
                            },
                        }
                    }
                } else {
                    s.connecting = s.connecting.saturating_add(1);
                    Popped::Connect
                }
            };
            match popped {
                Popped::Ready(session) => return Ok((session, PoolSlot::new(permit), false)),
                #[cfg(unix)]
                Popped::PendingReset(session) => {
                    let wait = deadline.map_or(self.inner.cleanup_timeout, |end| {
                        end.saturating_duration_since(Instant::now())
                            .min(self.inner.cleanup_timeout)
                    });
                    let outcome = session
                        .get()
                        .direct_state()
                        .map_or(PendingResetResult::Failed, |d| {
                            d.finish_pending_reset_sync(py, wait)
                        });
                    match outcome {
                        PendingResetResult::Ready => {
                            let mut s = self.inner.state.lock();
                            s.resetting = s.resetting.saturating_sub(1);
                            if s.closed {
                                s.closing = s.closing.saturating_add(1);
                                drop(s);
                                self.inner.spawn_retire(session, Some(permit));
                                return Err(
                                    Failure::Interface("pool is closed").python(false, false)
                                );
                            }
                            s.checked_out.push(session.clone_ref(py));
                            drop(s);
                            return Ok((session, PoolSlot::new(permit), false));
                        },
                        PendingResetResult::Failed => {
                            {
                                let mut s = self.inner.state.lock();
                                s.resetting = s.resetting.saturating_sub(1);
                            }
                            self.inner.reset_failures.fetch_add(1, Ordering::Relaxed);
                            self.inner.maintain();
                            continue;
                        },
                        PendingResetResult::TimedOut => {
                            {
                                let mut s = self.inner.state.lock();
                                s.resetting = s.resetting.saturating_sub(1);
                            }
                            if deadline.is_some_and(|end| Instant::now() >= end) {
                                drop(permit);
                                self.inner.maintain();
                                return Err(blocking::timeout_error(
                                    py,
                                    "pool checkout deadline expired",
                                    false,
                                    false,
                                ));
                            }
                            self.inner.reset_failures.fetch_add(1, Ordering::Relaxed);
                            self.inner.maintain();
                            continue;
                        },
                        PendingResetResult::Py(err) => {
                            {
                                let mut s = self.inner.state.lock();
                                s.resetting = s.resetting.saturating_sub(1);
                            }
                            drop(permit);
                            self.inner.maintain();
                            return Err(err);
                        },
                    }
                },
                #[cfg(unix)]
                Popped::NeedsDrain(session) => {
                    let outcome = session
                        .get()
                        .direct_state()
                        .map_or(IdleDrainOutcome::Dead, |d| {
                            d.drain_idle_detached(self.inner.cleanup_timeout)
                        });
                    if outcome == IdleDrainOutcome::ResetFailed {
                        self.inner.reset_failures.fetch_add(1, Ordering::Relaxed);
                    }
                    if outcome == IdleDrainOutcome::Alive {
                        let mut s = self.inner.state.lock();
                        s.resetting = s.resetting.saturating_sub(1);
                        if s.closed {
                            s.closing = s.closing.saturating_add(1);
                            drop(s);
                            self.inner.spawn_retire(session, Some(permit));
                            return Err(Failure::Interface("pool is closed").python(false, false));
                        }
                        s.checked_out.push(session.clone_ref(py));
                        drop(s);
                        return Ok((session, PoolSlot::new(permit), false));
                    }
                    {
                        let mut s = self.inner.state.lock();
                        s.resetting = s.resetting.saturating_sub(1);
                        s.closing = s.closing.saturating_add(1);
                    }
                    session.get().retire_internal();
                    self.inner.spawn_retire(session, None);
                    continue;
                },
                Popped::Dead(dead) => {
                    dead.get().retire_internal();
                    let wait = match deadline {
                        Some(end) => {
                            let now = Instant::now();
                            if now >= end {
                                self.inner.spawn_retire(dead, None);
                                drop(permit);
                                self.inner.maintain();
                                return Err(blocking::timeout_error(
                                    py,
                                    "pool checkout deadline expired",
                                    false,
                                    false,
                                ));
                            }
                            end.saturating_duration_since(now)
                                .min(self.inner.cleanup_timeout)
                        },
                        None => self.inner.cleanup_timeout,
                    };
                    match dead.get().closed_sync(py, Some(wait.as_secs_f64())) {
                        Ok(true) => {
                            let mut s = self.inner.state.lock();
                            s.closing = s.closing.saturating_sub(1);
                            self.inner.signal_if_drained(&s);
                            drop(s);
                        },
                        Ok(false) => {
                            self.inner.spawn_retire(dead, None);
                        },
                        Err(err) => {
                            self.inner.spawn_retire(dead, None);
                            drop(permit);
                            self.inner.maintain();
                            return Err(err);
                        },
                    }
                    continue;
                },
                Popped::Connect => {},
            }
            let remaining = match deadline {
                Some(end) => {
                    let now = Instant::now();
                    if now >= end {
                        let mut s = self.inner.state.lock();
                        s.connecting = s.connecting.saturating_sub(1);
                        self.inner.signal_if_drained(&s);
                        drop(s);
                        drop(permit);
                        self.inner.maintain();
                        return Err(blocking::timeout_error(
                            py,
                            "opening deadline expired",
                            false,
                            false,
                        ));
                    }
                    let left = end.saturating_duration_since(now);
                    Some(
                        self.inner
                            .open_timeout
                            .map_or(left, |open| left.min(open))
                            .as_secs_f64(),
                    )
                },
                None => self.inner.open_timeout.map(|d| d.as_secs_f64()),
            };
            let session = match self.template.get().spawn_session(py, self.inner.rt) {
                Ok(session) => session,
                Err(err) => {
                    let mut s = self.inner.state.lock();
                    s.connecting = s.connecting.saturating_sub(1);
                    self.inner.signal_if_drained(&s);
                    drop(s);
                    drop(permit);
                    self.inner.maintain();
                    return Err(err);
                },
            };
            match session.get().ready_sync(py, remaining) {
                Ok(()) => {
                    let closed = {
                        let mut s = self.inner.state.lock();
                        s.connecting = s.connecting.saturating_sub(1);
                        if s.closed {
                            s.closing = s.closing.saturating_add(1);
                            true
                        } else {
                            s.checked_out.push(session.clone_ref(py));
                            false
                        }
                    };
                    if closed {
                        self.inner.spawn_retire(session, Some(permit));
                        return Err(Failure::Interface("pool closed during acquisition")
                            .python(false, false));
                    }
                    if let Some(rx) = session.get().tokio_finished_rx() {
                        self.inner.watch_idle(rx);
                    }
                    return Ok((session, PoolSlot::new(permit), true));
                },
                Err(err) => {
                    {
                        let mut s = self.inner.state.lock();
                        s.connecting = s.connecting.saturating_sub(1);
                        s.closing = s.closing.saturating_add(1);
                    }
                    self.inner.spawn_retire(session, Some(permit));
                    return Err(err);
                },
            }
        }
    }

    /// Return a checked-out session. Returns:
    /// - `Ok(0)` -> returned cleanly (fast path or background deferred reset)
    /// - `Ok(1)` -> returned after foreground reset, but an unfinished raw transaction was rolled back
    /// - `Ok(2)` -> foreground retirement exceeded `cleanup_timeout` (still closing in background)
    /// - `Err(e)` -> reset failed (session retired) or interrupted by SIGINT
    #[pyo3(signature=(session, slot, reusable, defer_idle_reset))]
    #[expect(
        clippy::significant_drop_tightening,
        reason = "capacity permit must stay held until reset or retirement completes"
    )]
    fn release_sync(
        &self,
        py: Python<'_>,
        session: Py<SessionHandle>,
        slot: &PoolSlot,
        reusable: bool,
        defer_idle_reset: bool,
    ) -> PyResult<u8> {
        let Some(permit) = slot.take_permit() else {
            // A concurrent close already took ownership of this return.
            return Ok(0);
        };
        let h = session.get();
        // The lease published its closed flag before returning here. Pair with
        // admission's post-acquire check. Never reset a session under a caller
        // still binding parameters, reading the wire or converting results.
        let reusable = reusable && h.enter_operation_guard();
        if reusable {
            h.exit_operation_guard();
        }
        let mut queued = h.take_reset_queued_flag();
        let mut retiring = h.is_retiring();
        let in_tx = h.is_in_transaction();

        #[cfg(unix)]
        if reusable
            && !retiring
            && !in_tx
            && !self.inner.transaction_mode
            && !queued
            && defer_idle_reset
            && let Some(direct) = h.direct_state()
        {
            let direct_ref = blocking::SendUngil(direct);
            match py.detach(move || {
                let direct_box = direct_ref;
                direct_box.0.try_pipeline_reset()
            }) {
                ResetSendOutcome::Pipelined => {
                    queued = true;
                },
                ResetSendOutcome::NeedsBlocking => {},
                ResetSendOutcome::Retire => {
                    self.inner.reset_failures.fetch_add(1, Ordering::Relaxed);
                    retiring = true;
                },
            }
        }

        let (action, removed) = {
            let mut s = self.inner.state.lock();
            if s.closed {
                // close_sync took every outstanding loan, including this one.
                return Ok(0);
            }
            let removed = s
                .checked_out
                .iter()
                .position(|x| x.as_ptr() == session.as_ptr())
                .map(|pos| s.checked_out.swap_remove(pos));
            let action =
                if reusable && !retiring && (queued || (self.inner.transaction_mode && !in_tx)) {
                    s.idle.push_back((session.clone_ref(py), Instant::now()));
                    0_u8
                } else if defer_idle_reset && reusable && !retiring && !in_tx {
                    s.resetting = s.resetting.saturating_add(1);
                    1_u8
                } else if reusable && !retiring {
                    s.resetting = s.resetting.saturating_add(1);
                    2_u8
                } else {
                    s.closing = s.closing.saturating_add(1);
                    3_u8
                };
            (action, removed)
        };
        drop(removed);

        if action == 0 {
            drop(permit);
            self.inner.maintain();
            return Ok(0);
        }
        if action == 1 {
            self.inner.spawn_background_reset(session, permit);
            return Ok(0);
        }
        if action == 2 {
            let reset_res = h.reset_sync(py, Some(self.inner.cleanup_timeout.as_secs_f64()));
            match reset_res {
                Ok(()) => {
                    let should_retire = {
                        let mut s = self.inner.state.lock();
                        s.resetting = s.resetting.saturating_sub(1);
                        if !s.closed && !h.is_retiring() {
                            s.idle.push_back((session.clone_ref(py), Instant::now()));
                            false
                        } else {
                            s.closing = s.closing.saturating_add(1);
                            true
                        }
                    };
                    if should_retire {
                        self.inner.spawn_retire(session, Some(permit));
                    } else {
                        drop(permit);
                        self.inner.maintain();
                    }
                    return Ok(u8::from(in_tx));
                },
                Err(err) => {
                    {
                        let mut s = self.inner.state.lock();
                        s.resetting = s.resetting.saturating_sub(1);
                        s.closing = s.closing.saturating_add(1);
                    }
                    h.retire_internal();
                    let closed = h
                        .closed_sync(py, Some(self.inner.cleanup_timeout.as_secs_f64()))
                        .unwrap_or(false);
                    if closed {
                        let mut s = self.inner.state.lock();
                        s.closing = s.closing.saturating_sub(1);
                        self.inner.signal_if_drained(&s);
                        drop(s);
                        drop(permit);
                        self.inner.maintain();
                    } else {
                        self.inner.spawn_retire(session, Some(permit));
                    }
                    return Err(err);
                },
            }
        }

        h.retire_internal();
        let closed = match h.closed_sync(py, Some(self.inner.cleanup_timeout.as_secs_f64())) {
            Ok(done) => done,
            Err(err) => {
                self.inner.spawn_retire(session, Some(permit));
                return Err(err);
            },
        };
        if closed {
            let mut s = self.inner.state.lock();
            s.closing = s.closing.saturating_sub(1);
            self.inner.signal_if_drained(&s);
            drop(s);
            drop(permit);
            self.inner.maintain();
            Ok(0)
        } else {
            self.inner.spawn_retire(session, Some(permit));
            Ok(2)
        }
    }

    /// Close the pool and wait up to `cleanup_timeout` for all sessions to finish retiring.
    /// Returns `True` if fully drained, `False` if still pending after `cleanup_timeout`.
    fn close_sync(&self, py: Python<'_>) -> PyResult<bool> {
        self.begin_close();
        let mut rx = self.inner.drained_rx.clone();
        if *rx.borrow() {
            return Ok(true);
        }
        match blocking::poll_blocking(
            py,
            async move {
                drop(rx.wait_for(|&done| done).await);
            },
            Some(self.inner.cleanup_timeout),
        ) {
            Ok(()) => Ok(true),
            Err(WaitError::TimedOut) => Ok(false),
            Err(WaitError::Py(err)) => Err(err),
        }
    }

    fn invalidate_types(&self) {
        let s = self.inner.state.lock();
        for (session, _) in &s.idle {
            session.get().invalidate_types_internal();
        }
        for session in &s.checked_out {
            session.get().invalidate_types_internal();
        }
    }

    fn take_reset_failures(&self) -> u64 {
        self.inner.reset_failures.swap(0, Ordering::Relaxed)
    }

    fn stats(&self) -> (usize, usize, usize, usize, usize, usize) {
        let s = self.inner.state.lock();
        (
            s.idle.len(),
            s.checked_out.len(),
            s.connecting,
            s.resetting,
            s.closing,
            self.inner.waiting.load(Ordering::Relaxed),
        )
    }

    #[expect(clippy::same_name_method, reason = "PyO3 garbage collector slot")]
    fn __traverse__(&self, visit: PyVisit<'_>) -> Result<(), PyTraverseError> {
        visit.call(&self.template)?;
        let s = self.inner.state.lock();
        for (session, _) in &s.idle {
            visit.call(session)?;
        }
        for session in &s.checked_out {
            visit.call(session)?;
        }
        drop(s);
        Ok(())
    }
}

impl Drop for SyncPoolCore {
    fn drop(&mut self) {
        // Idle watchers and timers otherwise keep an abandoned pool running.
        // Never wait for cleanup here or touch the parent runtime after fork.
        if self.inner.pid == std::process::id() {
            self.begin_close();
        }
    }
}

impl SyncPoolCore {
    fn begin_close(&self) {
        let to_retire: Vec<Py<SessionHandle>> = {
            let mut s = self.inner.state.lock();
            if s.closed {
                return;
            }
            s.closed = true;
            s.refill = None;
            if let Some(handle) = s.timer.take() {
                handle.abort();
            }
            #[cfg(unix)]
            if let Some(handle) = s.idle_sweep.take() {
                handle.abort();
            }
            self.inner.gate.close();
            // A borrower may itself be closing the pool. Transfer retirement
            // here rather than waiting for its context manager to return.
            let mut list = std::mem::take(&mut s.checked_out);
            list.extend(s.idle.drain(..).map(|(session, _)| session));
            s.closing = s.closing.saturating_add(list.len());
            self.inner.signal_if_drained(&s);
            drop(s);
            list
        };
        for session in to_retire {
            self.inner.spawn_retire(session, None);
        }
    }

    fn abort_warm(&self, py: Python<'_>, sessions: Vec<(Py<SessionHandle>, OwnedSemaphorePermit)>) {
        for (session, permit) in sessions {
            {
                let mut s = self.inner.state.lock();
                s.connecting = s.connecting.saturating_sub(1);
                s.closing = s.closing.saturating_add(1);
            }
            session.get().retire_internal();
            let closed = session
                .get()
                .closed_sync(py, Some(self.inner.cleanup_timeout.as_secs_f64()))
                .unwrap_or(false);
            if closed {
                let mut s = self.inner.state.lock();
                s.closing = s.closing.saturating_sub(1);
                self.inner.signal_if_drained(&s);
                drop(s);
                drop(permit);
            } else {
                self.inner.spawn_retire(session, Some(permit));
            }
        }
    }
}
