//! Caller-thread direct session state and exchange execution for synchronous connections and pools.
use std::os::fd::RawFd;
use std::pin::pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, Instant};

use pyo3::prelude::*;
use rustix::event::PollFlags;
use tokio::runtime::Runtime;
use tokio::sync::{oneshot, watch};

use super::{BackendMode, unavailable};
use crate::blocking::direct::{
    DirectControl, DirectOutcome, DirectRecovery, DirectWaitError, poll_blocking, poll_detached,
    poll_fd_nonblocking, run_control, run_recoverable,
};
use crate::blocking::{self, DeadlineTimer, WaitError};
use crate::catalog::{Catalog, Entry, RecordLayouts};
use crate::failure::Failure;
use crate::literal::{Destination, LiteralChecks, LiteralTargets};
use crate::metrics::Counters;
use crate::session::{Canceller, PendingReset, Session};
use crate::startup::Startup;
use crate::statements::{CommandTypes, Statements};
use crate::transaction::{Action, TransactionControl};
use crate::transport::direct::{DirectHandle, SocketInterrupt};
use crate::{columnar, copy, listener, portal, query, wire};

/// Outcome of attempting to pipeline a session reset non-blockingly on pool release.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ResetSendOutcome {
    Pipelined,
    NeedsBlocking,
    Retire,
}

/// Classification of an idle direct session probed during `SyncPoolCore::checkout_sync`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum IdleProbe {
    Dead,
    PendingReset,
    Readable,
    Clean,
}

/// Outcome of draining an in-flight pipelined reset on the calling thread during checkout.
pub(crate) enum PendingResetResult {
    Ready,
    Failed,
    TimedOut,
    Py(PyErr),
}

/// Outcome of draining idle frames (and any pending reset) on a detached background thread.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum IdleDrainOutcome {
    Alive,
    Dead,
    ResetFailed,
}

/// Exclusively owned physical PostgreSQL session driven directly on the caller thread.
pub(crate) struct DirectSession {
    pub(crate) session: Session,
    pub(crate) handle: DirectHandle,
    pub(crate) catalog: Catalog,
    pub(crate) statements: Option<Statements>,
    pub(crate) commands: Option<Box<CommandTypes>>,
    pub(crate) reset_generation: u64,
    pub(crate) pending_reset: Option<PendingReset>,
    pub(crate) mode: BackendMode,
    pub(crate) cleanup: Duration,
    pub(crate) cancel: Arc<Canceller>,
    pub(crate) counters: Option<Arc<Counters>>,
}

impl DirectSession {
    fn new(session: Session, handle: DirectHandle, mode: BackendMode, cleanup: Duration) -> Self {
        let cancel = session.canceller();
        let counters = session.wire.counters().cloned();
        let reset_generation = session.wire.statement_generation();
        Self {
            session,
            handle,
            catalog: Catalog::default(),
            statements: None,
            commands: None,
            reset_generation,
            pending_reset: None,
            mode,
            cleanup,
            cancel,
            counters,
        }
    }

    pub(crate) const fn session_affinity(&self) -> bool {
        matches!(self.mode, BackendMode::Session)
    }

    /// Drain any unsolicited frames (`N`/`S`/`A`) already buffered or readable on the socket.
    /// Returns `Err` on server `FATAL` `ErrorResponse` or unexpected EOF.
    pub(crate) async fn drain_idle(&mut self) -> Result<(), Failure> {
        if let Some(pending) = self.pending_reset.take() {
            self.session
                .finish_pending_reset(pending, &mut self.reset_generation)
                .await?;
        }
        loop {
            if !self.session.wire.has_buffered_input()
                && poll_fd_nonblocking(self.handle.raw_fd())?.is_empty()
            {
                return Ok(());
            }
            if !self.session.wire.read_ready().await? {
                return Ok(());
            }
            self.session.wire.idle_message().await?;
        }
    }

    /// Complete a pooled reset, including one already started by the borrower.
    async fn reset(&mut self) -> Result<(), Failure> {
        if let Some(pending) = self.pending_reset.take() {
            return self
                .session
                .finish_pending_reset(pending, &mut self.reset_generation)
                .await;
        }
        self.drain_idle().await?;
        let in_tx = self.session.wire.in_transaction();
        let session_affinity = self.session_affinity();
        self.session
            .reset(
                in_tx,
                session_affinity.then_some(&mut self.reset_generation),
            )
            .await
    }

    /// Start a non-blocking pipelined reset right after a one-shot pooled operation succeeds,
    /// overlapping PostgreSQL's reset execution with Python row materialization and teardown.
    fn maybe_pipeline_reset(&mut self, reset_after: bool) {
        if !reset_after
            || !self.session_affinity()
            || self.session.wire.in_transaction()
            || self.pending_reset.is_some()
        {
            return;
        }
        if !self
            .session
            .wire
            .session_observation()
            .only_automatic_statements()
        {
            return;
        }
        if let Ok(Some(pending)) = self.session.try_start_reset(self.reset_generation) {
            let flushed = pending.flushed;
            self.pending_reset = Some(pending);
            if flushed {
                self.session.wire.session_observation().queue_reset();
            }
        }
    }
}

/// Exclusive lease of a `DirectSession` held by a stateful sync handle (`Portal`, `ArrowPortal`,
/// `CopyInput`, `CopyOutput`, or `Subscription`).
///
/// While held, `state.slot` is `None`. Calling `return_clean` restores the session to `state.slot`
/// (or retires it if the session was retired concurrently). Dropping without calling `return_clean`
/// retires the session and signals `finished` so `closed_sync` never hangs.
pub(crate) struct DirectLease {
    state: Arc<DirectState>,
    session: Option<DirectSession>,
}

impl DirectLease {
    /// Hand off a newly opened stream or subscription to its sole owner. Unlike a
    /// completed query, a successful startup still has protocol work outstanding.
    /// Never finish opening on behalf of an interrupted caller and put a live
    /// transfer back into the idle session slot.
    pub(crate) fn opened<T>(
        py: Python<'_>,
        state: Arc<DirectState>,
        session: DirectSession,
        interrupted: &AtomicBool,
        result: Result<Result<T, (Failure, bool)>, DirectWaitError>,
    ) -> PyResult<(Self, T)> {
        let mut lease = Self {
            state,
            session: Some(session),
        };
        match result {
            Ok(Ok(value)) => Ok((lease, value)),
            Ok(Err((error, sent))) => {
                if error.retires() {
                    lease.retire_and_drop();
                } else {
                    lease.return_clean();
                }
                Err(error.python(sent, error.retires()))
            },
            Err(wait) => {
                if matches!(wait, DirectWaitError::TimedOut | DirectWaitError::Py(_)) {
                    interrupted.store(true, Ordering::Release);
                    lease.spawn_cancel();
                }
                lease.retire_and_drop();
                Err(match wait {
                    DirectWaitError::TimedOut => blocking::timeout_error(
                        py,
                        "operation deadline expired",
                        lease.state.observation.possibly_sent(),
                        true,
                    ),
                    DirectWaitError::Py(error) => error,
                    DirectWaitError::Retired | DirectWaitError::NoInterest => {
                        lease.state.closed_error(true, true)
                    },
                })
            },
        }
    }

    pub(crate) const fn session_mut(&mut self) -> Option<&mut DirectSession> {
        self.session.as_mut()
    }

    pub(crate) const fn state(&self) -> &Arc<DirectState> {
        &self.state
    }

    /// Spawn a best-effort out-of-band `CancelRequest` on the Tokio runtime.
    pub(crate) fn spawn_cancel(&self) {
        if let Some(ds) = &self.session {
            let cancel = Arc::clone(&ds.cancel);
            let counters = ds.counters.clone();
            let cleanup = ds.cleanup;
            self.state.rt.spawn(async move {
                let result = tokio::time::timeout(cleanup, cancel.send()).await;
                if let Some(c) = counters {
                    use crate::metrics::Event;
                    match result {
                        Ok(Ok(false)) => {},
                        Ok(Ok(true)) => c.add(Event::CancelDelivered, 1),
                        Ok(Err(_)) => c.add(Event::CancelError, 1),
                        Err(_) => c.add(Event::CancelTimeout, 1),
                    }
                }
            });
        }
    }

    /// Return the healthy session back to `DirectState::slot`.
    pub(crate) fn return_clean(&mut self) {
        if let Some(session) = self.session.take() {
            self.state.return_session(session);
        }
    }

    /// Retire and drop the session immediately.
    pub(crate) fn retire_and_drop(&mut self) {
        drop(self.session.take());
        self.state.mark_retired_and_finished();
    }
}

impl Drop for DirectLease {
    fn drop(&mut self) {
        if self.session.take().is_some() {
            self.state.mark_retired_and_finished();
        }
    }
}

/// Shared state for a caller-thread direct `SessionHandle`.
pub(crate) struct DirectState {
    pub(crate) rt: &'static Runtime,
    pub(crate) observation: Arc<wire::Observation>,
    pub(crate) idle_failure: Arc<OnceLock<Failure>>,
    pub(crate) retired: Arc<AtomicBool>,
    finished_tx: watch::Sender<bool>,
    finished_rx: watch::Receiver<bool>,
    startup_done_rx: watch::Receiver<bool>,
    startup_stop: watch::Sender<bool>,
    opening: Mutex<Option<oneshot::Receiver<Result<(), Failure>>>>,
    interrupt: OnceLock<SocketInterrupt>,
    slot: parking_lot::Mutex<Option<DirectSession>>,
    cleanup: Duration,
}

impl DirectState {
    pub(crate) fn start(
        rt: &'static Runtime,
        startup: Startup,
        observation: Arc<wire::Observation>,
        idle_failure: Arc<OnceLock<Failure>>,
        cleanup: Duration,
        mode: BackendMode,
        max_value_bytes: Option<u32>,
    ) -> Arc<Self> {
        let (startup_stop, mut startup_stopped) = watch::channel(false);
        let (finished_tx, finished_rx) = watch::channel(false);
        let (startup_done_tx, startup_done_rx) = watch::channel(false);
        let (mut ready_tx, ready_rx) = oneshot::channel();
        let retired = Arc::new(AtomicBool::new(false));

        let state = Arc::new(Self {
            rt,
            observation: Arc::clone(&observation),
            idle_failure,
            retired: Arc::clone(&retired),
            finished_tx,
            finished_rx,
            startup_done_rx,
            startup_stop,
            opening: Mutex::new(Some(ready_rx)),
            interrupt: OnceLock::new(),
            slot: parking_lot::Mutex::new(None),
            cleanup,
        });

        let state_bg = Arc::clone(&state);
        rt.spawn(async move {
            let result = tokio::select! {
                biased;
                _ = startup_stopped.changed() => None,
                () = ready_tx.closed() => None,
                r = startup.open(&observation) => Some(r),
            };
            let drain = startup.into_drain();
            let mut delivered = false;
            match result {
                Some(Ok(mut session)) => {
                    session.wire.max_value_bytes = max_value_bytes;
                    match session.wire.detach_direct() {
                        Ok(handle) => {
                            let _installed = state_bg.interrupt.set(handle.interrupt.clone());
                            let direct = DirectSession::new(session, handle, mode, cleanup);
                            let mut guard = state_bg.slot.lock();
                            if !state_bg.retired.load(Ordering::Acquire) {
                                *guard = Some(direct);
                                delivered = true;
                            }
                            drop(guard);
                            if delivered {
                                let _delivery = ready_tx.send(Ok(()));
                            }
                        },
                        Err(err) => {
                            let _delivery = ready_tx.send(Err(Failure::Io(err)));
                        },
                    }
                },
                Some(Err(error)) => {
                    let _delivery = ready_tx.send(Err(error));
                },
                None => drop(ready_tx),
            }
            drain.await;
            let _done = startup_done_tx.send_replace(true);
            if !delivered {
                let _fin = state_bg.finished_tx.send_replace(true);
            }
        });

        state
    }

    pub(crate) fn is_retiring(&self) -> bool {
        self.retired.load(Ordering::Acquire)
    }

    pub(crate) fn retire(&self) {
        self.stop(false);
    }

    fn stop(&self, expired: bool) {
        self.observation.stop_operation();
        self.retired.store(true, Ordering::Release);
        let _sent = self.startup_stop.send_replace(true);
        // A parked transaction must release locks even if its Python owner never
        // returns. Ordinary idle close still sends Terminate and TLS close_notify.
        let mut slot = self.slot.lock();
        if let Some(ds) = slot.as_ref() {
            if expired || ds.session.wire.in_transaction() {
                let parked = slot.take();
                drop(slot);
                drop(parked);
                let _fin = self.finished_tx.send_replace(true);
            }
        } else if let Some(interrupt) = self.interrupt.get() {
            // A lease can be paused in Python or sleeping indefinitely in poll(2).
            // Shutdown wakes the latter; only its owner can signal completion.
            interrupt.shutdown();
        }
    }

    pub(crate) fn mark_retired_and_finished(&self) {
        self.retire();
        let _fin = self.finished_tx.send_replace(true);
    }

    pub(crate) fn return_session(&self, session: DirectSession) {
        let mut guard = self.slot.lock();
        if self.retired.load(Ordering::Acquire) {
            drop(guard);
            drop(session);
            let _fin = self.finished_tx.send_replace(true);
        } else {
            *guard = Some(session);
        }
    }

    pub(crate) fn arm_deadline(self: &Arc<Self>, duration: Duration) -> DeadlineTimer {
        let state = Arc::downgrade(self);
        DeadlineTimer::spawn(self.rt, duration, move || {
            if let Some(state) = state.upgrade() {
                state.stop(true);
            }
        })
    }

    pub(crate) fn closed_error(&self, admitted: bool, target: bool) -> PyErr {
        self.idle_failure.get().map_or_else(
            || unavailable(admitted && target && self.observation.possibly_sent()),
            |cause| cause.python(false, true),
        )
    }

    fn take_session(&self, target: bool) -> PyResult<DirectSession> {
        if self.is_retiring() {
            return Err(self.closed_error(false, target));
        }
        self.slot
            .lock()
            .take()
            .ok_or_else(|| self.closed_error(false, target))
    }

    pub(crate) fn ready_sync(&self, py: Python<'_>, timeout: Option<f64>) -> PyResult<()> {
        let timeout = blocking::timeout_duration(timeout)?;
        if timeout.is_some_and(|d| d.is_zero()) {
            return Err(blocking::timeout_error(
                py,
                "opening deadline expired",
                false,
                false,
            ));
        }
        let rx = self
            .opening
            .lock()
            .expect("opening receiver ownership")
            .take()
            .ok_or_else(|| Failure::Interface("startup already observed").python(false, false))?;
        match blocking::poll_blocking(py, rx, timeout) {
            Ok(Ok(Ok(()))) => Ok(()),
            Ok(Ok(Err(e))) => Err(e.python(false, true)),
            Ok(Err(_)) => Err(Failure::Interface("closed during startup").python(false, true)),
            Err(WaitError::TimedOut) => Err(blocking::timeout_error(
                py,
                "opening deadline expired",
                false,
                false,
            )),
            Err(WaitError::Py(err)) => Err(err),
        }
    }

    pub(crate) async fn wait_ready_internal(&self) -> Result<(), Failure> {
        let rx = self
            .opening
            .lock()
            .expect("opening receiver ownership")
            .take()
            .ok_or(Failure::Interface("startup already observed"))?;
        rx.await
            .map_err(|_| Failure::Interface("closed during startup"))?
    }

    pub(crate) fn closed_sync(&self, py: Python<'_>, timeout: Option<f64>) -> PyResult<bool> {
        let timeout = blocking::timeout_duration(timeout)?;
        let deadline = timeout.and_then(|d| Instant::now().checked_add(d));

        let taken = self.slot.lock().take();
        if let Some(mut ds) = taken {
            let local_retired = AtomicBool::new(false);
            let remaining = deadline.map(|end| end.saturating_duration_since(Instant::now()));
            let res = {
                let fut = pin!(ds.session.wire.terminate_and_shutdown());
                poll_blocking(py, &ds.handle, &local_retired, fut, remaining)
            };
            drop(ds);
            let _fin = self.finished_tx.send_replace(true);
            if let Err(DirectWaitError::Py(err)) = res {
                return Err(err);
            }
        }

        if *self.finished_rx.borrow() && *self.startup_done_rx.borrow() {
            return Ok(true);
        }

        let remaining = deadline.map(|end| end.saturating_duration_since(Instant::now()));
        match blocking::poll_blocking(py, self.wait_closed(), remaining) {
            Ok(()) => Ok(true),
            Err(WaitError::TimedOut) => Ok(false),
            Err(WaitError::Py(err)) => Err(err),
        }
    }

    async fn wait_closed(&self) {
        let mut fin_rx = self.finished_rx.clone();
        let mut startup_rx = self.startup_done_rx.clone();
        drop(fin_rx.wait_for(|&done| done).await);
        drop(startup_rx.wait_for(|&done| done).await);
    }

    /// Only the shutdown exchange has a deadline. An active direct lease can outlive
    /// the caller's wait; keep the pool slot until its owner releases the socket.
    pub(crate) async fn close_detached(&self, timeout: Duration) {
        let taken = self.slot.lock().take();
        if let Some(mut ds) = taken {
            let _joined = self
                .rt
                .spawn_blocking(move || {
                    let local_retired = AtomicBool::new(false);
                    let fut = pin!(ds.session.wire.terminate_and_shutdown());
                    let _res = poll_detached(&ds.handle, &local_retired, fut, Some(timeout));
                })
                .await;
            let _fin = self.finished_tx.send_replace(true);
        }
        self.wait_closed().await;
    }

    /// Attempt to send a session-affinity reset query non-blockingly on pool release.
    pub(crate) fn try_pipeline_reset(&self) -> ResetSendOutcome {
        if self.is_retiring() {
            return ResetSendOutcome::Retire;
        }
        let mut guard = self.slot.lock();
        let Some(ds) = guard.as_mut() else {
            return ResetSendOutcome::NeedsBlocking;
        };
        if let Some(pending) = &ds.pending_reset {
            return if pending.flushed {
                ResetSendOutcome::Pipelined
            } else {
                ResetSendOutcome::NeedsBlocking
            };
        }
        if !ds.session_affinity() || ds.session.wire.in_transaction() {
            return ResetSendOutcome::NeedsBlocking;
        }
        match ds.session.try_start_reset(ds.reset_generation) {
            Ok(Some(pending)) => {
                let flushed = pending.flushed;
                ds.pending_reset = Some(pending);
                if flushed {
                    ResetSendOutcome::Pipelined
                } else {
                    ResetSendOutcome::NeedsBlocking
                }
            },
            Ok(None) => ResetSendOutcome::NeedsBlocking,
            Err(_) => {
                drop(guard);
                self.retire();
                ResetSendOutcome::Retire
            },
        }
    }

    /// Run a pooled session reset from a `spawn_blocking` thread without Python attachment.
    pub(crate) fn reset_detached(&self, timeout: Duration) -> Result<(), Failure> {
        if self.is_retiring() {
            return Err(Failure::Interface("connection unavailable"));
        }
        let Some(mut ds) = self.slot.lock().take() else {
            return Err(Failure::Interface("connection unavailable"));
        };
        let res = {
            let handle = ds.handle.clone_handle();
            let fut = pin!(ds.reset());
            poll_detached(&handle, &self.retired, fut, Some(timeout))
        };
        match res {
            Ok(Ok(())) => {
                self.return_session(ds);
                Ok(())
            },
            Ok(Err(err)) => {
                drop(ds);
                self.mark_retired_and_finished();
                Err(err)
            },
            Err(_) => {
                drop(ds);
                self.mark_retired_and_finished();
                Err(Failure::Io(std::io::ErrorKind::TimedOut.into()))
            },
        }
    }

    /// Non-blocking checkout probe for `SyncPoolCore::checkout_sync`.
    #[expect(
        clippy::significant_drop_tightening,
        reason = "slot lock must remain held during poll(2) so the BorrowedFd stays valid"
    )]
    pub(crate) fn probe_idle_for_checkout(&self) -> IdleProbe {
        if self.is_retiring() {
            return IdleProbe::Dead;
        }
        let guard = self.slot.lock();
        let Some(ds) = guard.as_ref() else {
            return IdleProbe::Dead;
        };
        if ds.pending_reset.is_some() {
            return IdleProbe::PendingReset;
        }
        if ds.session.wire.has_buffered_input() {
            return IdleProbe::Readable;
        }
        match poll_fd_nonblocking(ds.handle.raw_fd()) {
            Ok(flags) if flags.is_empty() => IdleProbe::Clean,
            Ok(flags) if flags.intersects(PollFlags::ERR | PollFlags::HUP | PollFlags::NVAL) => {
                IdleProbe::Dead
            },
            Ok(_) => IdleProbe::Readable,
            Err(_) => IdleProbe::Dead,
        }
    }

    /// Drain an in-flight pipelined reset on the calling thread during `checkout_sync`.
    pub(crate) fn finish_pending_reset_sync(
        &self,
        py: Python<'_>,
        timeout: Duration,
    ) -> PendingResetResult {
        if self.is_retiring() {
            return PendingResetResult::Failed;
        }
        let Some(mut ds) = self.slot.lock().take() else {
            return PendingResetResult::Failed;
        };
        let Some(pending) = ds.pending_reset.take() else {
            self.return_session(ds);
            return PendingResetResult::Ready;
        };
        let res = {
            let handle = &ds.handle;
            let session = &mut ds.session;
            let reset_generation = &mut ds.reset_generation;
            let fut = pin!(session.finish_pending_reset(pending, reset_generation));
            poll_blocking(py, handle, &self.retired, fut, Some(timeout))
        };
        match res {
            Ok(Ok(())) => {
                self.return_session(ds);
                if self.is_retiring() {
                    PendingResetResult::Failed
                } else {
                    PendingResetResult::Ready
                }
            },
            Ok(Err(err)) => {
                let _stored = self.idle_failure.set(err);
                drop(ds);
                self.mark_retired_and_finished();
                PendingResetResult::Failed
            },
            Err(DirectWaitError::TimedOut) => {
                drop(ds);
                self.mark_retired_and_finished();
                PendingResetResult::TimedOut
            },
            Err(DirectWaitError::Py(err)) => {
                drop(ds);
                self.mark_retired_and_finished();
                PendingResetResult::Py(err)
            },
            Err(DirectWaitError::Retired | DirectWaitError::NoInterest) => {
                drop(ds);
                self.mark_retired_and_finished();
                PendingResetResult::Failed
            },
        }
    }

    /// Return the raw fd of this idle direct session if it is alive and currently parked in `slot`.
    pub(crate) fn raw_fd_if_idle(&self) -> Option<RawFd> {
        if self.is_retiring() {
            return None;
        }
        self.slot.lock().as_ref().map(|ds| ds.handle.raw_fd())
    }

    /// Drain unsolicited idle messages (`N`/`S`/`A`) from a readable idle session.
    /// Finishes any in-flight pipelined reset first.
    pub(crate) fn drain_idle_detached(&self, timeout: Duration) -> IdleDrainOutcome {
        if self.is_retiring() {
            return IdleDrainOutcome::Dead;
        }
        let Some(mut ds) = self.slot.lock().take() else {
            return IdleDrainOutcome::Dead;
        };
        let had_pending_reset = ds.pending_reset.is_some();
        let res = {
            let handle = ds.handle.clone_handle();
            let fut = pin!(async { ds.drain_idle().await });
            poll_detached(&handle, &self.retired, fut, Some(timeout))
        };
        match res {
            Ok(Ok(())) => {
                self.return_session(ds);
                if self.is_retiring() {
                    IdleDrainOutcome::Dead
                } else {
                    IdleDrainOutcome::Alive
                }
            },
            Ok(Err(err)) => {
                let _stored = self.idle_failure.set(err);
                drop(ds);
                self.mark_retired_and_finished();
                if had_pending_reset {
                    IdleDrainOutcome::ResetFailed
                } else {
                    IdleDrainOutcome::Dead
                }
            },
            Err(_) => {
                drop(ds);
                self.mark_retired_and_finished();
                if had_pending_reset {
                    IdleDrainOutcome::ResetFailed
                } else {
                    IdleDrainOutcome::Dead
                }
            },
        }
    }

    /// Run a recoverable exchange directly on the calling thread, draining idle frames first.
    fn finish_recoverable<T>(
        &self,
        py: Python<'_>,
        interrupted: &AtomicBool,
        target: bool,
        ds: DirectSession,
        outcome: DirectOutcome<Result<T, (Failure, bool)>>,
    ) -> PyResult<T> {
        if outcome.retire {
            drop(ds);
            self.mark_retired_and_finished();
        } else {
            self.return_session(ds);
        }

        match outcome.result {
            Ok(Ok(val)) => Ok(val),
            Ok(Err((e, sent))) => Err(e.python(sent, e.retires() || outcome.retire)),
            Err(DirectWaitError::TimedOut) => {
                interrupted.store(true, Ordering::Release);
                Err(blocking::timeout_error(
                    py,
                    "operation deadline expired",
                    self.observation.possibly_sent(),
                    self.is_retiring(),
                ))
            },
            Err(DirectWaitError::Py(err)) => {
                interrupted.store(true, Ordering::Release);
                Err(err)
            },
            Err(DirectWaitError::Retired | DirectWaitError::NoInterest) => {
                Err(self.closed_error(true, target))
            },
        }
    }
}

macro_rules! run_direct_exchange {
    ($state:expr, $py:expr, $interrupted:expr, $target:expr, $timeout:expr, |$ds:ident| $body:expr) => {{
        let timeout = blocking::timeout_duration($timeout)?;
        if timeout.is_some_and(|d| d.is_zero()) {
            return Err(blocking::timeout_error(
                $py,
                "deadline expired before dispatch",
                false,
                false,
            ));
        }
        let mut $ds = $state.take_session($target)?;
        let cancel = Arc::clone(&$ds.cancel);
        let counters = $ds.counters.clone();
        let cleanup = $ds.cleanup;
        let handle = $ds.handle.clone_handle();
        let recovery = DirectRecovery {
            rt: $state.rt,
            cancel: &cancel,
            counters: counters.as_ref(),
            cleanup,
        };
        let outcome = {
            let fut = pin!(async {
                if let Err(err) = $ds.drain_idle().await {
                    return Err((err, false));
                }
                $body
            });
            run_recoverable($py, &handle, &$state.retired, fut, timeout, &recovery)
        };
        $state.finish_recoverable($py, $interrupted, $target, $ds, outcome)
    }};
}

impl DirectState {
    pub(crate) fn transaction_sync(
        &self,
        py: Python<'_>,
        interrupted: &AtomicBool,
        receipt: &TransactionControl,
        action: Action,
        timeout: Option<f64>,
    ) -> PyResult<()> {
        let timeout = blocking::timeout_duration(timeout)?;
        if timeout.is_some_and(|d| d.is_zero()) {
            return Err(blocking::timeout_error(
                py,
                "deadline expired before dispatch",
                false,
                false,
            ));
        }
        let mut ds = self.take_session(true)?;
        let handle = ds.handle.clone_handle();
        let counters = ds.counters.clone();
        let control = DirectControl {
            receipt,
            counters: counters.as_ref(),
            cleanup: ds.cleanup,
        };
        let outcome = {
            let fut = pin!(async {
                ds.drain_idle().await.map_err(|e| (e, false))?;
                receipt.execute(&mut ds.session.wire, action).await
            });
            run_control(py, &handle, &self.retired, fut, timeout, &control)
        };
        self.finish_recoverable(py, interrupted, true, ds, outcome)
    }

    pub(crate) fn execute_sync(
        &self,
        py: Python<'_>,
        interrupted: &AtomicBool,
        query: &[u8],
        reset_after: bool,
        timeout: Option<f64>,
    ) -> PyResult<String> {
        run_direct_exchange!(self, py, interrupted, true, timeout, |ds| {
            let res = ds.session.execute(query).await;
            if res.is_ok() {
                ds.maybe_pipeline_reset(reset_after);
            }
            res
        })
    }

    pub(crate) fn run_query_blocking(
        &self,
        py: Python<'_>,
        interrupted: &AtomicBool,
        query: query::Query,
        retain: query::Retention,
        reset_after: bool,
        timeout: Option<f64>,
    ) -> PyResult<query::Rows> {
        run_direct_exchange!(self, py, interrupted, true, timeout, |ds| {
            let mut sent = false;
            let res = query
                .run(&mut ds.session.wire, &mut sent, retain)
                .await
                .map_err(|e| (e, sent));
            if res.is_ok() {
                ds.maybe_pipeline_reset(reset_after);
            }
            res
        })
    }

    pub(crate) fn fetch_described_sync(
        &self,
        py: Python<'_>,
        interrupted: &AtomicBool,
        fetch: query::fetch::Fetch,
        reset_after: bool,
        timeout: Option<f64>,
    ) -> PyResult<(query::Description, Option<query::fetch::Completed>)> {
        run_direct_exchange!(self, py, interrupted, true, timeout, |ds| {
            let mut sent = false;
            let session_affinity = ds.session_affinity();
            let cache =
                (fetch.auto && ds.mode != BackendMode::Transaction).then_some(&mut ds.statements);
            let res = fetch
                .run(&mut ds.session.wire, &mut sent, session_affinity, cache)
                .await
                .map_err(|e| (e, sent));
            if matches!(&res, Ok((_, Some(_)))) {
                ds.maybe_pipeline_reset(reset_after);
            }
            res
        })
    }

    pub(crate) fn prepare_sync(
        &self,
        py: Python<'_>,
        interrupted: &AtomicBool,
        sql: &str,
        named: bool,
        checks: Option<Py<LiteralChecks>>,
        timeout: Option<f64>,
    ) -> PyResult<query::Description> {
        run_direct_exchange!(self, py, interrupted, false, timeout, |ds| {
            crate::statements::prepare(&mut ds.session.wire, sql, named, checks)
                .await
                .map_err(|e| (e, false))
        })
    }

    pub(crate) fn close_prepared_sync(
        &self,
        py: Python<'_>,
        interrupted: &AtomicBool,
        name: &str,
        timeout: Option<f64>,
    ) -> PyResult<()> {
        run_direct_exchange!(self, py, interrupted, false, timeout, |ds| {
            crate::statements::close(&mut ds.session.wire, name)
                .await
                .map_err(|e| (e, false))?;
            ds.session
                .wire
                .session_observation()
                .closed_explicit_statement();
            Ok(())
        })
    }

    pub(crate) fn describe_sync(
        &self,
        py: Python<'_>,
        interrupted: &AtomicBool,
        sql: String,
        result: query::ResultMode,
        auto: Option<bool>,
        checks: Option<Py<LiteralChecks>>,
        timeout: Option<f64>,
    ) -> PyResult<query::Description> {
        run_direct_exchange!(self, py, interrupted, false, timeout, |ds| {
            let session_affinity = ds.session_affinity();
            let mode = ds.mode;
            let wire = &mut ds.session.wire;
            if let Some(types) = checks {
                types.get().confirm(wire).await.map_err(|e| (e, false))?;
                let mut d = query::describe(
                    wire,
                    query::Statement::Unnamed(&sql),
                    result,
                    query::Boundary::Checkpoint,
                )
                .await
                .map_err(|e| (e, false))?;
                d.target = query::Target::Literal(sql, types);
                Ok(d)
            } else if auto.is_none()
                && result == query::ResultMode::Discard
                && !wire.in_transaction()
            {
                ds.commands
                    .get_or_insert_with(Box::<CommandTypes>::default)
                    .describe(wire, sql)
                    .await
                    .map_err(|e| (e, false))
            } else {
                crate::statements::describe(
                    wire,
                    sql,
                    result,
                    query::Boundary::Checkpoint,
                    session_affinity,
                    (auto == Some(true) && mode != BackendMode::Transaction)
                        .then_some(&mut ds.statements),
                )
                .await
                .map(|(description, _)| description)
                .map_err(|e| (e, false))
            }
        })
    }

    pub(crate) fn literal_types_sync(
        &self,
        py: Python<'_>,
        interrupted: &AtomicBool,
        types: Arc<[(Destination, bool)]>,
        timeout: Option<f64>,
    ) -> PyResult<LiteralTargets> {
        run_direct_exchange!(self, py, interrupted, false, timeout, |ds| {
            let session_affinity = ds.session_affinity();
            LiteralTargets::resolve(
                &mut ds.session.wire,
                types,
                &mut ds.catalog,
                session_affinity,
            )
            .await
            .map_err(|e| (e, false))
        })
    }

    pub(crate) fn describe_types_sync(
        &self,
        py: Python<'_>,
        interrupted: &AtomicBool,
        oids: &[u32],
        timeout: Option<f64>,
    ) -> PyResult<Vec<Entry>> {
        run_direct_exchange!(self, py, interrupted, false, timeout, |ds| {
            let session_affinity = ds.session_affinity();
            ds.catalog
                .describe(&mut ds.session.wire, oids, session_affinity)
                .await
                .map_err(|e| (e, false))
        })
    }

    pub(crate) fn describe_records_sync(
        &self,
        py: Python<'_>,
        interrupted: &AtomicBool,
        oids: &[u32],
        timeout: Option<f64>,
    ) -> PyResult<RecordLayouts> {
        run_direct_exchange!(self, py, interrupted, false, timeout, |ds| {
            let session_affinity = ds.session_affinity();
            ds.catalog
                .records(&mut ds.session.wire, oids, session_affinity)
                .await
                .map_err(|e| (e, false))
        })
    }

    pub(crate) fn catalog_sync(
        &self,
        py: Python<'_>,
        interrupted: &AtomicBool,
        sql: &str,
        params: &[String],
        timeout: Option<f64>,
    ) -> PyResult<Vec<Vec<Option<String>>>> {
        run_direct_exchange!(self, py, interrupted, false, timeout, |ds| {
            let preserve_target = ds.session_affinity() || ds.session.wire.in_transaction();
            query::catalog(&mut ds.session.wire, sql, params, preserve_target)
                .await
                .map_err(|e| (e, false))
        })
    }

    pub(crate) fn execute_group_sync(
        &self,
        py: Python<'_>,
        interrupted: &AtomicBool,
        group: crate::batch::Group,
        timeout: Option<f64>,
    ) -> PyResult<(usize, u128)> {
        run_direct_exchange!(self, py, interrupted, true, timeout, |ds| {
            group
                .run(&mut ds.session.wire)
                .await
                .map_err(|err| (err, true))
        })
    }

    pub(crate) fn reset_sync(
        &self,
        py: Python<'_>,
        interrupted: &AtomicBool,
        timeout: Option<f64>,
    ) -> PyResult<()> {
        let timeout = blocking::timeout_duration(timeout)?;
        if timeout.is_some_and(|d| d.is_zero()) {
            return Err(blocking::timeout_error(
                py,
                "deadline expired before dispatch",
                false,
                false,
            ));
        }
        let mut ds = self.take_session(false)?;
        let effective = Some(timeout.map_or(self.cleanup, |t| t.min(self.cleanup)));
        // Reset is already cleanup. Never cancel and drain it for a second
        // allowance: no borrower may use a partially reset session anyway.
        let result = {
            let handle = ds.handle.clone_handle();
            let fut = pin!(ds.reset());
            poll_blocking(py, &handle, &self.retired, fut, effective)
        };
        if matches!(result, Ok(Ok(()))) {
            self.return_session(ds);
        } else {
            drop(ds);
            self.mark_retired_and_finished();
        }
        match result {
            Ok(Ok(())) => Ok(()),
            Ok(Err(e)) => Err(e.python(false, true)),
            Err(DirectWaitError::TimedOut) => {
                interrupted.store(true, Ordering::Release);
                Err(blocking::timeout_error(
                    py,
                    "operation deadline expired",
                    false,
                    true,
                ))
            },
            Err(DirectWaitError::Py(err)) => {
                interrupted.store(true, Ordering::Release);
                Err(err)
            },
            Err(DirectWaitError::Retired | DirectWaitError::NoInterest) => {
                Err(self.closed_error(false, false))
            },
        }
    }

    pub(crate) fn stream_sync(
        self: &Arc<Self>,
        py: Python<'_>,
        interrupted: &AtomicBool,
        query: query::Query,
        count: i32,
        timeout: Option<f64>,
    ) -> PyResult<portal::Portal> {
        let timeout = blocking::timeout_duration(timeout)?;
        if timeout.is_some_and(|d| d.is_zero()) {
            return Err(blocking::timeout_error(
                py,
                "deadline expired before dispatch",
                false,
                false,
            ));
        }
        let ds = self.take_session(true)?;
        portal::open_direct(py, Arc::clone(self), ds, interrupted, query, count, timeout)
    }

    pub(crate) fn stream_arrow_sync(
        self: &Arc<Self>,
        py: Python<'_>,
        interrupted: &AtomicBool,
        query: query::Query,
        count: i32,
        layout: &columnar::ArrowLayout,
        timeout: Option<f64>,
    ) -> PyResult<columnar::ArrowPortal> {
        let timeout = blocking::timeout_duration(timeout)?;
        if timeout.is_some_and(|d| d.is_zero()) {
            return Err(blocking::timeout_error(
                py,
                "deadline expired before dispatch",
                false,
                false,
            ));
        }
        let ds = self.take_session(true)?;
        columnar::open_direct(
            py,
            Arc::clone(self),
            ds,
            interrupted,
            query,
            count,
            layout,
            timeout,
        )
    }

    pub(crate) fn copy_in_sync(
        self: &Arc<Self>,
        py: Python<'_>,
        interrupted: &AtomicBool,
        sql: &str,
        checks: Option<&LiteralChecks>,
        timeout: Option<f64>,
    ) -> PyResult<copy::CopyInput> {
        let timeout = blocking::timeout_duration(timeout)?;
        if timeout.is_some_and(|d| d.is_zero()) {
            return Err(blocking::timeout_error(
                py,
                "deadline expired before dispatch",
                false,
                false,
            ));
        }
        let ds = self.take_session(true)?;
        copy::receive_direct(py, Arc::clone(self), ds, interrupted, sql, checks, timeout)
    }

    pub(crate) fn copy_out_sync(
        self: &Arc<Self>,
        py: Python<'_>,
        interrupted: &AtomicBool,
        sql: &str,
        checks: Option<&LiteralChecks>,
        timeout: Option<f64>,
    ) -> PyResult<copy::CopyOutput> {
        let timeout = blocking::timeout_duration(timeout)?;
        if timeout.is_some_and(|d| d.is_zero()) {
            return Err(blocking::timeout_error(
                py,
                "deadline expired before dispatch",
                false,
                false,
            ));
        }
        let ds = self.take_session(true)?;
        copy::transmit_direct(py, Arc::clone(self), ds, interrupted, sql, checks, timeout)
    }

    pub(crate) fn listen_sync(
        self: &Arc<Self>,
        py: Python<'_>,
        interrupted: &AtomicBool,
        registration: listener::Registration,
        timeout: Option<f64>,
    ) -> PyResult<listener::Subscription> {
        let timeout = blocking::timeout_duration(timeout)?;
        if timeout.is_some_and(|d| d.is_zero()) {
            return Err(blocking::timeout_error(
                py,
                "deadline expired before dispatch",
                false,
                false,
            ));
        }
        let ds = self.take_session(true)?;
        listener::serve_direct(py, Arc::clone(self), ds, interrupted, registration, timeout)
    }
}
