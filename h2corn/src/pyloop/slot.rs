//! Outcome slot connecting a pump-created asyncio Task to the tokio task
//! driving the connection. Replaces the futures oneshot + `PyTaskCompleter`
//! chain from pyo3-async-runtimes.

use std::mem;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Weak};
use std::task::{Context, Poll, Waker};

use parking_lot::Mutex;
use pyo3::prelude::*;

use super::cleanup::{CleanupTicket, RequestCleanup};
use crate::error::H2CornError;
use crate::pyloop::{PumpEvent, Shard, UnraisableError};
use crate::runtime::RequestTaskGuard;

pub(crate) type RequestSlot = TaskSlot<Result<(), H2CornError>>;

enum SlotState<T> {
    Pending {
        waker: Option<Waker>,
        task: Publication,
    },
    Done(T),
    Taken,
    /// The disconnect has its place in the loop's FIFO. A task may still
    /// be in its constructor or may return before the event runs.
    Disconnected(Option<Py<PyAny>>),
    /// The loop has taken the handle. Only the original subscription releases it.
    Cleaning(CleanupTicket),
    Abandoned,
}

enum Publication {
    Unstarted,
    StartingRequest,
    Running(Py<PyAny>),
}

enum SlotAbandonment<T> {
    Cancel(PumpEvent),
    Unstarted,
    Completed(T),
    Settled,
    AlreadyAbandoned,
}

pub(crate) trait SlotValue: Sized {
    type Guard;

    fn request(_slot: &Arc<TaskSlot<Self>>) -> Option<Weak<RequestSlot>> {
        None
    }

    fn accepted(&mut self, _shard: &Shard) {}
    fn report_unaccepted(self, shard: &Shard);
}

#[cfg(test)]
impl SlotValue for () {
    type Guard = ();

    fn report_unaccepted(self, _shard: &Shard) {}
}

impl SlotValue for Result<(), H2CornError> {
    type Guard = RequestTaskGuard;

    fn request(slot: &Arc<RequestSlot>) -> Option<Weak<RequestSlot>> {
        Some(Arc::downgrade(slot))
    }

    fn accepted(&mut self, shard: &Shard) {
        if let Err(error) = self {
            crate::server::report_request_error(shard.log_format, error);
        }
    }

    fn report_unaccepted(self, shard: &Shard) {
        if let Err(error) = self {
            shard.push(PumpEvent::ReportUnraisable {
                error: Box::new(UnraisableError::H2Corn(error)),
            });
        }
    }
}

impl SlotValue for PyResult<Py<PyAny>> {
    type Guard = ();

    fn report_unaccepted(self, shard: &Shard) {
        if let Err(error) = self {
            shard.push(PumpEvent::ReportUnraisable {
                error: Box::new(UnraisableError::Python(error)),
            });
        }
    }
}

/// Single-value rendezvous filled by the pump (loop thread) and awaited by a
/// tokio task. Also carries the `asyncio.Task` handle for cancellation.
///
/// `Guard` is slot-owned state that drops with the slot's final owner —
/// request slots use it for teardown accounting keyed to their own drop
/// order (see `runtime::RequestTaskGuard`).
pub(crate) struct TaskSlot<T: SlotValue> {
    state: Mutex<SlotState<T>>,
    guard: T::Guard,
    pub(crate) finish_on_disconnect: AtomicBool,
}

impl<T: SlotValue<Guard = ()>> TaskSlot<T> {
    pub(crate) fn new() -> Arc<Self> {
        Self::with_guard(())
    }

    pub(crate) fn fill(&self, value: T) -> Result<(), T> {
        self.publish(value)
    }
}

impl RequestSlot {
    /// Only requests can issue receives during construction. Once started,
    /// cancellation must keep its FIFO position relative to those deliveries.
    pub(super) fn start_request(&self) -> bool {
        let mut state = self.state.lock();
        let SlotState::Pending { task, .. } = &mut *state else {
            return false;
        };
        debug_assert!(matches!(task, Publication::Unstarted));
        *task = Publication::StartingRequest;
        drop(state);
        true
    }

    /// A body probe started no task and issued no Python receives. While
    /// waiting, cancellation simply prevents a second start, just as when
    /// a request is abandoned before the pump sees it for the first time.
    pub(super) fn defer_request(&self) -> bool {
        let mut state = self.state.lock();
        let SlotState::Pending { task, .. } = &mut *state else {
            return false;
        };
        debug_assert!(matches!(task, Publication::StartingRequest));
        *task = Publication::Unstarted;
        drop(state);
        true
    }

    pub(crate) fn fill_request(
        &self,
        outcome: Result<(), H2CornError>,
    ) -> Result<(), Result<(), H2CornError>> {
        // Withdraw queued application output before waking the driver. Its
        // own response to a pre-commit error is not application output.
        if outcome.is_err() {
            self.guard.application_failed();
        }
        self.publish(outcome)
    }

    /// Called once on this request's loop. Key the anchor by the handle
    /// the loop issued, not by whatever a tracing wrapper passes to us.
    pub(super) fn take_disconnected_task(&self, cleanup: &RequestCleanup) -> Option<Py<PyAny>> {
        let mut state = self.state.lock();
        let SlotState::Disconnected(handle) = &mut *state else {
            return None;
        };
        let task = handle.take()?;
        *state = SlotState::Cleaning(cleanup.ticket(&task));
        drop(state);
        Some(task)
    }

    /// A result without a waiter can precede the disconnect event itself.
    /// Retire its reservation too; release Python references outside the lock.
    pub(super) fn finish_disconnect(&self) {
        let previous = {
            let mut state = self.state.lock();
            if !matches!(*state, SlotState::Disconnected(_) | SlotState::Cleaning(_)) {
                return;
            }
            mem::replace(&mut *state, SlotState::Abandoned)
        };
        if let SlotState::Cleaning(ticket) = previous {
            ticket.release();
        }
    }
}

impl<T: SlotValue> TaskSlot<T> {
    pub(crate) fn with_guard(guard: T::Guard) -> Arc<Self> {
        Arc::new(Self {
            state: Mutex::new(SlotState::Pending {
                waker: None,
                task: Publication::Unstarted,
            }),
            guard,
            finish_on_disconnect: AtomicBool::new(false),
        })
    }

    /// Fill the slot and wake its waiter, returning any outcome no waiter took.
    fn publish(&self, value: T) -> Result<(), T> {
        let (waker, task) = {
            let mut state = self.state.lock();
            let SlotState::Pending { waker, task } = &mut *state else {
                return Err(value);
            };
            let pending = (waker.take(), mem::replace(task, Publication::Unstarted));
            *state = SlotState::Done(value);
            drop(state);
            pending
        };
        drop(task);
        if let Some(waker) = waker {
            waker.wake();
        }
        Ok(())
    }

    /// Record the `asyncio.Task` driving this slot. The strong reference is
    /// load-bearing: event loops keep only weak references to tasks, so the
    /// slot anchors the Task for the lifetime of the request that awaits it.
    pub(crate) fn set_task(&self, task: Py<PyAny>) -> Option<Py<PyAny>> {
        let mut state = self.state.lock();
        match &mut *state {
            SlotState::Pending {
                task: task_slot, ..
            } => {
                debug_assert!(
                    !matches!(task_slot, Publication::Running(_)),
                    "task slot is written once"
                );
                *task_slot = Publication::Running(task);
                None
            },
            SlotState::Disconnected(handle) => {
                debug_assert!(handle.is_none());
                let previous = handle.replace(task);
                drop(state);
                drop(previous);
                None
            },
            SlotState::Abandoned => Some(task),
            SlotState::Done(_) | SlotState::Taken | SlotState::Cleaning(_) => None,
        }
    }

    /// The request owner orders its cancellation relative to disconnect. If
    /// the pump is constructing the task, reserve that position now and let
    /// `set_task` supply the handle before the pump drains the next event.
    fn abandon(self: &Arc<Self>) -> SlotAbandonment<T> {
        let mut state = self.state.lock();
        let mut retired = None;
        let abandonment = match &mut *state {
            SlotState::Pending { task, waker } => {
                retired = waker.take();
                let publication = mem::replace(task, Publication::Unstarted);
                if !matches!(publication, Publication::Unstarted)
                    && let Some(slot) = T::request(self)
                {
                    *state = SlotState::Disconnected(match publication {
                        Publication::Running(task) => Some(task),
                        Publication::Unstarted | Publication::StartingRequest => None,
                    });
                    SlotAbandonment::Cancel(PumpEvent::DisconnectRequest {
                        slot,
                        finish: self.finish_on_disconnect.load(Ordering::Acquire),
                    })
                } else {
                    *state = SlotState::Abandoned;
                    if let Publication::Running(task) = publication {
                        SlotAbandonment::Cancel(PumpEvent::CancelTask { task })
                    } else {
                        SlotAbandonment::Unstarted
                    }
                }
            },
            SlotState::Done(_) => {
                let SlotState::Done(value) = mem::replace(&mut *state, SlotState::Taken) else {
                    unreachable!()
                };
                SlotAbandonment::Completed(value)
            },
            SlotState::Taken => SlotAbandonment::Settled,
            SlotState::Abandoned | SlotState::Disconnected(_) | SlotState::Cleaning(_) => {
                SlotAbandonment::AlreadyAbandoned
            },
        };
        drop(state);
        drop(retired);
        abandonment
    }

    /// Await the outcome from the tokio side.
    pub(crate) const fn wait(self: Arc<Self>, shard: Shard) -> SlotFuture<T> {
        SlotFuture {
            slot: self,
            shard: Some(shard),
        }
    }
}

pub(crate) struct SlotFuture<T: SlotValue> {
    slot: Arc<TaskSlot<T>>,
    shard: Option<Shard>,
}

impl<T: SlotValue> Future for SlotFuture<T> {
    type Output = T;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let mut poll = {
            let mut state = self.slot.state.lock();
            match &mut *state {
                SlotState::Pending { waker, .. } => {
                    match waker {
                        Some(existing) => existing.clone_from(cx.waker()),
                        None => *waker = Some(cx.waker().clone()),
                    }
                    Poll::Pending
                },
                state @ SlotState::Done(_) => {
                    let SlotState::Done(value) = mem::replace(state, SlotState::Taken) else {
                        unreachable!()
                    };
                    Poll::Ready(value)
                },
                // Both are `Future::poll` contract violations, reachable only
                // from a bug in this crate: a slot is taken exactly once and an
                // abandoned slot is never polled again. Panicking is the
                // contract's own remedy — returning `Pending` would hang the
                // task and `Ready` would hand out a moved value.
                #[expect(
                    clippy::panic,
                    reason = "polling a completed or abandoned slot violates the Future contract"
                )]
                SlotState::Taken => panic!("slot future polled after completion"),
                #[expect(
                    clippy::panic,
                    reason = "polling a completed or abandoned slot violates the Future contract"
                )]
                SlotState::Abandoned | SlotState::Disconnected(_) | SlotState::Cleaning(_) => {
                    panic!("abandoned slot future polled")
                },
            }
        };
        if let Poll::Ready(value) = &mut poll {
            let shard = self.shard.take().expect("only a pending slot can complete");
            // HTTP and WebSocket drivers can both lose a joined error to a
            // failed or cancelled write. Report before handing it over, but
            // never run traceback formatting under the slot lock.
            value.accepted(&shard);
        }
        poll
    }
}

impl<T: SlotValue> Drop for SlotFuture<T> {
    fn drop(&mut self) {
        let Some(shard) = self.shard.take() else {
            return;
        };
        match self.slot.abandon() {
            SlotAbandonment::Cancel(event) => shard.push(event),
            SlotAbandonment::Unstarted
            | SlotAbandonment::Settled
            | SlotAbandonment::AlreadyAbandoned => {},
            SlotAbandonment::Completed(value) => value.report_unaccepted(&shard),
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::{Arc, Barrier};
    use std::thread;

    use pyo3::Python;

    use super::{SlotAbandonment, SlotState, TaskSlot};
    use crate::pyloop::ShardHandle;

    #[pyo3::pyclass]
    struct SlotAnchor {
        slot: Arc<TaskSlot<()>>,
        dropped_outside_lock: Arc<AtomicBool>,
    }

    impl Drop for SlotAnchor {
        fn drop(&mut self) {
            self.dropped_outside_lock
                .store(self.slot.state.try_lock().is_some(), Ordering::Relaxed);
        }
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute CPython FFI")]
    fn completion_releases_task_anchor_outside_slot_lock() {
        Python::initialize();
        Python::attach(|py| {
            let slot = TaskSlot::<()>::new();
            let dropped_outside_lock = Arc::new(AtomicBool::new(false));
            let task = pyo3::Py::new(py, SlotAnchor {
                slot: Arc::clone(&slot),
                dropped_outside_lock: Arc::clone(&dropped_outside_lock),
            })
            .expect("task anchor");
            assert!(slot.set_task(task.into_any()).is_none());
            slot.fill(()).expect("completion");
            assert!(dropped_outside_lock.load(Ordering::Relaxed));
        });
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute CPython FFI")]
    fn task_created_after_abandonment_is_returned_for_cancellation() {
        Python::initialize();
        Python::attach(|py| {
            let slot = TaskSlot::<()>::new();
            assert!(matches!(slot.abandon(), SlotAbandonment::Unstarted));
            assert!(slot.set_task(py.None()).is_some());
        });
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute CPython FFI")]
    fn no_late_start_or_cancellation_after_request_settlement() {
        use crate::runtime::test_fixtures;
        Python::initialize();
        Python::attach(|py| {
            let app = test_fixtures::app_runtime(py);
            let slot = super::RequestSlot::with_guard(test_fixtures::request_task_guard(&app));
            assert!(matches!(slot.abandon(), SlotAbandonment::Unstarted));
            assert!(!slot.start_request());
            drop(slot);

            let slot = super::RequestSlot::with_guard(test_fixtures::request_task_guard(&app));
            assert!(slot.start_request());
            assert!(slot.set_task(py.None()).is_none());
            assert!(matches!(slot.abandon(), SlotAbandonment::Cancel(_)));
            assert!(slot.fill_request(Ok(())).is_err());
            slot.finish_disconnect();
            let shard = app.main_shard();
            drop(app);
            assert!(
                slot.take_disconnected_task(shard.request_cleanup.get())
                    .is_none()
            );
            drop((slot, shard));
        });
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute CPython FFI")]
    fn construction_reserves_the_native_cancellation_order() {
        use super::PumpEvent;
        use crate::runtime::test_fixtures;
        Python::initialize();
        Python::attach(|py| {
            let app = test_fixtures::app_runtime(py);
            let shard = app.main_shard();
            shard.armed.store(true, Ordering::Relaxed);
            let slot = super::RequestSlot::with_guard(test_fixtures::request_task_guard(&app));
            drop(app);
            assert!(slot.start_request());
            let waiter = Arc::clone(&slot).wait(Arc::clone(&shard));
            // A WebSocket abort orders cancellation before its final event.
            // Publishing the handle later must not reverse that order.
            drop(waiter);
            shard.push(PumpEvent::StopLoop);
            assert!(slot.set_task(py.None()).is_none());
            let mut batch = Vec::new();
            assert!(!shard.drain_batch(&mut batch));
            let Some(PumpEvent::DisconnectRequest {
                slot: pending,
                finish: false,
            }) = batch.pop()
            else {
                unreachable!("cancellation holds its queue position")
            };
            let request = pending
                .upgrade()
                .expect("the subscription still owns the slot");
            assert!(Arc::ptr_eq(&request, &slot));
            drop(slot);
            request
                .take_disconnected_task(shard.request_cleanup.get())
                .expect("task published to the reserved event");
            assert!(
                request
                    .take_disconnected_task(shard.request_cleanup.get())
                    .is_none()
            );
            drop((request, shard));
            assert!(matches!(batch.pop(), Some(PumpEvent::StopLoop)));
            assert!(batch.is_empty());
            drop(batch);
        });
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute CPython FFI")]
    fn abandoning_a_running_task_returns_its_anchor_once() {
        Python::initialize();
        Python::attach(|py| {
            let slot = TaskSlot::<()>::new();
            assert!(slot.set_task(py.None()).is_none());
            assert!(matches!(
                slot.abandon(),
                SlotAbandonment::Cancel(super::PumpEvent::CancelTask { .. })
            ));
            assert!(matches!(slot.abandon(), SlotAbandonment::AlreadyAbandoned));
        });
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute CPython FFI")]
    fn dropping_an_unpolled_completed_future_discards_the_value() {
        Python::initialize();
        let shard = Python::attach(ShardHandle::test_stub);
        let slot = TaskSlot::<()>::new();
        slot.fill(()).expect("completed slot accepts its value");

        drop(Arc::clone(&slot).wait(shard));
        assert!(matches!(*slot.state.lock(), SlotState::Taken));
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute CPython FFI")]
    fn completion_abandonment_race_resolves_to_exactly_one_transition() {
        Python::initialize();
        let shard = Python::attach(ShardHandle::test_stub);
        for _ in 0..64 {
            let slot = TaskSlot::<()>::new();
            let future = Arc::clone(&slot).wait(Arc::clone(&shard));
            let fill_slot = Arc::clone(&slot);
            let barrier = Arc::new(Barrier::new(2));

            let fill_result = thread::scope(|scope| {
                let fill_barrier = Arc::clone(&barrier);
                let fill = scope.spawn(move || {
                    fill_barrier.wait();
                    fill_slot.fill(())
                });
                let abandon = scope.spawn(move || {
                    barrier.wait();
                    drop(future);
                });
                abandon.join().expect("waiter abandonment does not panic");
                fill.join().expect("slot completion does not panic")
            });

            let state = slot.state.lock();
            assert!(
                matches!(
                    (&*state, fill_result),
                    (SlotState::Taken, Ok(())) | (SlotState::Abandoned, Err(()))
                ),
                "completion acceptance and abandonment state agree"
            );
            drop(state);
        }
    }
}
