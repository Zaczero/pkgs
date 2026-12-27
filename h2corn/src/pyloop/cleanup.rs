//! Request lifetime after disconnect. Only the original task callback
//! releases an anchor. Shutdown observes work; it never owns completion.

use std::collections::HashMap;
use std::mem;
use std::sync::{Arc, OnceLock, Weak};

use parking_lot::Mutex;
use pyo3::exceptions::{PyKeyboardInterrupt, PySystemExit};
use pyo3::prelude::*;
use pyo3::{PyTraverseError, PyVisit};
use tokio::sync::Notify;

use super::ShardHandle;
use super::pump::{cancel_task, task_status};

struct Detached {
    task: Py<PyAny>,
    /// Cancellation was deferred until the end of request grace.
    finish: bool,
}

type Tasks = Mutex<HashMap<usize, Detached>>;

/// The issued task may be a wrapper that forwards its inner task to the
/// callback. Keep its actual key, without a strong edge back to the owner.
pub(super) struct CleanupTicket {
    tasks: Weak<Tasks>,
    key: usize,
}

impl CleanupTicket {
    pub(super) fn release(self) {
        if let Some(tasks) = self.tasks.upgrade() {
            let removed = tasks.lock().remove(&self.key);
            // Decrefs can reenter. Never hold the map lock here.
            drop(removed);
        }
    }
}

/// asyncio keeps only weak references. Keep even a task awaiting a private
/// Future alive across cancellation and an over-budget shutdown.
#[pyclass(frozen, immutable_type, name = "_RequestCleanup")]
#[derive(Default)]
pub(super) struct RequestCleanup {
    tasks: Arc<Tasks>,
    /// Set on the owning loop at the grace cutoff. Only a zero deadline
    /// needs an immediate check after cancellation delivery.
    shutdown: OnceLock<Option<Arc<Notify>>>,
}

impl RequestCleanup {
    pub(super) fn ticket(&self, task: &Py<PyAny>) -> CleanupTicket {
        CleanupTicket {
            tasks: Arc::downgrade(&self.tasks),
            key: task.as_ptr().addr(),
        }
    }

    fn retain(&self, task: Py<PyAny>, finish: bool) {
        let previous = self
            .tasks
            .lock()
            .insert(task.as_ptr().addr(), Detached { task, finish });
        debug_assert!(previous.is_none());
        drop(previous);
    }
}

impl ShardHandle {
    pub(super) fn disconnect_request(&self, py: Python<'_>, task: Py<PyAny>, finish: bool) {
        let cleanup = self.request_cleanup.get();
        let closing = cleanup.shutdown.get().is_some();
        if finish && !closing {
            cleanup.retain(task, true);
            return;
        }
        cleanup.retain(task.clone_ref(py), false);
        cancel_task(py, task.bind(py));
        if closing {
            self.check_deadline(py, &task);
        }
    }

    pub(super) fn end_request_grace(&self, py: Python<'_>, pending: Option<Arc<Notify>>) {
        let cleanup = self.request_cleanup.get();
        let check = pending.is_some();
        cleanup
            .shutdown
            .set(pending)
            .expect("one shutdown per shard");
        // Include tasks already cancelling, but never cancel them twice.
        // Take a snapshot before calling Python; even cancel() may reenter.
        let tasks = cleanup
            .tasks
            .lock()
            .values()
            .filter(|entry| check || entry.finish)
            .map(|entry| (entry.task.clone_ref(py), entry.finish))
            .collect::<Vec<_>>();
        for (task, finish) in tasks {
            if finish {
                cancel_task(py, task.bind(py));
            }
            self.check_deadline(py, &task);
        }
    }

    fn check_deadline(&self, py: Python<'_>, task: &Py<PyAny>) {
        // FIFO behind callbacks queued by cancel(). With zero grace we don't
        // wait for further turns, even to propagate cancellation from a child.
        if let Some(Some(pending)) = self.request_cleanup.get().shutdown.get()
            && let Err(error) = self.call_soon().call1(py, (&self.request_cleanup, task))
        {
            pending.notify_one();
            error.write_unraisable(py, Some(task.bind(py)));
        }
    }
}

#[pymethods]
impl RequestCleanup {
    #[expect(
        clippy::same_name_method,
        reason = "PyO3 requires this name for the generated GC traversal slot"
    )]
    fn __traverse__(&self, visit: PyVisit<'_>) -> Result<(), PyTraverseError> {
        // Only this loop takes the lock, never across a collecting call.
        if let Some(tasks) = self.tasks.try_lock() {
            #[expect(clippy::iter_over_hash_type, reason = "GC visit order has no effect")]
            for entry in tasks.values() {
                visit.call(&entry.task)?;
            }
        }
        Ok(())
    }

    fn __clear__(&self) {
        let tasks = mem::take(&mut *self.tasks.lock());
        drop(tasks);
    }

    /// A task can be done while its original callback is still queued.
    /// Unknown status is outstanding, never a reason to release the task.
    fn __call__(&self, task: &Bound<'_, PyAny>) -> PyResult<()> {
        let Some(Some(pending)) = self.shutdown.get() else {
            return Ok(());
        };
        if !self.tasks.lock().contains_key(&task.as_ptr().addr()) {
            return Ok(());
        }
        let py = task.py();
        let mut interrupted = None;
        let done = task_status(task, |error| {
            if error.is_instance_of::<PyKeyboardInterrupt>(py)
                || error.is_instance_of::<PySystemExit>(py)
            {
                interrupted = Some(error);
            } else {
                error.write_unraisable(py, Some(task));
            }
        });
        if !matches!(done, Ok(true)) {
            pending.notify_one();
        }
        // Unlike the pump batch this callback can propagate process controls.
        done?;
        interrupted.map_or(Ok(()), Err)
    }
}

#[cfg(test)]
mod tests {
    use pyo3::prelude::*;
    use pyo3::types::PyWeakrefReference;

    use super::RequestCleanup;
    use crate::pyapi::collect_cycles;

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute CPython FFI")]
    fn request_cleanup_cycles_are_collected_once_the_shard_lets_go() {
        Python::initialize();
        Python::attach(|py| {
            let task_type = py.import("types").unwrap().getattr("ModuleType").unwrap();
            let cleanup = Py::new(py, RequestCleanup::default()).unwrap();
            let weak = [false, true].map(|finish| {
                let task = task_type.call1(("task",)).unwrap();
                task.setattr("callback", &cleanup).unwrap();
                let weak = PyWeakrefReference::new(&task).unwrap();
                cleanup.get().retain(task.unbind(), finish);
                weak
            });
            collect_cycles(py);
            assert!(weak.iter().all(|task| task.upgrade().is_some()));
            drop(cleanup);
            collect_cycles(py);
            assert!(weak.iter().all(|task| task.upgrade().is_none()));
        });
    }
}
