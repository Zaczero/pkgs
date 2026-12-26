//! FIFO admission to physical session slots. A slot stays reserved during connection setup and cleanup.
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use pyo3::prelude::*;
use tokio::sync::{OwnedSemaphorePermit, Semaphore, TryAcquireError};

use crate::failure::Failure;

/// Waiter accounting follows the future: dropping a cancelled acquire removes it from both queues.
struct Waiting<'a>(&'a AtomicUsize);
impl Drop for Waiting<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::Relaxed);
    }
}

pub(crate) fn acquire_permit_blocking(
    py: Python<'_>,
    slots: &Arc<Semaphore>,
    waiting: &AtomicUsize,
    limit: usize,
    timeout: Option<Duration>,
) -> PyResult<OwnedSemaphorePermit> {
    let closed = || Failure::Interface("pool is closed").python(false, false);
    match Arc::clone(slots).try_acquire_owned() {
        Ok(slot) => Ok(slot),
        Err(TryAcquireError::Closed) => Err(closed()),
        Err(TryAcquireError::NoPermits) => {
            if timeout.is_some_and(|d| d.is_zero()) {
                return Err(crate::blocking::timeout_error(
                    py,
                    "pool checkout deadline expired",
                    false,
                    false,
                ));
            }
            waiting
                .try_update(Ordering::Relaxed, Ordering::Relaxed, |n| {
                    (n < limit).then(|| n.wrapping_add(1))
                })
                .map_err(|_| Failure::PoolBusy.python(false, false))?;
            let _waiting = Waiting(waiting);
            match crate::blocking::poll_blocking(py, Arc::clone(slots).acquire_owned(), timeout) {
                Ok(Ok(slot)) => Ok(slot),
                Ok(Err(_)) => Err(closed()),
                Err(crate::blocking::WaitError::TimedOut) => Err(crate::blocking::timeout_error(
                    py,
                    "pool checkout deadline expired",
                    false,
                    false,
                )),
                Err(crate::blocking::WaitError::Py(err)) => Err(err),
            }
        },
    }
}

#[pyclass(frozen, module = "gres._lib")]
pub(crate) struct PoolGate {
    slots: Arc<Semaphore>,
    waiting: AtomicUsize,
    limit: usize,
}
#[pymethods]
impl PoolGate {
    #[new]
    fn new(size: usize, limit: usize) -> PyResult<Self> {
        if size == 0 || size > Semaphore::MAX_PERMITS {
            return Err(Failure::Input("invalid physical pool capacity").python(false, false));
        }
        Ok(Self {
            slots: Arc::new(Semaphore::new(size)),
            waiting: AtomicUsize::new(0),
            limit,
        })
    }
    #[getter]
    fn waiters(&self) -> usize {
        self.waiting.load(Ordering::Relaxed)
    }
    fn close(&self) {
        self.slots.close();
    }
    /// Reserve without enqueuing maintenance in front of an application waiter.
    fn try_acquire(&self) -> Option<PoolSlot> {
        Arc::clone(&self.slots)
            .try_acquire_owned()
            .ok()
            .map(PoolSlot::new)
    }
    async fn acquire(&self) -> PyResult<PoolSlot> {
        let closed = || Failure::Interface("pool is closed").python(false, false);
        let slot = match Arc::clone(&self.slots).try_acquire_owned() {
            Ok(slot) => slot,
            Err(TryAcquireError::Closed) => return Err(closed()),
            Err(TryAcquireError::NoPermits) => {
                self.waiting
                    .try_update(Ordering::Relaxed, Ordering::Relaxed, |n| {
                        (n < self.limit).then(|| n.wrapping_add(1))
                    })
                    .map_err(|_| Failure::PoolBusy.python(false, false))?;
                let _waiting = Waiting(&self.waiting);
                Arc::clone(&self.slots)
                    .acquire_owned()
                    .await
                    .map_err(|_| closed())?
            },
        };
        Ok(PoolSlot::new(slot))
    }
    #[pyo3(signature=(timeout=None))]
    fn acquire_sync(&self, py: Python<'_>, timeout: Option<f64>) -> PyResult<PoolSlot> {
        let timeout = crate::blocking::timeout_duration(timeout)?;
        let slot = acquire_permit_blocking(py, &self.slots, &self.waiting, self.limit, timeout)?;
        Ok(PoolSlot::new(slot))
    }
}
/// RAII reservation; the resource owner retains it until reset or physical retirement completes.
#[pyclass(frozen, module = "gres._lib")]
pub(crate) struct PoolSlot(Mutex<Option<OwnedSemaphorePermit>>);
impl PoolSlot {
    pub(crate) const fn new(slot: OwnedSemaphorePermit) -> Self {
        Self(Mutex::new(Some(slot)))
    }
    pub(crate) fn take_permit(&self) -> Option<OwnedSemaphorePermit> {
        self.0.lock().expect("slot ownership").take()
    }
}
#[pymethods]
impl PoolSlot {
    /// Release at observed cleanup, independently of when Python collects the lease.
    fn release(&self) {
        let slot = self.0.lock().expect("slot ownership").take();
        // Returning the permit can synchronously wake a Python event loop.
        drop(slot);
    }
}
