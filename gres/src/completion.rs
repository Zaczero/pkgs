//! Per-scope evidence retained independently of the caller waiting for COMMIT or RELEASE.
use std::sync::atomic::{AtomicU8, Ordering};

use pyo3::prelude::*;

/// A fresh receipt belongs to exactly one admitted finish command. No later session reuse can overwrite it.
#[pyclass(frozen, module = "gres._lib")]
pub(crate) struct Completion {
    state: AtomicU8,
    savepoint: bool,
}
impl Completion {
    /// Publish the top-level disposition once, after the final attempt to obtain its receipt.
    pub(crate) fn report(&self, counters: &crate::metrics::Counters) {
        use crate::metrics::Event;
        if !self.savepoint && self.dispatched() {
            counters.add(
                match self.outcome() {
                    Some("committed") => Event::Committed,
                    Some("rolled_back") => Event::RolledBack,
                    _ => Event::Unknown,
                },
                1,
            );
        }
    }
    pub(crate) fn sent(&self) {
        self.state.store(1, Ordering::Release);
    }
    pub(crate) fn dispatched(&self) -> bool {
        self.state.load(Ordering::Acquire) != 0
    }
    pub(crate) fn observe(&self, tag: &str) {
        let code = match tag {
            "COMMIT" => b'C',
            "ROLLBACK" => b'R',
            "RELEASE" => b'S',
            _ => return,
        };
        // ROLLBACK TO followed by RELEASE must retain the rollback disposition.
        let _first = self
            .state
            .compare_exchange(1, code, Ordering::Release, Ordering::Relaxed);
    }
}
#[pymethods]
impl Completion {
    #[new]
    #[pyo3(signature=(*,savepoint=false))]
    const fn new(savepoint: bool) -> Self {
        Self {
            state: AtomicU8::new(0),
            savepoint,
        }
    }
    #[getter]
    fn outcome(&self) -> Option<&'static str> {
        match self.state.load(Ordering::Acquire) {
            b'C' => Some("committed"),
            b'R' => Some("rolled_back"),
            b'S' => Some("released"),
            _ => None,
        }
    }
}
