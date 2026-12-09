//! Lazy handle iterator over a `SpatialIndex`, kept beside its pymethods.

use pyo3::exceptions::PyRuntimeError;
use pyo3::{Bound, Py, PyRef, PyResult, Python, pyclass, pymethods};

use crate::HeapSize as _;
use crate::py::index::PySpatialIndex;
use crate::py::sizeof::python_sizeof;

/// Lazy ascending-handle iterator over the live range directory. Mutation
/// invalidates iteration, matching mapping iterator semantics and keeping
/// ``__length_hint__`` exact.
#[pyclass(
    name = "SpatialIndexIterator",
    module = "gometry",
    immutable_type,
    freelist = 4
)]
pub(crate) struct PySpatialIndexIter {
    pub(super) source: Py<PySpatialIndex>,
    pub(super) next_handle: usize,
    pub(super) remaining: usize,
    pub(super) generation: u64,
    pub(super) exhausted: bool,
}

#[pymethods]
impl PySpatialIndexIter {
    const fn __iter__(slf: PyRef<'_, Self>) -> PyRef<'_, Self> {
        slf
    }

    const fn __length_hint__(&self) -> usize {
        self.remaining
    }

    /// ``sys.getsizeof`` support for this iterator and its retained index.
    ///
    /// Raises
    /// ------
    /// OverflowError
    ///     If the reported size exceeds Python's platform integer range.
    fn __sizeof__(slf: &Bound<'_, Self>, py: Python<'_>) -> PyResult<isize> {
        let iterator = slf.try_borrow()?;
        let source = iterator.source.try_borrow(py)?;
        python_sizeof(
            py,
            slf.as_any(),
            size_of_val(&*source).saturating_add(source.heap_bytes()),
        )
    }

    fn __next__(&mut self, py: Python<'_>) -> PyResult<Option<usize>> {
        if self.exhausted {
            return Ok(None);
        }
        let index = self.source.try_borrow(py)?;
        if index.mutation_gen != self.generation {
            return Err(PyRuntimeError::new_err(
                "spatial index changed during iteration",
            ));
        }
        if let Some(handle) = index.rows.live_handles.next_at_or_after(self.next_handle) {
            self.next_handle = handle.wrapping_add(1);
            self.remaining = self.remaining.wrapping_sub(1);
            return Ok(Some(handle));
        }
        self.next_handle = index.rows.next_handle;
        self.remaining = 0;
        self.exhausted = true;
        Ok(None)
    }
}
