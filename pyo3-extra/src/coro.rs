//! Advance Python coroutines and generators via CPython's C API.

use std::ptr;

use pyo3::ffi::{self, PyIter_Send, PySendResult};
use pyo3::prelude::*;

/// Outcome of advancing a Python coroutine or generator via [`step_coroutine`].
#[derive(Debug)]
pub enum CoroStep<'py> {
    /// The coroutine or generator suspended and yielded a value (`PYGEN_NEXT`).
    Yielded(Bound<'py, PyAny>),
    /// The coroutine or generator completed and returned a value (`PYGEN_RETURN`).
    Returned(Bound<'py, PyAny>),
}

/// Advance a Python coroutine or generator by sending `None` via `PyIter_Send`.
#[inline]
pub fn step_coroutine<'py>(coro: &Bound<'py, PyAny>) -> PyResult<CoroStep<'py>> {
    let py = coro.py();
    let mut raw = ptr::null_mut();
    // SAFETY: `coro` is a live Python object and `Py_None()` is a valid
    // borrowed singleton on an attached thread. CPython returns a new owned
    // reference in `raw` on `PYGEN_NEXT` or `PYGEN_RETURN`, and sets the active
    // Python exception on `PYGEN_ERROR`.
    let status = unsafe { PyIter_Send(coro.as_ptr(), ffi::Py_None(), &raw mut raw) };
    match status {
        PySendResult::PYGEN_RETURN => {
            // SAFETY: CPython guarantees `raw` is a non-null owned reference.
            Ok(CoroStep::Returned(unsafe {
                Bound::from_owned_ptr(py, raw)
            }))
        },
        PySendResult::PYGEN_NEXT => {
            // SAFETY: CPython guarantees `raw` is a non-null owned reference.
            Ok(CoroStep::Yielded(unsafe { Bound::from_owned_ptr(py, raw) }))
        },
        PySendResult::PYGEN_ERROR => Err(PyErr::fetch(py)),
    }
}
