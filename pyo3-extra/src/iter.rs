//! Optional Python iterator and length admission for capacity planning.

use pyo3::ffi;
use pyo3::prelude::*;
use pyo3::types::PyIterator;

fn type_has_slot(value: &Bound<'_, PyAny>, slot: std::ffi::c_int) -> bool {
    let ty = value.get_type_ptr();
    // SAFETY: `ty` is the live borrowed type pointer of `value`, and `slot`
    // is one of the public, supported slot identifiers used below.
    unsafe { !ffi::PyType_GetSlot(ty, slot).is_null() }
}

/// Whether the type supplies Python's iterator or legacy sequence protocol.
///
/// Instance attributes named ``__iter__`` and ``__getitem__`` do not
/// participate in implicit special-method lookup.
pub fn has_iter_protocol(value: &Bound<'_, PyAny>) -> bool {
    type_has_slot(value, ffi::Py_tp_iter) || type_has_slot(value, ffi::Py_sq_item)
}

/// Acquire a Python iterator, returning `None` only when the value has neither
/// the iterator nor legacy sequence protocol. Errors raised by a supplied
/// protocol are returned unchanged.
pub fn iter_or_none<'py>(value: &Bound<'py, PyAny>) -> PyResult<Option<Bound<'py, PyIterator>>> {
    if has_iter_protocol(value) {
        value.try_iter().map(Some)
    } else {
        Ok(None)
    }
}

/// Read Python's size only when the type supplies a length slot.
///
/// Missing length is normal for a one-shot iterator. Calling `len()` after
/// classification preserves the provider's descriptor behavior and exception.
/// Acquire the iterator first so its provider's exception keeps precedence.
pub fn optional_len(value: &Bound<'_, PyAny>) -> PyResult<Option<usize>> {
    if !type_has_slot(value, ffi::Py_mp_length) && !type_has_slot(value, ffi::Py_sq_length) {
        return Ok(None);
    }
    value.len().map(Some)
}
