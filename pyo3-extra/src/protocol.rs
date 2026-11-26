//! Numeric index and buffer protocol checks preserving provider exceptions and ownership.
use pyo3::ffi;
use pyo3::prelude::*;
use pyo3::types::PyBool;

/// Whether Python's numeric index slot is present on the value's type.
///
/// This is deliberately a type-slot query rather than an attribute lookup:
/// an instance-only `__index__` attribute is not part of Python's index
/// protocol and must not be invoked or used for classification.
pub fn has_index(value: &Bound<'_, PyAny>) -> bool {
    // SAFETY: `value` is a live Python object while its `Bound` is held.
    unsafe { ffi::PyIndex_Check(value.as_ptr()) != 0 }
}

/// Whether the value supports Python's numeric index protocol and is not a `bool`.
///
/// Because `bool` subclasses `int` and exposes `__index__`, callers accepting
/// integer indices or identifiers typically reject booleans while still
/// accepting `int` and `numpy.integer` scalars.
#[inline]
pub fn has_non_bool_index(value: &Bound<'_, PyAny>) -> bool {
    value.cast_exact::<PyBool>().is_err() && has_index(value)
}

/// Whether the object exports Python's buffer protocol (PEP 3118).
///
/// This inspects the type's buffer slot without acquiring a buffer view,
/// distinguishing ordinary non-buffers from exporters whose `getbuffer`
/// callback raises an exception.
#[inline]
pub fn supports_buffer(value: &Bound<'_, PyAny>) -> bool {
    // SAFETY: `value` is a live Python object while its `Bound` is held.
    unsafe { ffi::PyObject_CheckBuffer(value.as_ptr()) != 0 }
}

pub fn index<'py>(value: &Bound<'py, PyAny>) -> PyResult<Bound<'py, PyAny>> {
    // SAFETY: `PyNumber_Index` borrows `value`, returns a new reference on
    // success, and sets the active Python exception on failure.
    unsafe { Bound::from_owned_ptr_or_err(value.py(), ffi::PyNumber_Index(value.as_ptr())) }
}

#[cfg(test)]
mod tests {
    use std::ffi::CString;

    use pyo3::prelude::*;
    use pyo3::types::{PyBool, PyDict, PyFloat};

    use super::{has_index, has_non_bool_index, supports_buffer};

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute CPython FFI")]
    fn supports_buffer_distinguishes_bytes_from_non_buffers() {
        Python::initialize();
        Python::attach(|py| {
            let bytes_val = pyo3::types::PyBytes::new(py, b"abc").into_any();
            assert!(supports_buffer(&bytes_val));

            let int_val = 5_i64.into_pyobject(py).unwrap().into_any();
            assert!(!supports_buffer(&int_val));
        });
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute CPython FFI")]
    fn has_non_bool_index_accepts_int_and_custom_index_but_rejects_bool() {
        Python::initialize();
        Python::attach(|py| {
            let int_val = 5_i64.into_pyobject(py).unwrap().into_any();
            assert!(has_index(&int_val));
            assert!(has_non_bool_index(&int_val));

            let bool_val = PyBool::new(py, true).to_owned().into_any();
            assert!(has_index(&bool_val));
            assert!(!has_non_bool_index(&bool_val));

            let float_val = PyFloat::new(py, 1.5).into_any();
            assert!(!has_non_bool_index(&float_val));

            let globals = PyDict::new(py);
            let code =
                CString::new("class Idx:\n    def __index__(self): return 3\nval = Idx()").unwrap();
            py.run(&code, Some(&globals), None).unwrap();
            let custom = globals.get_item("val").unwrap().unwrap();
            assert!(has_non_bool_index(&custom));
        });
    }
}
