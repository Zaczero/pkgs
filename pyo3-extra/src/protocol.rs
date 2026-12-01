//! Numeric conversion and buffer protocol checks preserving provider exceptions and ownership.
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

/// Whether the value's type supplies Python's `nb_float` conversion slot.
///
/// This includes `int` and `bool`, but not objects with only `__index__` or
/// an instance-only `__float__`. It neither binds a descriptor nor attempts
/// conversion; a present slot may still raise when called.
#[inline]
pub fn has_float_slot(value: &Bound<'_, PyAny>) -> bool {
    let ty = value.get_type_ptr();
    std::cfg_select! {
        not(any(Py_LIMITED_API, Py_GIL_DISABLED, PyPy, GraalPy, RustPython)) => {
            // SAFETY: `value` keeps its type alive, and the GIL protects the
            // type's fields and its non-null number table during these reads.
            unsafe {
                let nb = (*ty).tp_as_number;
                !nb.is_null() && (*nb).nb_float.is_some()
            }
        },
        _ => {
            // SAFETY: `ty` is the live borrowed type of `value`, and
            // `Py_nb_float` is a public slot identifier.
            unsafe { !ffi::PyType_GetSlot(ty, ffi::Py_nb_float).is_null() }
        },
    }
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

    use super::{has_float_slot, has_index, has_non_bool_index, supports_buffer};

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute CPython FFI")]
    fn float_admission_uses_the_type_slot_without_calling_it() {
        Python::initialize();
        Python::attach(|py| {
            let globals = PyDict::new(py);
            py.run(
                c"
class FloatSubclass(float):
    pass
class FloatMethod:
    def __float__(self):
        raise AssertionError('conversion must not run during admission')
class FloatDescriptor:
    def __get__(self, instance, owner):
        raise AssertionError('descriptor must not bind during admission')
class DescribedFloat:
    __float__ = FloatDescriptor()
class InstanceOnly:
    pass
instance_only = InstanceOnly()
instance_only.__float__ = lambda: 1.0
class IndexOnly:
    def __index__(self):
        return 1

with_slot = (1.0, FloatSubclass(), FloatMethod(), DescribedFloat(), 1, True)
without_slot = (instance_only, IndexOnly(), '1.0')
",
                Some(&globals),
                None,
            )
            .unwrap();

            for (name, expected) in [("with_slot", true), ("without_slot", false)] {
                let values = globals.get_item(name).unwrap().unwrap();
                for value in values.try_iter().unwrap() {
                    let value = value.unwrap();
                    assert_eq!(has_float_slot(&value), expected, "{}", value.get_type());
                }
            }
        });
    }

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
