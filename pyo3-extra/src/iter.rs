//! Optional Python iterator and length admission for capacity planning.

#[cfg(any(Py_LIMITED_API, Py_GIL_DISABLED, PyPy, GraalPy, RustPython))]
use pyo3::ffi;
use pyo3::prelude::*;
use pyo3::types::PyIterator;

/// Whether the type supplies Python's iterator or legacy sequence protocol.
///
/// Instance attributes named `__iter__` and `__getitem__` do not
/// participate in implicit special-method lookup.
pub fn has_iter_protocol(value: &Bound<'_, PyAny>) -> bool {
    let ty = value.get_type_ptr();
    std::cfg_select! {
        not(any(Py_LIMITED_API, Py_GIL_DISABLED, PyPy, GraalPy, RustPython)) => {
            // SAFETY: `value` keeps its type alive, and the GIL protects the
            // type's fields and its non-null sequence table during these reads.
            unsafe {
                (*ty).tp_iter.is_some() || {
                    let seq = (*ty).tp_as_sequence;
                    !seq.is_null() && (*seq).sq_item.is_some()
                }
            }
        },
        _ => {
            // SAFETY: `ty` is the live borrowed type of `value`, and both
            // queried slots have public identifiers.
            unsafe {
                !ffi::PyType_GetSlot(ty, ffi::Py_tp_iter).is_null()
                    || !ffi::PyType_GetSlot(ty, ffi::Py_sq_item).is_null()
            }
        },
    }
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

/// Acquire a Python iterator, then read the source's optional length.
///
/// Iterator acquisition errors take precedence over length errors. The
/// helper does not advance the iterator. The reported length is for capacity
/// planning only; it is not a bound on how many items the iterator will yield,
/// and `__length_hint__` is never queried.
pub fn iter_with_len<'py>(
    value: &Bound<'py, PyAny>,
) -> PyResult<(Bound<'py, PyIterator>, Option<usize>)> {
    let iter = value.try_iter()?;
    let len = optional_len(value)?;
    Ok((iter, len))
}

/// Read Python's size only when the type supplies a length slot.
///
/// Missing length is normal for a one-shot iterator. Calling `len()` after
/// classification preserves the provider's descriptor behavior and exception.
/// Acquire the iterator first so its provider's exception keeps precedence.
pub fn optional_len(value: &Bound<'_, PyAny>) -> PyResult<Option<usize>> {
    let ty = value.get_type_ptr();
    let has_len = std::cfg_select! {
        not(any(Py_LIMITED_API, Py_GIL_DISABLED, PyPy, GraalPy, RustPython)) => {
            // SAFETY: `value` keeps its type alive, and the GIL protects the
            // type's fields and its non-null slot tables during these reads.
            unsafe {
                let map = (*ty).tp_as_mapping;
                (!map.is_null() && (*map).mp_length.is_some()) || {
                    let seq = (*ty).tp_as_sequence;
                    !seq.is_null() && (*seq).sq_length.is_some()
                }
            }
        },
        _ => {
            // SAFETY: `ty` is the live borrowed type of `value`, and both
            // queried slots have public identifiers.
            unsafe {
                !ffi::PyType_GetSlot(ty, ffi::Py_mp_length).is_null()
                    || !ffi::PyType_GetSlot(ty, ffi::Py_sq_length).is_null()
            }
        },
    };
    if has_len {
        value.len().map(Some)
    } else {
        Ok(None)
    }
}

#[cfg(test)]
mod tests {
    use pyo3::exceptions::PyTypeError;
    use pyo3::prelude::*;
    use pyo3::types::{PyDict, PySet};

    use super::{has_iter_protocol, iter_or_none, iter_with_len, optional_len};

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute CPython FFI")]
    fn iterator_with_len_queries_only_the_source_after_admission() {
        Python::initialize();
        Python::attach(|py| {
            let globals = PyDict::new(py);
            py.run(
                c"
class Items:
    def __iter__(self):
        events.append('iter')
        return (item for item in (1, 2))

class SizedItems(Items):
    def __len__(self):
        events.append('len')
        return 1

class HintOnly(Items):
    def __length_hint__(self):
        raise AssertionError('not an exact length')

events = []
sized = SizedItems()
hint_only = HintOnly()
",
                Some(&globals),
                None,
            )
            .unwrap();
            let sized = globals.get_item("sized").unwrap().unwrap();
            let (mut iter, len) = iter_with_len(&sized).unwrap();
            assert_eq!(len, Some(1));
            assert_eq!(iter.next().unwrap().unwrap().extract::<i32>().unwrap(), 1);
            assert_eq!(iter.next().unwrap().unwrap().extract::<i32>().unwrap(), 2);
            assert!(iter.next().is_none());

            let hint_only = globals.get_item("hint_only").unwrap().unwrap();
            assert_eq!(iter_with_len(&hint_only).unwrap().1, None);
            let events = globals.get_item("events").unwrap().unwrap();
            assert_eq!(events.extract::<Vec<String>>().unwrap(), [
                "iter", "len", "iter"
            ]);
        });
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute CPython FFI")]
    fn disabled_iterator_does_not_fall_back_to_legacy_sequence() {
        Python::initialize();
        Python::attach(|py| {
            let globals = PyDict::new(py);
            py.run(
                c"
class DisabledIter:
    __iter__ = None
class DisabledLegacyIter(DisabledIter):
    def __getitem__(self, index):
        raise AssertionError('the legacy sequence must not be used')
values = (DisabledIter(), DisabledLegacyIter())
",
                Some(&globals),
                None,
            )
            .unwrap();
            let values = globals.get_item("values").unwrap().unwrap();
            for value in values.try_iter().unwrap() {
                let value = value.unwrap();
                assert!(has_iter_protocol(&value));
                let Err(error) = iter_or_none(&value) else {
                    panic!("a disabled iterator must raise TypeError");
                };
                assert!(error.is_instance_of::<PyTypeError>(py));
            }
        });
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute CPython FFI")]
    fn absence_and_independent_length_slots_are_distinguished() {
        Python::initialize();
        Python::attach(|py| {
            let none = py.None().into_bound(py);
            assert!(!has_iter_protocol(&none));
            assert!(iter_or_none(&none).unwrap().is_none());
            assert_eq!(optional_len(&none).unwrap(), None);

            let dict = PyDict::new(py);
            dict.set_item("a", 1).unwrap();
            assert_eq!(optional_len(dict.as_any()).unwrap(), Some(1));

            let set = PySet::new(py, [1, 2]).unwrap();
            assert_eq!(optional_len(set.as_any()).unwrap(), Some(2));
        });
    }
}
