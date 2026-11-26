//! Python collection admission and native capacity planning.
//!
//! Python `__len__` supplies an exact count for preallocation. Lengthless
//! iterables grow normally; receiver-sized inputs retain their cardinality
//! checks. Provider exceptions propagate and native allocator exhaustion aborts.

use pyo3::exceptions::{PyTypeError, PyValueError};
use pyo3::ffi;
use pyo3::prelude::*;
use pyo3::types::{PyIterator, PySequence, PyString};

use crate::boundary::buffer_endian::{buffer_item_count, get_untyped_buffer};

/// Check pending Python signals often enough that a native loop over a Python
/// iterator remains interruptible without paying for a signal check on every
/// item.
pub(crate) const PYTHON_SIGNAL_STRIDE: usize = 64;

pub(crate) fn check_python_signals(py: Python<'_>, item: usize) -> PyResult<()> {
    if item.is_multiple_of(PYTHON_SIGNAL_STRIDE) {
        py.check_signals()?;
    }
    Ok(())
}

#[expect(
    clippy::redundant_closure_for_method_calls,
    reason = "the method item is not higher-ranked over the attachment lifetime"
)]
pub(crate) fn check_detached_python_signals(item: usize) -> PyResult<()> {
    if item.is_multiple_of(PYTHON_SIGNAL_STRIDE) {
        Python::attach(|py| py.check_signals())?;
    }
    Ok(())
}

/// Acquire a Python iterator while distinguishing a plain non-iterable from
/// an iterable provider whose protocol raised. The latter exception is part
/// of the caller's input and must not be rewritten as a type classification.
pub(crate) fn py_iter_or_error<'py>(
    value: &Bound<'py, PyAny>,
    error: impl FnOnce() -> PyErr,
) -> PyResult<Bound<'py, PyIterator>> {
    py_iter_or_none(value)?.ok_or_else(error)
}

/// Whether the type supplies Python's iterator or legacy sequence protocol.
///
/// Instance attributes named ``__iter__`` and ``__getitem__`` do not
/// participate in implicit special-method lookup.
pub(crate) fn has_iter_protocol(value: &Bound<'_, PyAny>) -> bool {
    type_has_slot(value, ffi::Py_tp_iter) || type_has_slot(value, ffi::Py_sq_item)
}

/// Acquire a Python iterator, returning `None` only when the value has neither
/// the iterator nor legacy sequence protocol. Errors raised by a supplied
/// protocol are returned unchanged.
pub(crate) fn py_iter_or_none<'py>(
    value: &Bound<'py, PyAny>,
) -> PyResult<Option<Bound<'py, PyIterator>>> {
    if has_iter_protocol(value) {
        value.try_iter().map(Some)
    } else {
        Ok(None)
    }
}

fn type_has_slot(value: &Bound<'_, PyAny>, slot: std::ffi::c_int) -> bool {
    let ty = value.get_type_ptr();
    // SAFETY: `ty` is the live borrowed type pointer of `value`, and `slot`
    // is one of the public, supported slot identifiers used by the callers below.
    unsafe { !ffi::PyType_GetSlot(ty, slot).is_null() }
}

/// Read Python's size only when the type supplies a length slot.
///
/// Missing length is normal for a one-shot iterator. Calling `len()` after
/// classification preserves the provider's descriptor behavior and exception.
pub(crate) fn optional_len(value: &Bound<'_, PyAny>) -> PyResult<Option<usize>> {
    if !type_has_slot(value, ffi::Py_mp_length) && !type_has_slot(value, ffi::Py_sq_length) {
        return Ok(None);
    }
    value.len().map(Some)
}

/// Reserve from Python's exact length contract without limiting iteration.
///
/// Call after acquiring the iterator so an iterator-provider exception keeps
/// precedence over a `__len__` exception.
pub(crate) fn reserve_from_py_len<T>(
    values: &Bound<'_, PyAny>,
    output: &mut Vec<T>,
) -> PyResult<()> {
    if let Some(len) = optional_len(values)? {
        output.reserve(len);
    }
    Ok(())
}

/// Collect a bool mask aligned to the receiver's row count.
pub(crate) fn collect_bool_mask(
    mask: &Bound<'_, PyAny>,
    expected_len: usize,
) -> PyResult<Vec<bool>> {
    let iter = py_iter_or_error(mask, || {
        PyTypeError::new_err("mask must be a sequence or iterable of bool")
    })?;
    collect_py_iter_exact_from_iter(
        mask,
        iter,
        expected_len,
        |item| {
            item.extract::<bool>()
                .map_err(|_| PyTypeError::new_err("mask elements must be bool"))
        },
        |got| {
            PyValueError::new_err(format!(
                "mask length {got} does not match array length {expected_len}"
            ))
        },
    )
}

/// Collect sequence elements once for classification and materialization.
pub(crate) fn collect_sequence_items(sequence: &Bound<'_, PySequence>) -> PyResult<Vec<Py<PyAny>>> {
    collect_py_iter(sequence.as_any(), |item| Ok(item.unbind()))
}

/// Collect a sequence of concrete byte payloads (pickle mixed rows). Each
/// element must be `bytes` / a buffer; never `Vec<u8>` from a generic sequence.
pub(crate) fn collect_bytes_rows(rows: &Bound<'_, PyAny>) -> PyResult<Vec<crate::OwnedBytes>> {
    let sequence = rows.cast::<PySequence>().map_err(|_| {
        PyTypeError::new_err("mixed geometry array pickle rows must be a sequence of bytes")
    })?;
    collect_py_iter(sequence.as_any(), |item| extract_bytes_payload(&item))
}

fn extract_bytes_payload(item: &Bound<'_, PyAny>) -> PyResult<crate::OwnedBytes> {
    if let Some(bytes) = crate::exact_backed_bytes(item) {
        return Ok(crate::OwnedBytes::Backed(bytes));
    }
    match copy_exported_byte_buffer(item) {
        Ok(bytes) => Ok(crate::OwnedBytes::Copied(bytes)),
        Err(ByteBufferCopyError::NotOneByte) => Err(PyTypeError::new_err(
            "mixed geometry array pickle rows must be bytes-like",
        )),
        Err(ByteBufferCopyError::PythonError(error)) => Err(error),
    }
}

/// Copy a one-byte Python buffer into exclusive Rust storage. This is the
/// owning counterpart to [`with_one_byte_buffer`].
/// The source producer must remain quiescent until the copy returns; owning
/// the result does not synchronize the source read.
pub(crate) fn copy_one_byte_buffer(value: &Bound<'_, PyAny>) -> PyResult<Vec<u8>> {
    if let Ok(bytes) = value.extract::<&[u8]>() {
        return Ok(bytes.to_vec());
    }
    match copy_exported_byte_buffer(value) {
        Ok(bytes) => Ok(bytes),
        Err(ByteBufferCopyError::NotOneByte) => Err(PyTypeError::new_err(
            "expected a one-byte buffer (bytes, bytearray, memoryview, or array.array)",
        )),
        Err(ByteBufferCopyError::PythonError(error)) => Err(error),
    }
}

enum ByteBufferCopyError {
    NotOneByte,
    PythonError(PyErr),
}

fn copy_exported_byte_buffer(
    value: &Bound<'_, PyAny>,
) -> std::result::Result<Vec<u8>, ByteBufferCopyError> {
    let buffer = get_untyped_buffer(value)
        .map_err(ByteBufferCopyError::PythonError)?
        .ok_or(ByteBufferCopyError::NotOneByte)?;
    if let Ok(buffer) = buffer.as_typed::<u8>() {
        let item_count = buffer_item_count(buffer).map_err(ByteBufferCopyError::PythonError)?;
        if item_count == 0 {
            return Ok(Vec::new());
        }
        return buffer
            .to_vec(value.py())
            .map_err(ByteBufferCopyError::PythonError);
    }
    if let Ok(buffer) = buffer.as_typed::<i8>() {
        let item_count = buffer_item_count(buffer).map_err(ByteBufferCopyError::PythonError)?;
        if item_count == 0 {
            return Ok(Vec::new());
        }
        let signed = buffer
            .to_vec(value.py())
            .map_err(ByteBufferCopyError::PythonError)?;
        let (ptr, len, capacity) = signed.into_raw_parts();
        // SAFETY: i8 and u8 have the same layout and every byte is initialized.
        return Ok(unsafe { Vec::from_raw_parts(ptr.cast(), len, capacity) });
    }
    Err(ByteBufferCopyError::NotOneByte)
}

/// Collect Python strings while preserving provider and type errors.
pub(crate) fn collect_py_strings(values: &Bound<'_, PyAny>, what: &str) -> PyResult<Vec<String>> {
    let iter = py_iter_or_error(values, || {
        PyTypeError::new_err(format!("{what} must be an iterable of strings"))
    })?;
    let mut out = Vec::new();
    reserve_from_py_len(values, &mut out)?;
    for (index, item) in iter.enumerate() {
        let item = item?;
        check_python_signals(values.py(), index)?;
        let text = item
            .cast::<PyString>()
            .map_err(|_| PyTypeError::new_err(format!("{what} elements have the wrong type")))?;
        out.push(text.to_str()?.to_owned());
    }
    Ok(out)
}

/// True when ``value`` exports a one-byte buffer (signed or unsigned item
/// format): ``bytes``/``bytearray``/``memoryview``/``array.array('B'|'b')``.
pub(crate) fn is_one_byte_buffer(value: &Bound<'_, PyAny>) -> PyResult<bool> {
    if value.extract::<&[u8]>().is_ok() {
        return Ok(true);
    }
    let Some(buffer) = get_untyped_buffer(value)? else {
        return Ok(false);
    };
    Ok(buffer.as_typed::<u8>().is_ok() || buffer.as_typed::<i8>().is_ok())
}

/// Hand the bytes of any one-byte buffer to ``f``.
///
/// Accepts ``bytes``/``bytearray``/``memoryview`` and other buffer-protocol
/// exporters with itemsize 1 — both unsigned (``'B'``) and signed (``'b'``).
///
/// Free-threading soundness: zero-copy `&[u8]` is allowed **only** for
/// known-immutable ``bytes`` (`extract::<&[u8]>` is PyBytes-only). Mutable
/// carriers (`bytearray`, writable `memoryview`, NumPy, …) are **copied**
/// before parse. A `PyBuffer` pins the allocation but does not stop another
/// thread mutating contents, so the producer must remain quiescent until the
/// copy returns; the resulting parse borrows only the owned copy.
pub(crate) fn with_one_byte_buffer<R>(
    value: &Bound<'_, PyAny>,
    f: impl FnOnce(&[u8]) -> PyResult<R>,
) -> PyResult<R> {
    // Immutable bytes only — PyO3's `&[u8]` extract is PyBytes-gated.
    if let Ok(bytes) = value.extract::<&[u8]>() {
        return f(bytes);
    }
    let owned = copy_one_byte_buffer(value)?;
    f(&owned)
}

/// Collect `u64` ids for pickle reconstructors (cells, coverages, …).
pub(crate) fn collect_u64_sequence(value: &Bound<'_, PyAny>, what: &str) -> PyResult<Vec<u64>> {
    collect_py_iter(value, |item| try_u64_item(&item, what))
}

/// Collect `i64` CSR offsets / int groups for pickle reconstructors.
pub(crate) fn collect_i64_sequence(value: &Bound<'_, PyAny>, what: &str) -> PyResult<Vec<i64>> {
    collect_py_iter(value, |item| try_i64_item(&item, what))
}

fn try_u64_item(value: &Bound<'_, PyAny>, what: &str) -> PyResult<u64> {
    match crate::py_u64_required(what, value) {
        Ok(value) => Ok(value),
        Err(error)
            if error.is_instance_of::<PyTypeError>(value.py()) && !crate::py_index_check(value) =>
        {
            Err(PyTypeError::new_err(format!(
                "{what} elements have the wrong type"
            )))
        },
        Err(error) => Err(error),
    }
}

fn try_i64_item(value: &Bound<'_, PyAny>, what: &str) -> PyResult<i64> {
    match crate::py_i64_required(what, value) {
        Ok(value) => Ok(value),
        Err(error)
            if error.is_instance_of::<PyTypeError>(value.py()) && !crate::py_index_check(value) =>
        {
            Err(PyTypeError::new_err(format!(
                "{what} elements have the wrong type"
            )))
        },
        Err(error) => Err(error),
    }
}

/// Collect Python items with optional mapping and exact-length preallocation.
///
/// There is no bare-stream element ceiling: a finite generator of N elements
/// has the same validity as a list of N. Provider and mapping errors stop the
/// iteration and release retained output; native allocator exhaustion aborts.
pub(crate) fn collect_py_iter<'py, T>(
    values: &Bound<'py, PyAny>,
    map: impl FnMut(Bound<'py, PyAny>) -> PyResult<T>,
) -> PyResult<Vec<T>> {
    let iter = values.try_iter()?;
    collect_py_iter_from_iter(values, iter, map)
}

/// Collect from an iterator that the caller already acquired. Keeping the
/// acquisition outside the collector lets callers distinguish a non-iterable
/// scalar from an iterator provider that failed during acquisition, without a
/// destructive second probe.
pub(crate) fn collect_py_iter_from_iter<'py, T>(
    values: &Bound<'py, PyAny>,
    iter: Bound<'py, PyIterator>,
    mut map: impl FnMut(Bound<'py, PyAny>) -> PyResult<T>,
) -> PyResult<Vec<T>> {
    let mut out = Vec::new();
    reserve_from_py_len(values, &mut out)?;
    for (index, item) in iter.enumerate() {
        let item = item?;
        check_python_signals(values.py(), index)?;
        out.push(map(item)?);
    }
    Ok(out)
}

/// Visit an already-acquired Python iterator with the shared signal cadence.
pub(crate) fn visit_py_iter_from_iter<'py>(
    values: &Bound<'py, PyAny>,
    iter: Bound<'py, PyIterator>,
    mut visit: impl FnMut(Bound<'py, PyAny>) -> PyResult<()>,
) -> PyResult<()> {
    for (index, item) in iter.enumerate() {
        let item = item?;
        check_python_signals(values.py(), index)?;
        visit(item)?;
    }
    Ok(())
}

/// Collect **exactly** `expected` items from a Python iterable.
///
/// Stops after `expected + 1` elements so an unbounded iterator (e.g.
/// `itertools.repeat`) cannot grow forever when the length is known from the
/// receiver. The receiver's count sizes the output reservation.
///
/// On length mismatch, `on_len` receives the observed count (or `expected + 1`
/// when the iterator still has more). Domain callers use this for stable
/// messages (`dissolve`, feature alignment).
pub(crate) fn collect_py_iter_exact<'py, T>(
    values: &Bound<'py, PyAny>,
    expected: usize,
    map: impl FnMut(Bound<'py, PyAny>) -> PyResult<T>,
    on_len: impl FnOnce(usize) -> PyErr,
) -> PyResult<Vec<T>> {
    let iter = values.try_iter()?;
    collect_py_iter_exact_from_iter(values, iter, expected, map, on_len)
}

/// Exact collector sibling for callers that already acquired the iterator.
pub(crate) fn collect_py_iter_exact_from_iter<'py, T>(
    values: &Bound<'py, PyAny>,
    mut iter: Bound<'py, PyIterator>,
    expected: usize,
    mut map: impl FnMut(Bound<'py, PyAny>) -> PyResult<T>,
    on_len: impl FnOnce(usize) -> PyErr,
) -> PyResult<Vec<T>> {
    let mut out = Vec::with_capacity(expected);
    for index in 0..expected {
        check_python_signals(values.py(), index)?;
        let Some(item) = iter.next() else {
            break;
        };
        out.push(map(item?)?);
    }
    if out.len() != expected {
        let got = out.len();
        drop(out);
        return Err(on_len(got));
    }
    // Surplus detection BEFORE mapping: do not run caller code whose result
    // would be discarded (side-effecting maps, expensive decode, etc.).
    match iter.next() {
        None => Ok(out),
        Some(Err(err)) => {
            drop(out);
            Err(err)
        },
        Some(Ok(_extra)) => {
            drop(out);
            Err(on_len(expected.saturating_add(1)))
        },
    }
}

/// Bounded collector sibling for callers that already acquired the iterator.
pub(crate) fn collect_py_iter_at_most_from_iter<'py, T>(
    values: &Bound<'py, PyAny>,
    mut iter: Bound<'py, PyIterator>,
    maximum: usize,
    mut map: impl FnMut(Bound<'py, PyAny>) -> PyResult<T>,
    on_excess: impl FnOnce(usize) -> PyErr,
) -> PyResult<Vec<T>> {
    let mut out = Vec::new();
    for index in 0..maximum {
        check_python_signals(values.py(), index)?;
        let Some(item) = iter.next() else {
            return Ok(out);
        };
        out.push(map(item?)?);
    }
    check_python_signals(values.py(), maximum)?;
    match iter.next() {
        None => Ok(out),
        Some(Err(err)) => {
            drop(out);
            Err(err)
        },
        Some(Ok(_)) => {
            drop(out);
            Err(on_excess(maximum.saturating_add(1)))
        },
    }
}

#[cfg(test)]
mod tests {
    use std::cell::RefCell;
    use std::rc::Rc;

    use super::*;

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute CPython FFI")]
    fn protocol_classification_uses_type_slots_and_calls_descriptors_once() {
        crate::test_support::initialize_python();
        Python::attach(|py| -> PyResult<()> {
            let locals = pyo3::types::PyDict::new(py);
            py.run(
                c"
instance_lookups = []
class InstanceOnly:
    def __init__(self):
        object.__setattr__(self, '__iter__', lambda: iter((1,)))
        object.__setattr__(self, '__getitem__', lambda index: 1)
        object.__setattr__(self, '__len__', lambda: 1)
    def __len__(self):
        return 7
    def __getattribute__(self, name):
        if name in ('__iter__', '__getitem__', '__len__'):
            instance_lookups.append(name)
            raise RuntimeError('instance magic attribute was inspected')
        return object.__getattribute__(self, name)
instance_only = InstanceOnly()

descriptor_calls = []
class IterDescriptor:
    def __get__(self, instance, owner):
        if instance is None:
            return self
        descriptor_calls.append('iter')
        return lambda: iter(range(7))
class LenDescriptor:
    def __get__(self, instance, owner):
        if instance is None:
            return self
        descriptor_calls.append('len')
        return lambda: 7
class DescribedProtocols:
    __iter__ = IterDescriptor()
    __len__ = LenDescriptor()
described = DescribedProtocols()
",
                Some(&locals),
                Some(&locals),
            )?;

            let instance_only = locals
                .get_item("instance_only")?
                .expect("instance-only fixture");
            assert!(!has_iter_protocol(&instance_only));
            assert!(py_iter_or_none(&instance_only)?.is_none());
            assert_eq!(optional_len(&instance_only)?, Some(7));
            let lookups: Vec<String> = locals
                .get_item("instance_lookups")?
                .expect("lookup log")
                .extract()?;
            assert!(lookups.is_empty());

            let described = locals.get_item("described")?.expect("descriptor fixture");
            let iter = py_iter_or_none(&described)?.expect("type supplies __iter__");
            let items = collect_py_iter_from_iter(&described, iter, |item| item.extract::<i64>())?;
            assert_eq!(items, [0, 1, 2, 3, 4, 5, 6]);
            let calls: Vec<String> = locals
                .get_item("descriptor_calls")?
                .expect("descriptor call log")
                .extract()?;
            assert_eq!(calls, ["iter", "len"]);
            Ok(())
        })
        .expect("type-slot protocol classification");
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute CPython FFI")]
    fn protocol_admission_preserves_legacy_sequences_and_provider_errors() {
        crate::test_support::initialize_python();
        Python::attach(|py| -> PyResult<()> {
            let locals = pyo3::types::PyDict::new(py);
            py.run(
                c"
class DisabledIterator:
    __iter__ = None
    def __getitem__(self, index):
        return index
disabled = DisabledIterator()

class LegacySequence:
    def __getitem__(self, index):
        if index == 3:
            raise IndexError
        return index + 10
legacy = LegacySequence()

iter_error = TypeError('iterator provider sentinel')
class BrokenIterator:
    def __iter__(self):
        raise iter_error
broken_iter = BrokenIterator()

len_error = RuntimeError('length provider sentinel')
class BrokenLength:
    def __len__(self):
        raise len_error
broken_len = BrokenLength()
",
                Some(&locals),
                Some(&locals),
            )?;

            let disabled = locals
                .get_item("disabled")?
                .expect("disabled iterator fixture");
            let Err(error) = py_iter_or_none(&disabled) else {
                panic!("__iter__ = None must keep Python's TypeError");
            };
            assert!(error.is_instance_of::<PyTypeError>(py));

            let legacy = locals.get_item("legacy")?.expect("legacy sequence fixture");
            let iter = py_iter_or_none(&legacy)?.expect("legacy sequence protocol");
            let items = collect_py_iter_from_iter(&legacy, iter, |item| item.extract::<i64>())?;
            assert_eq!(items, [10, 11, 12]);

            let broken_iter = locals
                .get_item("broken_iter")?
                .expect("broken iterator fixture");
            let Err(error) = py_iter_or_none(&broken_iter) else {
                panic!("iterator provider error must propagate");
            };
            let sentinel = locals.get_item("iter_error")?.expect("iterator exception");
            assert_eq!(error.value(py).as_ptr(), sentinel.as_ptr());

            let broken_len = locals
                .get_item("broken_len")?
                .expect("broken length fixture");
            let error =
                optional_len(&broken_len).expect_err("length provider error must propagate");
            let sentinel = locals.get_item("len_error")?.expect("length exception");
            assert_eq!(error.value(py).as_ptr(), sentinel.as_ptr());
            Ok(())
        })
        .expect("protocol admission preserves providers");
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute CPython FFI")]
    fn at_most_collector_drops_retained_values_before_excess_error() {
        crate::test_support::initialize_python();
        Python::attach(|py| {
            struct DropProbe {
                id: u8,
                dropped: Rc<RefCell<Vec<u8>>>,
            }

            impl Drop for DropProbe {
                fn drop(&mut self) {
                    self.dropped.borrow_mut().push(self.id);
                }
            }

            let dropped = Rc::new(RefCell::new(Vec::new()));
            let values = pyo3::types::PyList::new(py, [0_u8, 1, 2, 3]).expect("fixture list");
            let iter = values.try_iter().expect("list iterates");
            let result = collect_py_iter_at_most_from_iter(
                values.as_any(),
                iter,
                2,
                |item| {
                    Ok(DropProbe {
                        id: item.extract()?,
                        dropped: Rc::clone(&dropped),
                    })
                },
                |observed| {
                    assert_eq!(observed, 3);
                    let mut ids = dropped.borrow().clone();
                    ids.sort_unstable();
                    assert_eq!(
                        ids,
                        [0, 1],
                        "retained values must already be dropped when on_excess runs"
                    );
                    pyo3::exceptions::PyValueError::new_err("excess")
                },
            );
            assert!(result.is_err(), "one extra item must raise");
        });
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute CPython FFI")]
    fn at_most_collector_preserves_provider_error_identity_after_cleanup() {
        crate::test_support::initialize_python();
        Python::attach(|py| -> PyResult<()> {
            let _signal_guard = crate::test_support::PythonSignalTestGuard::new(py);
            let sentinel = pyo3::exceptions::PyRuntimeError::new_err("iterator sentinel")
                .value(py)
                .clone()
                .into_any()
                .unbind();
            let item = pyo3::types::PyInt::new(py, 1);
            let iterator = crate::test_support::native_boundary_iterator(
                py,
                item.as_any(),
                4,
                None,
                Some((2, sentinel.clone_ref(py))),
            )?;
            let bound = iterator.bind(py);
            let values = bound.as_any();
            let result = collect_py_iter_at_most_from_iter(
                values,
                values.try_iter()?,
                2,
                |item| item.extract::<i64>(),
                |_| pyo3::exceptions::PyValueError::new_err("excess"),
            );
            let error = result.expect_err("provider sentinel must be returned");
            assert_eq!(error.value(py).as_ptr(), sentinel.as_ptr());
            let state = iterator.bind(py).borrow();
            assert_eq!(state.calls(), 3);
            assert_eq!(state.remaining(), 2);
            Ok(())
        })
        .expect("provider identity after cleanup");
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute CPython FFI")]
    fn string_collection_checks_native_pending_interrupt_before_exhaustion() {
        crate::test_support::initialize_python();
        Python::attach(|py| -> PyResult<()> {
            let _signal_guard = crate::test_support::PythonSignalTestGuard::new(py);
            let item = pyo3::types::PyString::new(py, "native-code");
            let total = 65;
            let iterator = crate::test_support::native_boundary_iterator(
                py,
                item.as_any(),
                total,
                Some(0),
                None,
            )?;
            let result = collect_py_strings(iterator.bind(py).as_any(), "code");
            let late_signal = py.check_signals().err();
            let error = match result {
                Err(error) => error,
                Ok(values) => panic!(
                    "native string collection completed after consuming {}; late signal={}",
                    values.len(),
                    late_signal.is_some()
                ),
            };

            assert!(error.is_instance_of::<pyo3::exceptions::PyKeyboardInterrupt>(py));
            assert!(
                late_signal.is_none(),
                "signal was observed after the target returned"
            );
            let state = iterator.bind(py).borrow();
            assert!(state.calls() < total, "finite provider was exhausted");
            assert!(
                state.remaining() > 0,
                "finite provider has no remaining item"
            );
            Ok(())
        })
        .expect("native string collection signal test");
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute CPython FFI")]
    fn string_collection_preserves_provider_exception_identity() {
        crate::test_support::initialize_python();
        Python::attach(|py| -> PyResult<()> {
            let _signal_guard = crate::test_support::PythonSignalTestGuard::new(py);
            let sentinel = pyo3::exceptions::PyRuntimeError::new_err("iterator sentinel")
                .value(py)
                .clone()
                .into_any()
                .unbind();
            let item = pyo3::types::PyString::new(py, "native-code");
            let iterator = crate::test_support::native_boundary_iterator(
                py,
                item.as_any(),
                3,
                None,
                Some((1, sentinel.clone_ref(py))),
            )?;
            let result = collect_py_strings(iterator.bind(py).as_any(), "code");
            let late_signal = py.check_signals().err();
            let error = result.expect_err("provider sentinel must be returned");

            assert!(late_signal.is_none());
            assert_eq!(error.value(py).as_ptr(), sentinel.as_ptr());
            let state = iterator.bind(py).borrow();
            assert_eq!(state.calls(), 2);
            assert_eq!(state.remaining(), 2);
            Ok(())
        })
        .expect("provider exception identity test");
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute CPython FFI")]
    fn string_collection_keeps_returned_wrong_type_as_type_error() {
        crate::test_support::initialize_python();
        Python::attach(|py| -> PyResult<()> {
            let _signal_guard = crate::test_support::PythonSignalTestGuard::new(py);
            let item = pyo3::types::PyInt::new(py, 7);
            let iterator =
                crate::test_support::native_boundary_iterator(py, item.as_any(), 1, None, None)?;
            let error = collect_py_strings(iterator.bind(py).as_any(), "code")
                .expect_err("integer item must be rejected");

            assert!(error.is_instance_of::<PyTypeError>(py));
            py.check_signals().unwrap();
            Ok(())
        })
        .expect("wrong item type test");
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute CPython FFI")]
    fn string_collection_preserves_unicode_conversion_error() {
        crate::test_support::initialize_python();
        Python::attach(|py| {
            let values = py.eval(c"['valid', '\\ud800']", None, None).unwrap();
            let error = collect_py_strings(&values, "code")
                .expect_err("unpaired surrogate has no UTF-8 representation");
            assert!(error.is_instance_of::<pyo3::exceptions::PyUnicodeEncodeError>(py));
        });
    }
}
