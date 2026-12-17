//! Python collection protocols for input rows and Gres's frozen value types.
use std::alloc::Layout;
use std::sync::Arc;

use pyo3::prelude::*;
use pyo3::types::slice::PySliceIndices;
use pyo3::types::{PyDict, PyIterator, PyList, PyMapping, PySequence, PyTuple};

/// A row of inputs has a collection protocol independent of its element codecs.
/// Like Query and values(), prefer keys when both protocols are implemented.
pub(crate) enum Collection {
    Mapping,
    Sequence,
}
impl Collection {
    pub(crate) fn of(value: &Bound<'_, PyAny>) -> PyResult<Option<Self>> {
        if value.is_exact_instance_of::<PyTuple>() || value.is_exact_instance_of::<PyList>() {
            return Ok(Some(Self::Sequence));
        }
        let py = value.py();
        if value.is_instance_of::<PyDict>() || value.is_instance(&py.get_type::<PyMapping>())? {
            Ok(Some(Self::Mapping))
        } else if value.is_instance(&py.get_type::<PySequence>())? {
            Ok(Some(Self::Sequence))
        } else {
            Ok(None)
        }
    }
}

pub(crate) fn sizeof(instance: &Bound<'_, PyAny>, heap: usize) -> PyResult<usize> {
    let py = instance.py();
    let base = py
        .get_type::<PyAny>()
        .call_method1(pyo3::intern!(py, "__sizeof__"), (instance,))?
        .extract::<usize>()?;
    Ok(base.wrapping_add(heap))
}

/// Hash key for a float compared with `==`. `0.0 == -0.0`, so both share a key; a NaN never
/// equals anything, so its key is unconstrained.
pub(crate) const fn float_key(value: f64) -> u64 {
    if value == 0. { 0 } else { value.to_bits() }
}

/// Iterate a value's fields in `__match_args__` order, so `a, b = value` unpacks it.
pub(crate) fn unpack<'py, T, const N: usize>(
    py: Python<'py>,
    fields: [T; N],
) -> PyResult<Bound<'py, PyIterator>>
where
    T: IntoPyObject<'py>,
{
    PyTuple::new(py, fields)?.try_iter()
}

/// Apply `copy.replace()` keyword changes to the caller's local field bindings; the caller then
/// rebuilds through its validating constructor. Each entry names a field, the local it assigns and
/// optionally a converter `fn(&Bound<PyAny>) -> PyResult<T>` (default: `extract`). A macro because
/// the locals have different types and an unknown keyword or failed conversion returns from the
/// calling method with the same `TypeError` wording as Python's own `replace`.
macro_rules! replace_fields {
    ($ty:literal, $changes:expr, { $($name:literal => $var:ident $(via $convert:expr)?),+ $(,)? }) => {
        if let Some(changes) = $changes {
            for (key, value) in changes.iter() {
                match key.extract::<&str>()? {
                    $($name => $var = $crate::value_protocol::replace_fields!(@convert value $(, $convert)?),)+
                    other => {
                        return Err(pyo3::exceptions::PyTypeError::new_err(format!(
                            concat!($ty, ".__replace__() got an unexpected keyword argument '{}'"),
                            other
                        )));
                    },
                }
            }
        }
    };
    (@convert $value:ident) => {
        $value.extract()?
    };
    (@convert $value:ident, $convert:expr) => {
        ($convert)(&$value)?
    };
}
pub(crate) use replace_fields;

/// Spell a float as Python's `repr` does for the values these types admit.
pub(crate) fn float(value: f64) -> String {
    if value.is_nan() {
        "nan".to_owned()
    } else if value.is_infinite() {
        if value < 0. { "-inf" } else { "inf" }.to_owned()
    } else {
        format!("{value:?}")
    }
}

/// Render only the displayed items, taking the tail directly from the back.
pub(crate) fn items<I>(mut values: I, mut render: impl FnMut(I::Item) -> String) -> String
where
    I: DoubleEndedIterator + ExactSizeIterator,
{
    const EDGE: usize = 3;
    let elide = values.len() > 2 * EDGE;
    let head = if elide { EDGE } else { values.len() };
    let mut out = String::new();
    for (index, value) in values.by_ref().take(head).enumerate() {
        if index != 0 {
            out.push_str(", ");
        }
        out.push_str(&render(value));
    }
    if elide {
        out.push_str(", ...");
        let tail: [_; EDGE] = std::array::from_fn(|_| values.next_back().expect("elided tail"));
        for value in tail.into_iter().rev() {
            out.push_str(", ");
            out.push_str(&render(value));
        }
    }
    out
}

/// Copy the elements selected by a Python slice normalized against this same `data`.
pub(crate) fn slice_items<T: Copy>(
    data: &[T],
    s: &PySliceIndices,
) -> impl ExactSizeIterator<Item = T> {
    let start = s.start;
    let step = s.step;
    (0..s.slicelength).map(move |offset| {
        let index = start.wrapping_add(offset.cast_signed().wrapping_mul(step));
        *data
            .get(index.cast_unsigned())
            .expect("normalized slice index")
    })
}

/// Collect immutable sequence storage, borrowing exact tuple items and using a generic
/// iterable's reported length only for capacity, never to limit or validate its contents.
pub(crate) fn collect_items<'py, T>(
    source: &Bound<'py, PyAny>,
    convert: impl Fn(&Bound<'py, PyAny>) -> PyResult<T>,
) -> PyResult<Arc<[T]>> {
    let mut items;
    if let Ok(tuple) = source.cast_exact::<PyTuple>() {
        items = Vec::with_capacity(tuple.len());
        for item in tuple.iter_borrowed() {
            items.push(convert(&item)?);
        }
    } else {
        let iter = source.try_iter()?;
        // An unrepresentable layout cannot be reserved, but the iterator may yield fewer items.
        let capacity = pyo3_extra::iter::optional_len(source)?
            .filter(|&n| Layout::array::<T>(n).is_ok())
            .unwrap_or_default();
        items = Vec::with_capacity(capacity);
        for item in iter {
            items.push(convert(&item?)?);
        }
    }
    Ok(items.into())
}

#[cfg(test)]
mod tests {
    use super::items;

    #[test]
    fn preview_renders_only_displayed_items() {
        let mut calls = 0_usize;
        let rendered = items(0..10_000_usize, |i| {
            calls = calls.wrapping_add(1);
            i.to_string()
        });
        assert_eq!(calls, 6);
        assert_eq!(rendered, "0, 1, 2, ..., 9997, 9998, 9999");
    }
}
