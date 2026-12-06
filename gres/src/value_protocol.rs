//! Python value protocols shared by Gres's frozen value types: size accounting, `repr`
//! spelling, hashing consistent with float equality, unpacking and `copy.replace`.
use pyo3::prelude::*;
use pyo3::types::{PyIterator, PyTuple};

use crate::geometric::{PgPath, PgPolygon};
use crate::pgvector::{HalfVector, Vector};
use crate::rows::bits::BitString;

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

/// Whether `value` is a Gres value that is also a Python sequence. It binds as one parameter and
/// fills one COPY field; reading it as a parameter set or a row would silently bind its elements.
pub(crate) fn is_sequence_value(value: &Bound<'_, PyAny>) -> bool {
    value.is_instance_of::<Vector>()
        || value.is_instance_of::<HalfVector>()
        || value.is_instance_of::<BitString>()
        || value.is_instance_of::<PgPath>()
        || value.is_instance_of::<PgPolygon>()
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

/// Join element reprs, eliding the middle of a long sequence so a repr stays readable.
pub(crate) fn items(values: impl ExactSizeIterator<Item = String>) -> String {
    const SHOWN: usize = 6;
    let len = values.len();
    let mut out = String::new();
    for (index, value) in values.enumerate() {
        if len > SHOWN && index == SHOWN / 2 {
            out.push_str("..., ");
        }
        if len > SHOWN && (SHOWN / 2..len.wrapping_sub(SHOWN / 2)).contains(&index) {
            continue;
        }
        out.push_str(&value);
        if index.wrapping_add(1) != len {
            out.push_str(", ");
        }
    }
    out
}
