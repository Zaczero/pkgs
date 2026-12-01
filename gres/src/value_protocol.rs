//! Size accounting for frozen extension values: Python object layout plus retained native storage.
use pyo3::prelude::*;

pub(crate) fn sizeof(instance: &Bound<'_, PyAny>, heap: usize) -> PyResult<usize> {
    let py = instance.py();
    let base = py
        .get_type::<PyAny>()
        .call_method1(pyo3::intern!(py, "__sizeof__"), (instance,))?
        .extract::<usize>()?;
    Ok(base.wrapping_add(heap))
}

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
