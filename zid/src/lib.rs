#![feature(integer_casts)]
#![feature(likely_unlikely)]
#![feature(random)]

mod constants;
mod core;
mod errors;

use pyo3::exceptions::{PyOverflowError, PyValueError};
use pyo3::prelude::*;
use pyo3::types::PyList;

use crate::constants::MAX_ZIDS_AT_ONCE;
use crate::core::{reserve_sequences, zid_from_time_and_sequence};
use crate::errors::ZidError;

impl From<ZidError> for PyErr {
    fn from(error: ZidError) -> Self {
        match error {
            ZidError::TimestampExhausted => PyOverflowError::new_err(error.to_string()),
        }
    }
}

fn parse_count(n: &Bound<'_, PyAny>) -> PyResult<usize> {
    // Resolve `__index__` first so provider exceptions (including `OverflowError`)
    // propagate verbatim and out-of-range big ints avoid decimal `str()` formatting.
    let int_obj = n.index()?;
    match int_obj.extract::<i64>() {
        Ok(count) => usize::try_from(count)
            .ok()
            .filter(|&count| count <= MAX_ZIDS_AT_ONCE)
            .ok_or_else(|| {
                PyValueError::new_err(format!(
                    "n must be between 0 and {MAX_ZIDS_AT_ONCE}, got {count}"
                ))
            }),
        Err(err) if err.is_instance_of::<PyOverflowError>(n.py()) => Err(PyValueError::new_err(
            format!("n must be between 0 and {MAX_ZIDS_AT_ONCE}"),
        )),
        Err(err) => Err(err),
    }
}

/// Reserve one increasing, signed-64-bit-compatible identifier in this process's shared state.
///
/// Logical milliseconds advance on sequence exhaustion and never move backward.
/// Independently initialized processes can collide. Forked children must exec
/// before generation; there is no automatic reset.
///
/// Returns
/// -------
/// int
///     A nonnegative 63-bit integer identifier.
///
/// Raises
/// ------
/// OverflowError
///     If the 47-bit millisecond timestamp horizon is exhausted.
#[pyfunction]
#[pyo3(signature = ())]
fn generate() -> PyResult<u64> {
    core::zid().map_err(PyErr::from)
}

/// Reserve ``n`` contiguous increasing identifiers at one logical millisecond.
///
/// Zero returns an empty list without reserving. Concurrent calls reserve
/// disjoint intervals in reservation order. Forked children must exec before
/// generation; there is no automatic reset.
///
/// Parameters
/// ----------
/// n : int
///     Number of identifiers to reserve, from 0 through 65536 inclusive.
///
/// Returns
/// -------
/// list[int]
///     Contiguous increasing 63-bit integer identifiers.
///
/// Raises
/// ------
/// ValueError
///     If ``n`` is negative or greater than 65536.
/// TypeError
///     If ``n`` is not an integer (``__index__``).
/// OverflowError
///     If the 47-bit millisecond timestamp horizon is exhausted.
#[pyfunction]
#[pyo3(signature = (n, /))]
fn generate_many<'py>(py: Python<'py>, n: &Bound<'py, PyAny>) -> PyResult<Bound<'py, PyList>> {
    let n = parse_count(n)?;
    let Some(additional) = n.checked_sub(1) else {
        return Ok(PyList::empty(py));
    };

    let (time, start_seq) =
        reserve_sequences(u16::try_from(additional).expect("batch size is admitted"))?;
    // The reserved sequence values fit u16, but the exclusive endpoint can be
    // 65536. Widen the range so iteration needs no inclusive-end state.
    let start = u32::from(start_seq);
    let end = start
        .checked_add(u32::try_from(n).expect("batch size is admitted"))
        .expect("a u16 start and admitted batch length fit u32");

    PyList::new(
        py,
        (start..end).map(|sequence| zid_from_time_and_sequence(time, sequence as u16)),
    )
}

/// Extract the upper 48 bits of an unsigned 64-bit integer as UNIX milliseconds.
///
/// Generated ZIDs use only 47 timestamp bits and may lead physical time. This
/// function extracts bits and does not validate provenance.
///
/// Parameters
/// ----------
/// zid : int
///     Unsigned 64-bit integer identifier.
///
/// Returns
/// -------
/// int
///     Logical UNIX millisecond timestamp in the upper 48 bits.
///
/// Raises
/// ------
/// OverflowError
///     If ``zid`` is outside the unsigned 64-bit integer range.
/// TypeError
///     If ``zid`` is not an integer (``__index__``).
#[pyfunction]
#[pyo3(signature = (zid, /))]
#[expect(
    clippy::missing_const_for_fn,
    reason = "PyO3 exports this function through a runtime wrapper"
)]
fn timestamp_ms(zid: u64) -> u64 {
    core::parse_zid_timestamp(zid)
}

#[pymodule]
#[pyo3(name = "_lib")]
fn lib(m: &Bound<'_, PyModule>) -> PyResult<()> {
    m.add_function(wrap_pyfunction!(generate, m)?)?;
    m.add_function(wrap_pyfunction!(generate_many, m)?)?;
    m.add_function(wrap_pyfunction!(timestamp_ms, m)?)?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute CPython FFI")]
    fn public_exception_classes_distinguish_horizon_and_count() {
        Python::initialize();
        Python::attach(|py| {
            assert!(
                PyErr::from(ZidError::TimestampExhausted).is_instance_of::<PyOverflowError>(py)
            );
            let too_many = 0x0001_0001_i64.into_pyobject(py).unwrap().into_any();
            assert!(
                parse_count(&too_many)
                    .unwrap_err()
                    .is_instance_of::<PyValueError>(py)
            );
            let bad_provider = py
                .eval(
                    c"type('BadIdx', (), {'__index__': lambda self: (_ for _ in ()).throw(OverflowError('provider'))})()",
                    None,
                    None,
                )
                .unwrap();
            assert!(
                parse_count(&bad_provider)
                    .unwrap_err()
                    .is_instance_of::<PyOverflowError>(py)
            );
        });
    }
}
