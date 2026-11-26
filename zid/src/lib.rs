#![deny(unsafe_code)]
#![feature(likely_unlikely)]
#![feature(random)]

mod constants;
mod core;
mod errors;

use std::hint::unlikely;

use pyo3::exceptions::{PyOverflowError, PyValueError};
use pyo3::prelude::*;
use pyo3::types::PyList;

use crate::constants::MAX_ZIDS_AT_ONCE;
use crate::core::{reserve_sequences, zid_from_time_and_sequence};
use crate::errors::ZidError;

impl From<ZidError> for PyErr {
    fn from(error: ZidError) -> Self {
        match error {
            ZidError::TooManyZIDsAtOnce { .. } => PyValueError::new_err(error.to_string()),
            ZidError::TimestampExhausted => PyOverflowError::new_err(error.to_string()),
        }
    }
}

#[pyfunction]
/// Reserve one increasing, signed-64-bit-compatible identifier in this process's shared state.
///
/// Logical milliseconds advance on sequence exhaustion and never move backward.
/// Raises OverflowError when the 47-bit timestamp horizon is exhausted.
/// Forked children must exec before generation; there is no automatic reset.
fn zid() -> PyResult<u64> {
    core::zid().map_err(PyErr::from)
}

#[pyfunction]
/// Reserve n contiguous increasing identifiers at one logical millisecond.
///
/// Accepts 0 through 65,536; zero returns an empty list without reserving.
/// Raises ValueError for larger counts, OverflowError for negative counts or
/// counts beyond the platform's usize range or an exhausted timestamp horizon.
/// Forked children must exec before generation; there is no automatic reset.
fn zids(py: Python<'_>, n: usize) -> PyResult<Bound<'_, PyList>> {
    let Some(additional) = n.checked_sub(1) else {
        return Ok(PyList::empty(py));
    };
    if unlikely(n > MAX_ZIDS_AT_ONCE) {
        return Err(ZidError::TooManyZIDsAtOnce { attempted: n }.into());
    }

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

#[pyfunction]
/// Extract the logical UNIX millisecond timestamp from an unsigned 64-bit integer.
#[expect(
    clippy::missing_const_for_fn,
    reason = "PyO3 exports this function through a runtime wrapper"
)]
fn parse_zid_timestamp(zid: u64) -> u64 {
    core::parse_zid_timestamp(zid)
}

#[pymodule]
#[pyo3(name = "_lib")]
fn lib(m: &Bound<'_, PyModule>) -> PyResult<()> {
    m.add_function(wrap_pyfunction!(zid, m)?)?;
    m.add_function(wrap_pyfunction!(zids, m)?)?;
    m.add_function(wrap_pyfunction!(parse_zid_timestamp, m)?)?;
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
            assert!(
                PyErr::from(ZidError::TooManyZIDsAtOnce {
                    attempted: 0x0001_0001,
                })
                .is_instance_of::<PyValueError>(py)
            );
        });
    }
}
