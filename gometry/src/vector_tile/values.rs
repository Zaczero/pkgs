//! Scalar feature identifiers shared by the vector tile formats.

use pyo3::exceptions::{PyOverflowError, PyTypeError};
use pyo3::prelude::*;
use pyo3::types::{PyBool, PyInt};

pub(crate) fn feature_id(value: &Bound<'_, PyAny>, row: usize) -> PyResult<Option<u64>> {
    if value.is_none() {
        return Ok(None);
    }
    if value.is_instance_of::<PyBool>() || !value.is_instance_of::<PyInt>() {
        return Err(PyTypeError::new_err(format!(
            "feature {row} ID must be an unsigned integer"
        )));
    }
    value.extract::<u64>().map(Some).map_err(|_| {
        PyOverflowError::new_err(format!("feature {row} ID is outside the uint64 range"))
    })
}
