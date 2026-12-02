//! Python publication of the four related polygonization result groups.

use crate::geometry::storage::ValidityMask;
use crate::py::support::{
    PolygonizeFull, Py, PyAny, PyAnyMethods as _, PyResult, Python, Space, polygonize_result_type,
};
use crate::py::list_array::ListArray;

pub(crate) fn py_polygonize_full(
    py: Python<'_>,
    full: PolygonizeFull,
    frame: &Space,
    missing: Option<&ValidityMask>,
) -> PyResult<Py<PyAny>> {
    let result_type = polygonize_result_type(py)?;
    let parts = ListArray::polygonize_full_parts(full, frame, missing)?;
    let result = result_type.call1(parts)?;
    Ok(result.unbind())
}
