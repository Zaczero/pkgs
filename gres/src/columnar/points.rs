//! Inspect PostGIS binary columns and transpose uniform, finite XY points without constructing row geometries.
//! The caller admits the local coordinate frame through Gometry before exposing the buffers.
use std::sync::Arc;

use arrow_array::{Array as _, BinaryArray, Float64Array, LargeBinaryArray, StructArray};
use arrow_schema::{DataType, Field};
use pyo3::prelude::*;
use pyo3::types::PyCapsule;

use super::interop::{Capsules, capsules, take_column};

/// Inspect the first present Arrow binary slice without copying its payload.
#[pyfunction]
pub(crate) fn first_srid(
    schema: &Bound<'_, PyCapsule>,
    array: &Bound<'_, PyCapsule>,
) -> PyResult<Option<u32>> {
    let (_, values) = take_column(schema, array)?;
    if values.null_count() == values.len() {
        return Ok(None);
    }
    let bytes = if let Some(source) = values.as_any().downcast_ref::<LargeBinaryArray>() {
        source.iter().flatten().next()
    } else if let Some(source) = values.as_any().downcast_ref::<BinaryArray>() {
        source.iter().flatten().next()
    } else {
        return Err(pyo3::exceptions::PyTypeError::new_err(
            "expected binary EWKB storage",
        ));
    };
    bytes.map(crate::ewkb::srid).transpose()
}

/// Return native coordinates and a representative row for frame admission. Mixed SRIDs,
/// missing SRIDs, different dimensions or non-finite values require the full reader.
#[pyfunction]
pub(crate) fn point_column<'py>(
    py: Python<'py>,
    schema: &Bound<'py, PyCapsule>,
    array: &Bound<'py, PyCapsule>,
) -> PyResult<Option<(Capsules<'py>, u32, usize)>> {
    let (_, values) = take_column(schema, array)?;
    let Some(source) = values.as_any().downcast_ref::<LargeBinaryArray>() else {
        return Ok(None);
    };
    let mut group = None;
    let mut x = Vec::with_capacity(source.len());
    let mut y = Vec::with_capacity(source.len());
    for (index, point) in source.iter().enumerate() {
        let xy = if let Some(b) = point {
            let Some((srid, x, y)) = crate::ewkb::xy_point(b) else {
                return Ok(None);
            };
            if srid == 0 || group.get_or_insert((srid, index)).0 != srid {
                return Ok(None);
            }
            (x, y)
        } else {
            (0., 0.)
        };
        x.push(xy.0);
        y.push(xy.1);
    }
    let Some((srid, index)) = group else {
        return Ok(None);
    };
    let nulls = source.nulls().cloned();
    let coordinate =
        |v: Vec<f64>| Arc::new(Float64Array::new(v.into(), nulls.clone())) as arrow_array::ArrayRef;
    let field = |name| Field::new(name, DataType::Float64, true);
    let result = StructArray::new(
        vec![field("x"), field("y")].into(),
        vec![coordinate(x), coordinate(y)],
        nulls,
    );
    Ok(Some((capsules(py, &result)?, srid, index)))
}
