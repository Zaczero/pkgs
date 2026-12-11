//! One-pass classification of grid inputs by their first present logical row.
use pyo3::exceptions::PyTypeError;
use pyo3::prelude::*;
use pyo3::types::{PyList, PyTuple};

use crate::boundary::input::reject_complex_array;
use crate::geometry::GeometryKind;
use crate::py::functions::bulk_rows::{StreamedRow, stream_bulk};
use crate::{PyGeometryArray, Space, finite_coordinate_required};

pub(super) enum PointCellInput {
    GeometryArray(PyGeometryArray),
    Coordinates(Vec<f64>, Vec<f64>),
}

fn geometry_rows<'py>(
    values: &Bound<'py, PyAny>,
    iter: impl Iterator<Item = PyResult<Bound<'py, PyAny>>>,
    points: bool,
) -> PyResult<PyGeometryArray> {
    stream_bulk(values, iter, Space::default(), None, |item, row| {
        let geometry = crate::exact_geometry(item).ok_or_else(|| {
            PyTypeError::new_err("geometry collections may contain only Geometry values and None")
        })?;
        let shape = geometry.shape.shape();
        if points && GeometryKind::of(shape) != GeometryKind::Point {
            return Err(PyTypeError::new_err(format!(
                "point cell input row {row} must be a Point geometry"
            )));
        }
        Ok(StreamedRow {
            shape: shape.clone(),
            space: geometry.frame.clone(),
        })
    })
}

pub(super) fn geometry_iterable_array(
    values: &Bound<'_, PyAny>,
) -> PyResult<Option<PyGeometryArray>> {
    crate::py_iter_or_none(values)?
        .map(|iter| geometry_rows(values, iter, false))
        .transpose()
}

pub(super) fn point_cell_input(values: &Bound<'_, PyAny>) -> PyResult<Option<PointCellInput>> {
    reject_complex_array(values, "values")?;
    let Some(mut iter) = crate::py_iter_or_none(values)? else {
        return Ok(None);
    };
    let first = iter.next().transpose()?;
    let geometries = first
        .as_ref()
        .is_none_or(|item| item.is_none() || crate::exact_geometry(item).is_some());
    let rows = first.into_iter().map(Ok).chain(iter);
    if geometries {
        return geometry_rows(values, rows, true)
            .map(PointCellInput::GeometryArray)
            .map(Some);
    }
    let mut xs = Vec::new();
    let mut ys = Vec::new();
    for (row, item) in rows.enumerate() {
        crate::check_python_signals(values.py(), row)?;
        let item = item?;
        if crate::exact_geometry(&item).is_some() {
            return Err(PyTypeError::new_err(
                "geometry collections may contain only Geometry values and None",
            ));
        }
        let short = || {
            PyTypeError::new_err(format!(
                "coordinate matrix row {row} must contain at least x and y"
            ))
        };
        let (x, y) = if let Ok(tuple) = item.cast_exact::<PyTuple>() {
            coordinate_pair(|i| tuple.get_borrowed_item(i).map_err(|_| short()))?
        } else if let Ok(list) = item.cast_exact::<PyList>() {
            // Fetch y only after x conversion: __float__ may grow or shrink the list.
            coordinate_pair(|i| list.get_item(i).map_err(|_| short()))?
        } else {
            let Some(mut ordinates) = crate::py_iter_or_none(&item)? else {
                if row == 0 {
                    return Ok(None);
                }
                return Err(short());
            };
            coordinate_pair(|_| ordinates.next().transpose()?.ok_or_else(short))?
        };
        xs.push(x);
        ys.push(y);
    }
    Ok(Some(PointCellInput::Coordinates(xs, ys)))
}

fn coordinate_pair<'py, T: pyo3::BoundObject<'py, PyAny>>(
    mut get: impl FnMut(usize) -> PyResult<T>,
) -> PyResult<(f64, f64)> {
    let x = finite_coordinate_required("longitude", &get(0)?.as_borrowed())?;
    let y = finite_coordinate_required("latitude", &get(1)?.as_borrowed())?;
    Ok((x, y))
}
