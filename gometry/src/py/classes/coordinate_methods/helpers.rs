use pyo3::prelude::*;
use pyo3::types::PyTuple;

use crate::py::classes::coordinate_methods::{
    CoordinateAxes, CoordinateAxis, Point, PyCoordinates, coordinates, point_tuple,
};
use crate::py::errors::parameter_error;
use crate::py::numpy::{
    FrozenSliceOr, float64_array, frozen_slice_view_or, optional_float64_array,
};

/// Resolve an axis layout token to [`CoordinateAxes`]; `concept` names the
/// rejected parameter in the canonical error template.
pub(crate) fn parse_coordinate_axes(value: &str, concept: &str) -> PyResult<CoordinateAxes> {
    match value {
        "XY" => Ok(CoordinateAxes::XY),
        "XYZ" => Ok(CoordinateAxes::XYZ),
        "XYM" => Ok(CoordinateAxes::XYM),
        "XYZM" => Ok(CoordinateAxes::XYZM),
        other => Err(parameter_error(
            crate::tokens::unknown_token_message(concept, other, &["XY", "XYZ", "XYM", "XYZM"]),
            concept,
        )),
    }
}

/// The ordered axes of a layout: ``X``, ``Y``, then ``Z``/``M`` when present.
pub(crate) const fn coordinate_axis_order(axes: CoordinateAxes) -> ([CoordinateAxis; 4], usize) {
    match (axes.has_z(), axes.has_m()) {
        (false, false) => (
            [
                CoordinateAxis::X,
                CoordinateAxis::Y,
                CoordinateAxis::X,
                CoordinateAxis::X,
            ],
            2,
        ),
        (true, false) => (
            [
                CoordinateAxis::X,
                CoordinateAxis::Y,
                CoordinateAxis::Z,
                CoordinateAxis::X,
            ],
            3,
        ),
        (false, true) => (
            [
                CoordinateAxis::X,
                CoordinateAxis::Y,
                CoordinateAxis::M,
                CoordinateAxis::X,
            ],
            3,
        ),
        (true, true) => (
            [
                CoordinateAxis::X,
                CoordinateAxis::Y,
                CoordinateAxis::Z,
                CoordinateAxis::M,
            ],
            4,
        ),
    }
}

pub(crate) fn coordinate_ordinate(point: Point, axis: CoordinateAxis) -> Option<f64> {
    match axis {
        CoordinateAxis::X => Some(point.x),
        CoordinateAxis::Y => Some(point.y),
        CoordinateAxis::Z => point.z(),
        CoordinateAxis::M => point.m(),
    }
}

/// Materialize a row-major matrix, interleaving contiguous columns directly.
pub(crate) fn coordinate_matrix_data(
    py: Python<'_>,
    view: &coordinates::CoordinateView,
    axes: CoordinateAxes,
    missing: f64,
) -> PyResult<(usize, Vec<f64>)> {
    let (order, dims) = coordinate_axis_order(axes);
    let order = order
        .get(..dims)
        .expect("axis count fits its fixed order array");
    let rows = view.len_for_python(py)?;
    let count = rows.checked_mul(dims).ok_or_else(|| {
        pyo3::exceptions::PyOverflowError::new_err("coordinate matrix is too large")
    })?;
    let capacity = coordinates::checked_vector_len::<f64>(count, "coordinate matrix")?;
    let data = py.detach(|| {
        // Fast path: single contiguous CoordSeq backing (LineString, MultiPoint,
        // or dense packed points/lines/polygons) — interleave directly without
        // pre-zeroing or per-run slice splitting.
        if let Some(seq) = view.single_seq() {
            let mut data = Vec::with_capacity(capacity);
            interleave_column_slices(
                seq.xs(),
                seq.ys(),
                seq.zs(),
                seq.ms(),
                axes,
                missing,
                &mut data,
            );
            return data;
        }
        interleave_runs(view, axes, order, missing, capacity)
    });
    Ok((rows, data))
}

fn interleave_runs(
    view: &coordinates::CoordinateView,
    axes: CoordinateAxes,
    order: &[CoordinateAxis],
    missing: f64,
    capacity: usize,
) -> Vec<f64> {
    let mut data = Vec::with_capacity(capacity);
    view.for_each(&mut |_, run| match run {
        crate::geometry::CoordRun::Seq(seq) => {
            interleave_column_slices(
                seq.xs(),
                seq.ys(),
                seq.zs(),
                seq.ms(),
                axes,
                missing,
                &mut data,
            );
        },
        crate::geometry::CoordRun::Point(point) => {
            for &axis in order {
                data.push(coordinate_ordinate(point, axis).unwrap_or(missing));
            }
        },
    });
    data
}

pub(crate) fn interleave_column_slices(
    xs: &[f64],
    ys: &[f64],
    zs: Option<&[f64]>,
    ms: Option<&[f64]>,
    axes: CoordinateAxes,
    missing: f64,
    data: &mut Vec<f64>,
) {
    match (axes.has_z(), axes.has_m()) {
        (false, false) => {
            for (&x, &y) in xs.iter().zip(ys) {
                data.extend_from_slice(&[x, y]);
            }
        },
        (true, false) => match zs {
            Some(zs) => {
                for ((&x, &y), &z) in xs.iter().zip(ys).zip(zs) {
                    data.extend_from_slice(&[x, y, z]);
                }
            },
            None => {
                for (&x, &y) in xs.iter().zip(ys) {
                    data.extend_from_slice(&[x, y, missing]);
                }
            },
        },
        (false, true) => match ms {
            Some(ms) => {
                for ((&x, &y), &m) in xs.iter().zip(ys).zip(ms) {
                    data.extend_from_slice(&[x, y, m]);
                }
            },
            None => {
                for (&x, &y) in xs.iter().zip(ys) {
                    data.extend_from_slice(&[x, y, missing]);
                }
            },
        },
        (true, true) => match (zs, ms) {
            (Some(zs), Some(ms)) => {
                for (((&x, &y), &z), &m) in xs.iter().zip(ys).zip(zs).zip(ms) {
                    data.extend_from_slice(&[x, y, z, m]);
                }
            },
            (Some(zs), None) => {
                for ((&x, &y), &z) in xs.iter().zip(ys).zip(zs) {
                    data.extend_from_slice(&[x, y, z, missing]);
                }
            },
            (None, Some(ms)) => {
                for ((&x, &y), &m) in xs.iter().zip(ys).zip(ms) {
                    data.extend_from_slice(&[x, y, missing, m]);
                }
            },
            (None, None) => {
                for (&x, &y) in xs.iter().zip(ys) {
                    data.extend_from_slice(&[x, y, missing, missing]);
                }
            },
        },
    }
}

/// Format one coordinate as a Python tuple, honoring a fixed `select` layout
/// (absent Z/M become `None`) or the coordinate's native axes.
pub(crate) fn coordinate_tuple(
    py: Python<'_>,
    point: Point,
    layout: Option<CoordinateAxes>,
) -> PyResult<Py<PyAny>> {
    let Some(axes) = layout else {
        return point_tuple(py, point);
    };
    let (order, n) = coordinate_axis_order(axes);
    let order = order
        .get(..n)
        .expect("axis count fits its fixed order array");
    let values = order
        .iter()
        .map(|&axis| Ok(coordinate_ordinate(point, axis).into_pyobject(py)?.unbind()))
        .collect::<PyResult<Vec<_>>>()?;
    Ok(PyTuple::new(py, values)?.into_any().unbind())
}

impl<'a, 'py> FromPyObject<'a, 'py> for CoordinateAxes {
    type Error = PyErr;

    fn extract(value: pyo3::Borrowed<'a, 'py, PyAny>) -> PyResult<Self> {
        parse_coordinate_axes(value.extract::<&str>()?, "axes")
    }
}

/// One axis → frozen float64 ndarray of view length (NaN when the axis is
/// absent). Shared by `.x`/`.y`/`.z`/`.m` and `to_dict`.
pub(crate) fn column_axis_to_py(
    py: Python<'_>,
    slf: &Bound<'_, PyCoordinates>,
    axis: CoordinateAxis,
) -> PyResult<Py<PyAny>> {
    enum OwnedAxisColumn {
        Dense(Vec<f64>),
        Nullable(Vec<Option<f64>>),
    }

    frozen_slice_view_or(
        slf,
        |this| {
            let excluded = this.layout.is_some_and(|axes| match axis {
                CoordinateAxis::X | CoordinateAxis::Y => false,
                CoordinateAxis::Z => !axes.has_z(),
                CoordinateAxis::M => !axes.has_m(),
            });
            let column = if excluded {
                coordinates::CoordinateColumnRef::Missing
            } else {
                this.view.try_column(py, axis)?
            };
            Ok(match column {
                coordinates::CoordinateColumnRef::Borrowed(slice) => FrozenSliceOr::Borrowed(slice),
                coordinates::CoordinateColumnRef::Missing => {
                    let count = this.view.len_for_python(py)?;
                    let capacity =
                        coordinates::checked_vector_len::<f64>(count, "coordinate column")?;
                    FrozenSliceOr::Owned(OwnedAxisColumn::Dense(vec![f64::NAN; capacity]))
                },
                coordinates::CoordinateColumnRef::Dense(values) => {
                    FrozenSliceOr::Owned(OwnedAxisColumn::Dense(values))
                },
                coordinates::CoordinateColumnRef::Nullable(values) => {
                    FrozenSliceOr::Owned(OwnedAxisColumn::Nullable(values))
                },
            })
        },
        |py, owned| match owned {
            OwnedAxisColumn::Dense(values) => float64_array(py, values),
            OwnedAxisColumn::Nullable(values) => optional_float64_array(py, values),
        },
    )
}
