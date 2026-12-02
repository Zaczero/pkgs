use pyo3::prelude::*;

use crate::geometry::space::{ModelConstraint, SpaceUse};
use crate::py::metric::parse_metric;
use crate::{
    PyGeometry, broadcast2_geometry, exact_geometry, exact_geometry_array,
    expected_geometry_or_array, splitter_points_from_array,
};

/// Shared paths between two lineal geometries.
///
/// Parameters
/// ----------
/// left, right : Geometry, GeometryArray, or iterable of Geometry or None
///     Two lineal operands. Scalar and sequence inputs broadcast pairwise;
///     sequences must have equal length and compatible CRS/epoch frames.
///
/// Returns
/// -------
/// Geometry or GeometryArray
///     The shared linework.
///
/// Raises
/// ------
/// CRSMismatchError
///     If operands' CRS or coordinate-epoch metadata differ.
/// GeometryTypeError
///     If either operand is not lineal.
///
/// Examples
/// --------
/// >>> import gometry as gm
/// >>> gm.shared_paths(gm.LineString([(0, 0), (2, 0)]), gm.LineString([(1, 0), (3, 0)])).to_wkt()
/// 'GEOMETRYCOLLECTION (MULTILINESTRING ((1 0, 2 0)), MULTILINESTRING EMPTY)'
#[pyfunction]
pub(crate) fn shared_paths(
    left: &Bound<'_, PyAny>,
    right: &Bound<'_, PyAny>,
) -> PyResult<Py<PyAny>> {
    Python::attach(|py| {
        broadcast2_geometry(py, left, right, "shared_paths", |left, right, ctx| {
            let metric_access = || {
                ctx.metric.geographic_chart_metric()?.ok_or_else(|| {
                    crate::crs::CrsError::invalid(
                        "geographic shared_paths source ordinates require the operation's CRS metric",
                    )
                })
            };
            let context = crate::geometry::SourceArcContext::new(ctx.domain, Some(&metric_access));
            left.shape()
                .shared_paths_with_context(right.shape(), &context)
        })
    })
}

/// Split lineal geometry by point splitter(s).
///
/// Each piece retains source vertices, including consecutive equal-X/Y
/// vertices whose active Z/M ordinates differ and necessary pole-departure
/// records. Inserted fields use the original source parameter: affine fields
/// for Planar edges and original-ellipsoid arclength for Chart/Spherical edges.
///
/// Positive tolerance positions each cutter at one nearest location across
/// the source's complete linework, choosing the earliest source part and
/// parameter in a tie. Every interior visit to that model position is cut.
/// Distinct cut parameters remain distinct even when closer than the tolerance.
/// Stationary runs retain their records in the following piece; endpoint runs
/// do not create extra fragments. No source vertex moves to an off-line cutter.
///
/// Parameters
/// ----------
/// geom : Geometry or GeometryArray
///     Lineal geometry to split.
/// splitter : Geometry or GeometryArray
///     Point or multipoint cutter.
/// tolerance : float, keyword-only, optional
///     Finite non-negative positioning allowance. Geographic CRSs default to
///     metres, including Planar values; projected CRSs use native linear units
///     and CRS-free values use raw coordinate units. The default ``0.0`` uses
///     exact model incidence. A positive physical allowance can locate a cutter
///     on another longitude sheet without identifying distinct Planar positions.
/// metric : None, "cartesian", or Sphere, optional
///     Measuring surface, independently of the source curve model. Cartesian
///     distance is available only for Planar values.
/// unit : None or "meters", optional
///     Override the positioning allowance's distance units.
///
/// Returns
/// -------
/// GeometryArray or ListArray[GeometryArray]
///     A scalar line returns all split parts in one `GeometryArray`, even when
///     its cutter is an array of points. A line array returns one `ListArray` row
///     per source line; an array cutter is paired row by row. Missing line or
///     cutter rows produce ``None`` rows; present rows with no split parts
///     produce empty rows.
///
/// Raises
/// ------
/// GeometryError
///     If ``tolerance`` is negative or non-finite.
/// CRSMismatchError
///     If operands' CRS or coordinate-epoch metadata differ.
/// GeometryTypeError
///     If ``geom`` is not lineal.
///
/// Examples
/// --------
/// >>> import gometry as gm
/// >>> gm.split(gm.LineString([(0, 0), (2, 0)]), gm.Point(1, 0)).to_wkt()
/// ['LINESTRING (0 0, 1 0)', 'LINESTRING (1 0, 2 0)']
/// >>> pieces = gm.split(gm.GeometryArray([gm.LineString([(0, 0), (2, 0)])]), gm.Point(1, 0))
/// >>> pieces.offsets.tolist()
/// [0, 2]
#[pyfunction]
#[pyo3(signature = (geom, splitter, *, tolerance = 0.0, metric = None, unit = None))]
pub(crate) fn split(
    py: Python<'_>,
    geom: &Bound<'_, PyAny>,
    splitter: &Bound<'_, PyAny>,
    tolerance: f64,
    metric: Option<&Bound<'_, PyAny>>,
    unit: Option<crate::DistanceUnit>,
) -> PyResult<Py<PyAny>> {
    let tolerance = crate::NonNegative::try_new("tolerance", tolerance)?.get();
    let selection = parse_metric(metric)?;
    if let Some(geometry) = exact_geometry(geom) {
        if let Some(splitter) = exact_geometry(splitter) {
            return Ok(geometry
                .split(py, splitter, tolerance, selection, unit)?
                .into_pyobject(py)?
                .unbind()
                .into());
        }
        if let Some(splitters) = exact_geometry_array(splitter) {
            let splitter_points = splitter_points_from_array(splitters)?;
            geometry.frame.resolve_pair(
                ModelConstraint::Declared,
                &splitters.frame,
                ModelConstraint::Points,
                SpaceUse::Construction,
                "split",
            )?;
            return PyGeometry::split_shape_detached(
                py,
                std::sync::Arc::clone(&geometry.shape),
                splitter_points,
                geometry.frame.clone(),
                tolerance,
                selection,
                unit,
            )?
            .into_pyobject(py)
            .map(|array| array.unbind().into());
        }
    }
    if let Some(array) = exact_geometry_array(geom) {
        return Ok(array
            .split(py, splitter, tolerance, selection, unit)?
            .into_pyobject(py)?
            .unbind()
            .into());
    }
    Err(expected_geometry_or_array())
}
