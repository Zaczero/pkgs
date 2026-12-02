use pyo3::prelude::*;

use crate::dispatch::{MetricOp, kernels};
use crate::geometry::publication::{
    GeometryOutput, finish_geographic_snap, geographic_drawing_pending_row,
};
use crate::py::metric::parse_metric;
use crate::{DistanceUnit, PyGeometry, PyGeometryArray, finite_f64_required};

pub(crate) fn bounds_array(py: Python<'_>, values: &PyGeometryArray) -> PyResult<Py<PyAny>> {
    crate::dispatch::unary_array(
        py,
        values,
        crate::dispatch::Operation::Bounds,
        None,
        None,
        kernels::unary_bounds,
    )
}

/// Compute area in CRS-natural units or with a ``unit`` override.
///
/// For a ``GeometryCollection``, overlapping members count once, as the area
/// of their union. Parts of a valid ``MultiPolygon`` cannot overlap.
///
/// Geographic area follows the input Space's edges on the selected surface.
/// The default geographic surface is the CRS ellipsoid.
///
/// Parameters
/// ----------
/// geom : Geometry, GeometryArray, or iterable of geometry-like values or None
///     Input geometry, array, or iterable materialized as a row-preserving
///     array. Missing rows return ``nan``.
#[doc = unit_parameter_doc!(area)]
/// metric : None, "cartesian", or Sphere, optional
///     Measuring surface. Cartesian requires a Planar Space; Sphere requires
///     a geographic CRS. The default follows the CRS.
///
/// Returns
/// -------
/// float or numpy.ndarray
///     Scalar area or one value per row.
///
/// Raises
/// ------
/// CRSError
///     If the CRS lacks linear axis units for a metric result.
/// GeometryError
///     If ``unit='meters'`` is requested for a CRS-free geometry.
///
/// See Also
/// --------
/// Geometry.area : CRS-natural property form.
/// length : Length/perimeter with the same ``unit`` override.
///
/// Examples
/// --------
/// >>> import gometry as gm
/// >>> gm.area(gm.box(0, 0, 2, 2), metric='cartesian')
/// 4.0
#[pyfunction]
#[pyo3(signature = (geom, *, unit = None, metric = None))]
pub(crate) fn area(
    py: Python<'_>,
    geom: &Bound<'_, PyAny>,
    unit: Option<DistanceUnit>,
    metric: Option<&Bound<'_, PyAny>>,
) -> PyResult<Py<PyAny>> {
    use crate::geometry::space::{GeometryModel, ReinterpretationAdmission};
    let selection = parse_metric(metric)?;
    if unit.is_none()
        && let crate::crs::MetricSelection::Sphere(requested_radius) = selection
        && let Some(geometry) = crate::exact_geometry(geom)
        && geometry.frame.model() == GeometryModel::Spherical
        && geometry.crs_str().is_some_and(crate::crs::is_wgs84_lonlat)
    {
        let plan = geometry.prepared_plan();
        let shape = plan.shape();
        let polygon_fast_path = match shape {
            crate::geometry::Shape::Polygon(polygon) => Some((
                polygon
                    .rings()
                    .map(crate::geometry::Coordinates::coord_count)
                    .sum::<usize>(),
                true,
            )),
            crate::geometry::Shape::MultiPolygon(polygons) => Some((
                polygons
                    .iter()
                    .flat_map(crate::geometry::Polygon::rings)
                    .map(crate::geometry::Coordinates::coord_count)
                    .sum::<usize>(),
                false,
            )),
            crate::geometry::Shape::Point(_)
            | crate::geometry::Shape::MultiPoint(_)
            | crate::geometry::Shape::LineString(_)
            | crate::geometry::Shape::MultiLineString(_)
            | crate::geometry::Shape::GeometryCollection(_)
            | crate::geometry::Shape::Empty(..)
            | crate::geometry::Shape::Extended(_) => None,
        };
        if let Some((coords, is_single)) = polygon_fast_path {
            let radius = resolve_wgs84_sphere_radius(py, geometry.crs_str(), requested_radius)?;
            #[cfg(test)]
            {
                use crate::test_support::binary_dispatch_counters::metric_context_acquisition;
                metric_context_acquisition();
            }
            let domain = crate::geometry::topology_domain(&geometry.frame)?;
            let crate::geometry::TopologyDomain::Spherical(frame) = domain else {
                unreachable!("Spherical model resolves to Spherical topology domain");
            };
            let run = || -> crate::error::Result<f64> {
                ReinterpretationAdmission::Spherical(frame).row(shape.into())?;
                if shape.is_empty() {
                    return Ok(0.0);
                }
                if is_single {
                    let crate::geometry::Shape::Polygon(polygon) = shape else {
                        unreachable!("is_single tracks Shape::Polygon");
                    };
                    crate::geometry::normal_sphere_polygon_area(radius, polygon, frame)
                } else {
                    let crate::geometry::Shape::MultiPolygon(polygons) = shape else {
                        unreachable!("!is_single tracks Shape::MultiPolygon");
                    };
                    crate::geometry::normal_sphere_multipolygon_area(radius, polygons, frame)
                }
            };
            let value = if coords <= 1024 {
                run()?
            } else {
                py.detach(run)?
            };
            return Ok(value.into_pyobject(py)?.unbind().into());
        }
    }
    measure_natural_or_override(
        py,
        geom,
        unit,
        selection,
        crate::dispatch::Operation::Metric(MetricOp::Area),
        kernels::unary_area,
    )
}

/// Resolve the WGS84 authalic (or explicit) sphere radius once, avoiding
/// repeated PROJ runtime lookups on hot scalar spherical measurements.
fn resolve_wgs84_sphere_radius(
    py: Python<'_>,
    crs: Option<&str>,
    requested_radius: Option<crate::crs::SphereRadius>,
) -> PyResult<f64> {
    static WGS84_AUTHALIC: std::sync::OnceLock<f64> = std::sync::OnceLock::new();
    if let Some(radius) = requested_radius {
        return Ok(radius.get());
    }
    if let Some(&cached) = WGS84_AUTHALIC.get() {
        return Ok(cached);
    }
    let resolved = py.detach(|| -> crate::error::Result<f64> {
        let state = crate::crs::runtime_state_snapshot()?;
        let model = crate::crs::metric_model_at(crs, &state)?;
        let crate::crs::MetricModel::Geodesic { crs, .. } = model else {
            unreachable!("WGS84 lon/lat resolves to a geodesic metric");
        };
        Ok(crate::crs::SelectedSphere::Authalic
            .resolve(&crs, &state)?
            .get())
    })?;
    Ok(*WGS84_AUTHALIC.get_or_init(|| resolved))
}

pub(crate) fn area_natural_scalar(py: Python<'_>, geom: &PyGeometry) -> PyResult<f64> {
    crate::dispatch::unary_scalar(
        py,
        geom,
        crate::dispatch::Operation::Metric(MetricOp::Area),
        None,
        kernels::unary_area,
    )
}

pub(crate) fn area_natural_array(py: Python<'_>, values: &PyGeometryArray) -> PyResult<Py<PyAny>> {
    crate::dispatch::unary_array(
        py,
        values,
        crate::dispatch::Operation::Metric(MetricOp::Area),
        None,
        None,
        kernels::unary_area,
    )
}

/// The body every `unit=`-override measure free function shares: a scalar or
/// `GeometryArray` dispatches straight through, while a raw iterable is
/// materialized into one array first (the capability that earns these free
/// functions a place beside their property forms).
fn measure_natural_or_override(
    py: Python<'_>,
    geom: &Bound<'_, PyAny>,
    unit: Option<DistanceUnit>,
    selection: crate::crs::MetricSelection,
    op: crate::dispatch::Operation,
    kernel: crate::dispatch::UnaryMeasureKernel,
) -> PyResult<Py<PyAny>> {
    if crate::broadcast::classify_input(geom).is_some() {
        return crate::dispatch::dispatch_unary_with_metric(
            py, geom, op, unit, selection, None, kernel,
        );
    }
    let array = PyGeometryArray::new(geom, None)?;
    crate::dispatch::unary_array_with_metric(py, &array, op, unit, selection, None, kernel)
}

/// Compute length in CRS-natural units or with a ``unit`` override.
///
/// For a ``GeometryCollection``, length sums every member's length or
/// perimeter, including overlapping members.
///
/// Geographic length and perimeter follow the input Space's edges on the
/// selected surface. The default geographic surface is the CRS ellipsoid.
///
/// For chart polygons, artificial cut edges along the antimeridian seam
/// cancel out of the perimeter when opposite sides of the cut meet across the
/// seam (or when a single ring traces the same meridian in opposite directions
/// at wrapped longitudes). Genuine overlapping edges away from the seam remain
/// in the perimeter.
///
/// Parameters
/// ----------
/// geom : Geometry, GeometryArray, or iterable of geometry-like values or None
///     Input geometry, array, or iterable materialized as a row-preserving
///     array. Missing rows return ``nan``.
#[doc = unit_parameter_doc!()]
/// metric : None, "cartesian", or Sphere, optional
///     Measuring surface. Cartesian requires a Planar Space; Sphere requires
///     a geographic CRS. The default follows the CRS.
///
/// Returns
/// -------
/// float or numpy.ndarray
///     Scalar length or one value per row.
///
/// Raises
/// ------
/// CRSError
///     If the CRS lacks linear axis units for a metric result.
/// GeometryError
///     If ``unit='meters'`` is requested for a CRS-free geometry.
///
/// See Also
/// --------
/// Geometry.length : CRS-natural property form.
/// area : Area with the same ``unit`` override.
///
/// Examples
/// --------
/// >>> import gometry as gm
/// >>> gm.length(gm.LineString([(0, 0), (3, 4)]), metric='cartesian')
/// 5.0
#[pyfunction]
#[pyo3(signature = (geom, *, unit = None, metric = None))]
pub(crate) fn length(
    py: Python<'_>,
    geom: &Bound<'_, PyAny>,
    unit: Option<DistanceUnit>,
    metric: Option<&Bound<'_, PyAny>>,
) -> PyResult<Py<PyAny>> {
    use crate::geometry::space::{GeometryModel, ReinterpretationAdmission};
    let selection = parse_metric(metric)?;
    if unit.is_none()
        && let crate::crs::MetricSelection::Sphere(requested_radius) = selection
        && let Some(geometry) = crate::exact_geometry(geom)
        && geometry.frame.model() == GeometryModel::Spherical
        && geometry.crs_str().is_some_and(crate::crs::is_wgs84_lonlat)
    {
        let plan = geometry.prepared_plan();
        if let crate::geometry::Shape::LineString(line) = plan.shape() {
            let radius = resolve_wgs84_sphere_radius(py, geometry.crs_str(), requested_radius)?;
            #[cfg(test)]
            {
                use crate::test_support::binary_dispatch_counters::metric_context_acquisition;
                metric_context_acquisition();
            }
            let domain = crate::geometry::topology_domain(&geometry.frame)?;
            let crate::geometry::TopologyDomain::Spherical(frame) = domain else {
                unreachable!("Spherical model resolves to Spherical topology domain");
            };
            let run = || -> crate::error::Result<f64> {
                ReinterpretationAdmission::Spherical(frame).row(plan.shape().into())?;
                if line.is_empty() {
                    return Ok(0.0);
                }
                crate::crs::normal_sphere_line_length_columns(radius, line.xs(), line.ys(), frame)
            };
            let value = if line.len() <= 256 {
                run()?
            } else {
                py.detach(run)?
            };
            return Ok(value.into_pyobject(py)?.unbind().into());
        }
    }
    measure_natural_or_override(
        py,
        geom,
        unit,
        selection,
        crate::dispatch::Operation::Metric(MetricOp::Length),
        kernels::unary_length,
    )
}

/// Compute 3D length in CRS-natural units or with a ``unit`` override.
///
/// Parameters
/// ----------
/// geom : Geometry, GeometryArray, or iterable of geometry-like values or None
///     Input geometry, array, or iterable materialized as a row-preserving
///     array. Missing rows return ``nan``.
#[doc = unit_parameter_doc!()]
///     Geographic CRSs are not supported by 3D Euclidean metrics.
///
/// Returns
/// -------
/// float or numpy.ndarray
///     Scalar 3D length or one value per row.
///
/// Raises
/// ------
/// CRSError
///     If the CRS lacks linear axis units for a metric result.
/// GeometryError
///     If ``unit='meters'`` is requested for a CRS-free geometry.
/// InvalidGeometryError
///     If a scalar geometry lacks Z on every vertex.
///
/// See Also
/// --------
/// Geometry.length_3d : CRS-natural property form.
/// length : The 2D sibling, with the same ``unit`` override.
/// distance_3d : Pairwise 3D distance under the same metric.
///
/// Examples
/// --------
/// >>> import gometry as gm
/// >>> gm.length_3d(gm.from_wkt('LINESTRING Z (0 0 0, 3 4 0)'))
/// 5.0
#[pyfunction]
#[pyo3(signature = (geom, *, unit = None))]
pub(crate) fn length_3d(
    py: Python<'_>,
    geom: &Bound<'_, PyAny>,
    unit: Option<DistanceUnit>,
) -> PyResult<Py<PyAny>> {
    measure_natural_or_override(
        py,
        geom,
        unit,
        crate::crs::MetricSelection::Default,
        crate::dispatch::Operation::Metric(MetricOp::Length3d),
        kernels::unary_length_3d,
    )
}

pub(crate) fn length_natural_scalar(py: Python<'_>, geom: &PyGeometry) -> PyResult<f64> {
    crate::dispatch::unary_scalar(
        py,
        geom,
        crate::dispatch::Operation::Metric(MetricOp::Length),
        None,
        kernels::unary_length,
    )
}

pub(crate) fn length_natural_array(
    py: Python<'_>,
    values: &PyGeometryArray,
) -> PyResult<Py<PyAny>> {
    crate::dispatch::unary_array(
        py,
        values,
        crate::dispatch::Operation::Metric(MetricOp::Length),
        None,
        None,
        kernels::unary_length,
    )
}

fn snap_prepared(
    left: &crate::geometry::PreparedPlan,
    right: &crate::geometry::PreparedPlan,
    tolerance: f64,
    context: &crate::dispatch::MetricRowContext<'_>,
) -> crate::error::Result<crate::geometry::Shape> {
    let source = left.shape();
    let selected = context.metric.require_resolved(MetricOp::Snap)?;
    let metric_access = || {
        context
            .metric
            .source_chart_metric(context.frame.crs_str())?
            .ok_or_else(|| {
                crate::crs::CrsError::invalid("geographic snap requires its source CRS metric")
            })
    };
    let source_context =
        crate::geometry::SourceArcContext::new(context.domain, Some(&metric_access));
    source.snap_proximity(right.shape(), tolerance, selected, &source_context)
}

fn snap_output(
    left: &crate::geometry::PreparedPlan,
    right: &crate::geometry::PreparedPlan,
    tolerance: f64,
    context: &crate::dispatch::MetricRowContext<'_>,
) -> crate::error::Result<GeometryOutput> {
    let output = snap_prepared(left, right, tolerance, context)?;
    if &output == left.shape()
        || matches!(
            &output,
            crate::geometry::Shape::Point(_) | crate::geometry::Shape::MultiPoint(_)
        )
    {
        // Retained records and selections of admitted reference points have no
        // new curve drawing to admit. Point members remain independently
        // attributed; aligned aliases keep their source-side spelling.
        return Ok(GeometryOutput::Shape(output));
    }
    match context.domain {
        crate::geometry::TopologyDomain::Cartesian => Ok(GeometryOutput::Shape(output)),
        crate::geometry::TopologyDomain::Chart(_)
        | crate::geometry::TopologyDomain::Spherical(_)
            if context.lane.is_array() =>
        {
            Ok(GeometryOutput::Pending(geographic_drawing_pending_row(
                output,
                context.lane.row(),
                "snap",
            )?))
        },
        crate::geometry::TopologyDomain::Chart(_)
        | crate::geometry::TopologyDomain::Spherical(_) => Ok(GeometryOutput::Shape(
            finish_geographic_snap(output, context.frame.clone())?,
        )),
    }
}

/// Snap vertices of ``geom`` onto ``reference`` within ``tolerance``.
///
/// Each source vertex snaps independently to its nearest reference vertex at
/// or below ``tolerance``; if none is in range, it stays unchanged. An exact
/// model-position match takes precedence over physically coincident aliases.
/// Otherwise a computed-distance tie goes to the reference vertex with the smaller X,
/// then Y, using IEEE total order. Multiple source vertices may snap to the
/// same reference vertex.
///
/// On each line segment, every reference vertex whose projection lies in the
/// open segment, whose segment distance is at or below ``tolerance``, and
/// whose distance from both endpoints is greater than ``tolerance`` is
/// inserted at its reference X/Y. Insertions follow segment order; equal
/// projections are ordered by reference X/Y.
///
/// Snapped source vertices retain their own Z/M. Insertions interpolate fields
/// at the original source parameter: affine fields on Planar edges and
/// source-ellipsoid arclength fields on Chart and Spherical edges. Selecting a
/// measuring sphere does not change that source-field ellipsoid. Reference Z/M
/// never contributes. Geographic aliases retain the source-side longitude or
/// pole spelling needed for their incident branches.
///
/// Consecutive line
/// redundant source positions are emitted once, keeping the first. Necessary
/// Chart half-turn and pole-departure records survive. If only one coordinate
/// remains, the snapped start
/// and end are retained as two endpoints, which may share X/Y. Closed rings
/// are reclosed.
///
/// Snapping may collapse polygon rings: collapsed holes are dropped and a
/// collapsed shell produces an empty polygon. Snapping does not validate or
/// repair topology, so a snapped polygon may be invalid.
///
/// Parameters
/// ----------
/// geom : Geometry, GeometryArray, or iterable of Geometry or None
///     Geometry whose vertices are moved. Missing rows remain missing.
/// reference : Geometry, GeometryArray, or iterable of Geometry or None
///     Target geometry to snap onto.
/// tolerance : float or sequence of float
///     Maximum finite non-negative proximity in the selected metric's units.
///     Geographic CRSs default to metres, including Planar values; projected
///     CRSs use native linear units and CRS-free values use coordinate units.
///     Zero uses exact model identity and incidence. Positive physical snapping
///     can copy another longitude sheet into a Planar value; its edges remain
///     literal Planar edges. This bounds vertex/projection proximity, not the
///     deviation of the resulting curves.
/// metric : None, "cartesian", or Sphere, optional
///     Measuring surface, independently of the input curve model. Cartesian
///     distance is available only for Planar values.
/// unit : None or "meters", optional
///     Override the tolerance's distance units.
///
/// Returns
/// -------
/// Geometry or GeometryArray
///     Snapped result(s), with missing rows preserved.
///
/// Raises
/// ------
/// CRSMismatchError
///     If operands' CRS or coordinate-epoch metadata differ.
/// GeometryError
///     If ``tolerance`` is invalid.
///
/// Examples
/// --------
/// >>> import gometry as gm
/// >>> gm.snap(gm.Point(0.01, 0), gm.Point(0, 0), 0.1).to_wkt()
/// 'POINT (0 0)'
#[pyfunction]
#[pyo3(signature = (geom, reference, tolerance, *, metric = None, unit = None))]
pub(crate) fn snap(
    geom: &Bound<'_, PyAny>,
    reference: &Bound<'_, PyAny>,
    tolerance: &Bound<'_, PyAny>,
    metric: Option<&Bound<'_, PyAny>>,
    unit: Option<DistanceUnit>,
) -> PyResult<Py<PyAny>> {
    let geom_normalized = crate::normalize_geometry_batch(geom.py(), geom)?;
    let reference_normalized = crate::normalize_geometry_batch(reference.py(), reference)?;
    let geom = &geom_normalized;
    let reference = &reference_normalized;
    let geom_array = crate::broadcast::exact_geometry_array(geom);
    let ref_array = crate::broadcast::exact_geometry_array(reference);
    let resolver = MetricOp::Snap
        .resolver()
        .with_unit(unit)
        .with_metric(parse_metric(metric)?);
    let Some(len) = geom_array.or(ref_array).map(PyGeometryArray::len) else {
        let tolerance =
            crate::NonNegative::try_new("tolerance", finite_f64_required("tolerance", tolerance)?)?
                .get();
        return Python::attach(|py| {
            crate::dispatch::dispatch_binary_geometry(
                py,
                geom,
                reference,
                MetricOp::Snap.name(),
                resolver,
                false,
                move |left, right, context| snap_output(left, right, tolerance, context),
            )
        });
    };
    let tolerance = crate::F64Param::parse(tolerance, "tolerance", len)?;
    tolerance.require_non_negative("tolerance")?;
    Python::attach(|py| {
        crate::dispatch::dispatch_binary_geometry(
            py,
            geom,
            reference,
            "snap",
            resolver,
            false,
            move |left, right, context| {
                snap_output(left, right, tolerance.get(context.lane.row()), context)
            },
        )
    })
}
