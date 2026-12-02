use pyo3::prelude::*;

use crate::array::{ArrayRow, ArrayRowOperation, StreamingShapes};
use crate::broadcast::{
    BulkElement, CollectRows as _, GeometryInput, classify_input, expected_geometry_or_array,
    rows_err,
};
use crate::crs::local::CircleContext;
use crate::dispatch::metric::{
    Lane, LinearReferenceRow, MetricCtx, MetricResolver, MetricRowContext, MetricScratch,
};
use crate::dispatch::operation::{MetricOp, Operation};
use crate::dispatch::packed::{
    PackedLinearReference, PackedUnary, try_packed_linear_reference, try_unary_packed_array,
    try_unary_packed_bool, try_unary_packed_bounds, try_unary_packed_f64,
};
use crate::error::Result;
use crate::geometry::publication::{GeometryOutput, PublicationRows};
use crate::geometry::space::{GeometryModel, Space};
use crate::geometry::{PreparedPlan, Shape, TopologyDomain};
use crate::py::circles::CircleOutput;
use crate::{DistanceUnit, PyGeometry, PyGeometryArray, Typed};

/// Admit one geometry: its Space must suit the operation, and curves and surfaces
/// reach only the operations defined on them.
fn admit_scalar(op: Operation, geometry: &PyGeometry) -> Result<()> {
    admit_source_model(op, &geometry.frame)?;
    admit_curves(op, || geometry.shape.extended_kind())
}

/// Admit every row of an array under the rules of [`admit_scalar`].
fn admit_array(op: Operation, array: &PyGeometryArray) -> Result<()> {
    admit_source_model(op, &array.frame)?;
    admit_curves(op, || array.extended_kind())
}

fn admit_curves(
    op: Operation,
    kind: impl FnOnce() -> Option<crate::geometry::GeometryKind>,
) -> Result<()> {
    if op.admits_curves() {
        return Ok(());
    }
    crate::geometry::GeometryErrorKind::reject_curves(kind(), op.name())
}

/// Admit model-specific construction domains before scalar or packed dispatch.
fn admit_source_model(op: Operation, space: &Space) -> Result<()> {
    if matches!(
        op,
        Operation::AffineTransform
            | Operation::Translate
            | Operation::Rotate
            | Operation::Scale
            | Operation::Skew
            | Operation::Smooth
            | Operation::MinimumRotatedRectangle
            | Operation::Metric(MetricOp::MinimumWidth)
    ) && space.model() != GeometryModel::Planar
    {
        return Err(crate::geometry::GeometryErrorKind::message(format!(
            "{} requires a planar Space; use with_space(...) or to_space(...) to choose one",
            op.name()
        )));
    }
    if matches!(
        op,
        Operation::ConvexHull | Operation::Metric(MetricOp::ConcaveHull)
    ) && space.model() == GeometryModel::Chart
    {
        return Err(crate::geometry::GeometryErrorKind::ModelMismatch {
            operation: op.name().into(),
            left: space.model().name(),
            right: "planar or spherical",
        }
        .into());
    }
    Ok(())
}

fn execute_unary_scalar<R: pyo3::marker::Ungil>(
    geometry: &PyGeometry,
    plan: &PreparedPlan,
    domain: TopologyDomain,
    metric: MetricCtx<'_>,
    kernel: impl FnOnce(&PreparedPlan, &MetricRowContext<'_>) -> Result<R> + pyo3::marker::Ungil,
) -> Result<R> {
    let ctx = MetricRowContext {
        frame: &geometry.frame,
        domain,
        metric,
        lane: Lane::Scalar,
        frame_caches: None,
    };
    kernel(plan, &ctx)
}

#[expect(
    clippy::wildcard_enum_match_arm,
    reason = "only proven bounded predicate kernels execute attached; other operations keep their native boundary"
)]
fn scalar_unary_is_bounded(op: Operation, plan: &PreparedPlan, domain: TopologyDomain) -> bool {
    use Shape::{
        Empty, GeometryCollection, LineString, MultiLineString, MultiPoint, Point, Polygon,
    };
    let point_or_empty = matches!(plan.shape(), Point(_) | Empty(..));
    match op {
        Operation::IsEmpty => matches!(
            plan.shape(),
            Point(_) | Empty(..) | LineString(_) | MultiPoint(_)
        ),
        Operation::IsClosed => !matches!(plan.shape(), MultiLineString(_)),
        Operation::IsCcw => match plan.shape() {
            LineString(line) => line.len() < 4 || !plan.shape().is_closed(),
            _ => true,
        },
        Operation::IsConvex => !matches!(plan.shape(), Polygon(_)),
        Operation::IsRing => {
            point_or_empty
                || (!domain.is_geographic()
                    && (!matches!(plan.shape(), LineString(_)) || !plan.shape().is_closed()))
        },
        Operation::IsSimple => {
            point_or_empty
                || (!domain.is_geographic()
                    && (matches!(plan.shape(), GeometryCollection(_))
                        || plan.existing_simplicity().is_some()))
        },
        Operation::IsValid => {
            point_or_empty
                || if domain.is_geographic() {
                    plan.existing_structure_issue().is_some()
                } else {
                    plan.existing_validity().is_some()
                }
        },
        Operation::CrossesAntimeridian => {
            matches!(plan.shape(), Point(_) | Empty(..) | MultiPoint(_))
        },
        _ => false,
    }
}

/// Scalar geometry lane: resolve metric once, run one kernel, return the bulk element.
pub(crate) fn unary_scalar<R: BulkElement>(
    py: Python<'_>,
    geometry: &PyGeometry,
    op: Operation,
    unit: Option<DistanceUnit>,
    kernel: impl FnOnce(&PreparedPlan, &MetricRowContext<'_>) -> Result<R> + pyo3::marker::Ungil,
) -> PyResult<R> {
    unary_scalar_with_resolver(py, geometry, op, op.resolver_with_unit(unit), kernel)
}

/// Scalar measure lane with an explicitly selected measuring surface.
pub(crate) fn unary_scalar_with_metric<R: BulkElement>(
    py: Python<'_>,
    geometry: &PyGeometry,
    op: Operation,
    unit: Option<DistanceUnit>,
    selection: crate::crs::MetricSelection,
    kernel: impl FnOnce(&PreparedPlan, &MetricRowContext<'_>) -> Result<R> + pyo3::marker::Ungil,
) -> PyResult<R> {
    let resolver = op.resolver_with_unit(unit).with_metric(selection);
    unary_scalar_with_resolver(py, geometry, op, resolver, kernel)
}

fn unary_scalar_with_resolver<R: BulkElement>(
    py: Python<'_>,
    geometry: &PyGeometry,
    op: Operation,
    resolver: MetricResolver,
    kernel: impl FnOnce(&PreparedPlan, &MetricRowContext<'_>) -> Result<R> + pyo3::marker::Ungil,
) -> PyResult<R> {
    admit_scalar(op, geometry)?;
    let plan = geometry.prepared_plan();
    if matches!(resolver, MetricResolver::None) {
        let potentially_bounded = scalar_unary_is_bounded(op, &plan, TopologyDomain::Cartesian)
            || (op == Operation::IsValid && plan.existing_structure_issue().is_some());
        if potentially_bounded {
            let crs = geometry.crs_str();
            if crs.is_none_or(crate::crs::is_wgs84_lonlat) {
                let domain = crate::geometry::topology_domain(&geometry.frame)?;
                if scalar_unary_is_bounded(op, &plan, domain) {
                    return Ok(execute_unary_scalar(
                        geometry,
                        &plan,
                        domain,
                        MetricCtx::None,
                        kernel,
                    )?);
                }
                return Ok(py.detach(|| {
                    execute_unary_scalar(geometry, &plan, domain, MetricCtx::None, kernel)
                })?);
            }
            let state = crate::crs::runtime_state_snapshot()?;
            if crate::crs::thread_caches_are_current(&state)
                && let Some(info) = crate::crs::info_if_cached(crs.expect("tagged frame"), &state)?
            {
                let domain = match geometry.frame.model() {
                    GeometryModel::Planar => Some(TopologyDomain::Cartesian),
                    GeometryModel::Chart => info.geographic_frame().map(TopologyDomain::Chart),
                    GeometryModel::Spherical => {
                        info.geographic_frame().map(TopologyDomain::Spherical)
                    },
                };
                if let Some(domain) = domain {
                    if scalar_unary_is_bounded(op, &plan, domain) {
                        return Ok(execute_unary_scalar(
                            geometry,
                            &plan,
                            domain,
                            MetricCtx::None,
                            kernel,
                        )?);
                    }
                    return Ok(py.detach(|| {
                        execute_unary_scalar(geometry, &plan, domain, MetricCtx::None, kernel)
                    })?);
                }
            }
            return Ok(py.detach(|| {
                let domain = crate::geometry::topology_domain_at(&geometry.frame, Some(&state))?;
                execute_unary_scalar(geometry, &plan, domain, MetricCtx::None, kernel)
            })?);
        }
    }
    let run = || {
        let mut scratch = MetricScratch::default();
        let (domain, metric) = resolver.resolve_topology_ctx(&geometry.frame, &mut scratch)?;
        execute_unary_scalar(geometry, &plan, domain, metric, kernel)
    };
    if matches!(resolver, MetricResolver::Antimeridian)
        && geometry.crs_str().is_none()
        && scalar_unary_is_bounded(op, &plan, TopologyDomain::Cartesian)
    {
        return Ok(run()?);
    }
    if matches!(resolver, MetricResolver::Metric {
        op: MetricOp::Length | MetricOp::Area,
        ..
    }) && geometry.crs_str().is_none_or(crate::crs::is_wgs84_lonlat)
        && scalar_measure_is_bounded(plan.shape())
    {
        return Ok(run()?);
    }
    Ok(py.detach(run)?)
}

fn scalar_measure_is_bounded(shape: &Shape) -> bool {
    match shape {
        Shape::Point(_) | Shape::Empty(..) => true,
        Shape::LineString(line) => line.len() <= 256,
        Shape::Polygon(polygon) => {
            polygon.holes().next().is_none()
                && polygon
                    .shell()
                    .is_none_or(|shell| shell.coords().len() <= 256)
        },
        Shape::MultiPoint(_)
        | Shape::MultiLineString(_)
        | Shape::MultiPolygon(_)
        | Shape::GeometryCollection(_)
        | crate::geometry::Shape::Extended(_) => false,
    }
}

/// How the per-row unary fallback materializes a [`PreparedPlan`] handle.
///
/// Pure topology transforms only need the bare shape; persisting prepared
/// state (or frame caches) on every row is a memory leak against the
/// caller's intent. Validity/simplicity and other genuine prepared-plan
/// consumers keep the prepared/array-cached path. Distance-basis linref
/// needs a frame cache without necessarily needing prepared persistence.
#[derive(Clone, Copy)]
enum UnaryRowMode {
    /// Transient stack handle — no prepared-slot or frame-cache write.
    ShapeOnly,
    /// Persist large/mixed prepared handles into the array cache; still no
    /// eager frame-cache acquisition.
    Prepared,
}

/// Array geometry lane: resolve metric once, try packed fast paths, else per-row kernel.
pub(crate) fn unary_array<R: BulkElement>(
    py: Python<'_>,
    array: &PyGeometryArray,
    op: Operation,
    unit: Option<DistanceUnit>,
    packed: Option<&PackedUnary>,
    kernel: impl Fn(&PreparedPlan, &MetricRowContext<'_>) -> Result<R> + pyo3::marker::Ungil,
) -> PyResult<Py<PyAny>> {
    unary_array_with_metric(
        py,
        array,
        op,
        unit,
        crate::crs::MetricSelection::Default,
        packed,
        kernel,
    )
}

pub(crate) fn unary_array_with_metric<R: BulkElement>(
    py: Python<'_>,
    array: &PyGeometryArray,
    op: Operation,
    unit: Option<DistanceUnit>,
    selection: crate::crs::MetricSelection,
    packed: Option<&PackedUnary>,
    kernel: impl Fn(&PreparedPlan, &MetricRowContext<'_>) -> Result<R> + pyo3::marker::Ungil,
) -> PyResult<Py<PyAny>> {
    admit_array(op, array)?;
    let resolver = op.resolver_with_unit(unit).with_metric(selection);
    if op == Operation::CrossesAntimeridian {
        py.detach(|| {
            let domain = crate::geometry::topology_domain(&array.frame)?;
            crate::geometry::antimeridian_query_frame(&array.frame, domain).map(|_| ())
        })?;
    }
    if selection == crate::crs::MetricSelection::Default
        && let Some(result) = try_unary_packed_f64(py, array, op, unit)
    {
        return result;
    }
    if let Some(result) = try_unary_packed_bool(py, array, op) {
        return result;
    }
    if op == Operation::Bounds
        && let Some(result) = try_unary_packed_bounds(py, array)
    {
        return result;
    }
    if let Some(result) = try_unary_packed_array(py, array, op, resolver, packed) {
        return Ok(result?.into_pyobject(py)?.unbind().into());
    }
    // Bool/fact kernels (is_valid/is_simple/…) amortize prepared state across
    // repeats; distance-basis linref needs a frame cache; pure geometry
    // transforms use the Shape-only lane.
    let mode = unary_row_mode(op);
    let (values, output_frame) =
        run_unary_rows(py, array, resolver, mode, move |data, ctx, _rows| {
            kernel(data, ctx)
        })?;
    R::bulk_into_py_masked(values, py, &output_frame, array.missing())
}

const fn unary_row_mode(op: Operation) -> UnaryRowMode {
    match op {
        Operation::IsValid
        | Operation::IsSimple
        | Operation::IsRing
        | Operation::Bounds
        | Operation::Metric(MetricOp::Area | MetricOp::LineInterpolate | MetricOp::LineSubstring) => {
            UnaryRowMode::Prepared
        },
        Operation::AffineTransform
        | Operation::Boundary
        | Operation::BuildArea
        | Operation::Metric(
            MetricOp::Centroid
            | MetricOp::Bearing
            | MetricOp::Buffer
            | MetricOp::ConcaveHull
            | MetricOp::CrossTrackDistance
            | MetricOp::Destination
            | MetricOp::Distance
            | MetricOp::Distance3d
            | MetricOp::Dwithin
            | MetricOp::FrechetDistance
            | MetricOp::HausdorffDistance
            | MetricOp::InterpolateM
            | MetricOp::Length
            | MetricOp::Length3d
            | MetricOp::LineLocate
            | MetricOp::MaximumInscribedCircle
            | MetricOp::MinimumBoundingCircle
            | MetricOp::MinimumClearance
            | MetricOp::MinimumClearanceLine
            | MetricOp::MinimumWidth
            | MetricOp::Nearest
            | MetricOp::NearestPoints
            | MetricOp::OffsetCurve
            | MetricOp::PointBetween
            | MetricOp::PointBetweenRhumb
            | MetricOp::Polylabel
            | MetricOp::RemoveRepeatedPoints
            | MetricOp::RhumbBearing
            | MetricOp::RhumbDestination
            | MetricOp::RhumbDistance
            | MetricOp::SamplePoints
            | MetricOp::Segmentize
            | MetricOp::ShortestLine
            | MetricOp::Simplify
            | MetricOp::Snap
            | MetricOp::SpatialIndexDistanceQuery
            | MetricOp::Split
            | MetricOp::Triangulate,
        )
        | Operation::ConvexHull
        | Operation::CrossesAntimeridian
        | Operation::Difference
        | Operation::Envelope
        | Operation::Force2d
        | Operation::Force3d
        | Operation::Intersection
        | Operation::IsCcw
        | Operation::IsClosed
        | Operation::IsConvex
        | Operation::IsEmpty
        | Operation::Linearize
        | Operation::MinimumRotatedRectangle
        | Operation::Node
        | Operation::Normalize
        | Operation::OrientPolygons
        | Operation::PointOnSurface
        | Operation::Quantize
        | Operation::Repair
        | Operation::Reverse
        | Operation::Rotate
        | Operation::Scale
        | Operation::Skew
        | Operation::Smooth
        | Operation::SnapToGrid
        | Operation::SwapXy
        | Operation::SymmetricDifference
        | Operation::Translate
        | Operation::Union
        | Operation::UniquePoints
        | Operation::Predicate(_) => UnaryRowMode::ShapeOnly,
    }
}

fn execute_unary_rows<T: pyo3::marker::Ungil>(
    py: Python<'_>,
    array: PyGeometryArray,
    domain: TopologyDomain,
    metric: MetricCtx<'_>,
    mode: UnaryRowMode,
    missing: impl Fn() -> T + Copy + pyo3::marker::Ungil,
    kernel: impl Fn(&PreparedPlan, &MetricRowContext<'_>, &mut ArrayRowOperation<'_>) -> Result<T>
    + pyo3::marker::Ungil,
) -> std::result::Result<Vec<T>, (usize, crate::error::Error)> {
    py.detach(move || {
        let mut rows = array.row_operation();
        rows.rows_with_missing(missing)
            .map(|row| match row {
                ArrayRow::Missing { value, .. } => Ok(value),
                ArrayRow::Present(present) => {
                    let row_index = present.logical();
                    let shape_row = present.row();
                    let ctx = MetricRowContext {
                        frame: &array.frame,
                        domain,
                        metric,
                        lane: Lane::Array(row_index),
                        frame_caches: None,
                    };
                    match mode {
                        UnaryRowMode::ShapeOnly => {
                            // Transient handle — never write prepared slots.
                            let data = crate::array::PreparedRow::transient(shape_row)?;
                            kernel(&data, &ctx, &mut rows)
                        },
                        UnaryRowMode::Prepared => {
                            let data = rows.prepared_at(row_index, shape_row)?;
                            kernel(&data, &ctx, &mut rows)
                        },
                    }
                },
            })
            .collect_rows()
    })
}

fn execute_unary_shape_rows<R: Into<GeometryOutput>>(
    py: Python<'_>,
    array: PyGeometryArray,
    domain: TopologyDomain,
    metric: MetricCtx<'_>,
    mode: UnaryRowMode,
    kernel: impl Fn(&PreparedPlan, &MetricRowContext<'_>, &mut ArrayRowOperation<'_>) -> Result<R>
    + pyo3::marker::Ungil,
) -> crate::error::BatchResult<PyGeometryArray> {
    py.detach(move || {
        let mut rows = array.row_operation();
        let mut output = PublicationRows::with_capacity(array.len());
        for row in rows.rows_with_missing(Shape::empty_point) {
            let (logical, result) = match row {
                ArrayRow::Missing { logical, .. } => (logical, output.try_push_missing()),
                ArrayRow::Present(present) => {
                    let row_index = present.logical();
                    let shape_row = present.row();
                    let ctx = MetricRowContext {
                        frame: &array.frame,
                        domain,
                        metric,
                        lane: Lane::Array(row_index),
                        frame_caches: None,
                    };
                    let data = match mode {
                        UnaryRowMode::ShapeOnly => crate::array::PreparedRow::transient(shape_row),
                        UnaryRowMode::Prepared => rows.prepared_at(row_index, shape_row),
                    };
                    let result = match data {
                        Ok(data) => kernel(&data, &ctx, &mut rows)
                            .and_then(|value| output.try_push(value.into())),
                        Err(error) => Err(error),
                    };
                    (row_index, result)
                },
            };
            result.map_err(|error| crate::error::BatchError::Row {
                row: logical,
                error,
            })?;
        }
        drop(rows);
        output
            .finish(array.frame.clone())
            .map_err(crate::error::BatchError::from)
    })
}

fn run_unary_shape_rows<R: Into<GeometryOutput>>(
    py: Python<'_>,
    array: &PyGeometryArray,
    resolver: super::metric::MetricResolver,
    mode: UnaryRowMode,
    kernel: impl Fn(&PreparedPlan, &MetricRowContext<'_>, &mut ArrayRowOperation<'_>) -> Result<R>
    + pyo3::marker::Ungil,
) -> PyResult<PyGeometryArray> {
    let frame = array.frame.clone();
    let output = match resolver {
        MetricResolver::None => {
            let domain = crate::geometry::topology_domain(&frame)?;
            execute_unary_shape_rows(py, array.clone(), domain, MetricCtx::None, mode, kernel)
                .map_err(PyErr::from)?
        },
        resolver @ (MetricResolver::Antimeridian
        | MetricResolver::Metric { .. }
        | MetricResolver::Metric3d { .. }
        | MetricResolver::GeographicCarry) => {
            let mut metric_scratch = MetricScratch::default();
            let result = match resolver.resolve_topology_ctx(&frame, &mut metric_scratch) {
                Ok((domain, metric)) => {
                    execute_unary_shape_rows(py, array.clone(), domain, metric, mode, kernel)
                },
                Err(error) => {
                    drop(metric_scratch);
                    return Err(error.into());
                },
            };
            drop(metric_scratch);
            result.map_err(PyErr::from)?
        },
    };
    Ok(output)
}

/// The per-row unary lane shared by every array return type: resolve the
/// metric once, run the kernel over each row inside one ``py.detach``.
fn run_unary_rows<T: BulkElement>(
    py: Python<'_>,
    array: &PyGeometryArray,
    resolver: super::metric::MetricResolver,
    mode: UnaryRowMode,
    kernel: impl Fn(&PreparedPlan, &MetricRowContext<'_>, &mut ArrayRowOperation<'_>) -> Result<T>
    + pyo3::marker::Ungil,
) -> PyResult<(Vec<T>, Space)> {
    match resolver {
        MetricResolver::None => {
            let domain = crate::geometry::topology_domain(&array.frame)?;
            let values = execute_unary_rows(
                py,
                array.clone(),
                domain,
                MetricCtx::None,
                mode,
                T::missing_value,
                kernel,
            )
            .map_err(rows_err)?;
            Ok((values, array.frame.clone()))
        },
        resolver @ (MetricResolver::Antimeridian
        | MetricResolver::Metric { .. }
        | MetricResolver::Metric3d { .. }
        | MetricResolver::GeographicCarry) => {
            let mut metric_scratch = MetricScratch::default();
            let result = match resolver.resolve_topology_ctx(&array.frame, &mut metric_scratch) {
                Ok((domain, metric)) => execute_unary_rows(
                    py,
                    array.clone(),
                    domain,
                    metric,
                    mode,
                    T::missing_value,
                    kernel,
                ),
                Err(error) => {
                    drop(metric_scratch);
                    return Err(error.into());
                },
            };
            drop(metric_scratch);
            let values = result.map_err(rows_err)?;
            Ok((values, array.frame.clone()))
        },
    }
}

/// Resolve a retained circle's shared context before running any array row.
pub(crate) fn unary_circle_array(
    py: Python<'_>,
    array: &PyGeometryArray,
    op: Operation,
    unit: Option<DistanceUnit>,
    selection: crate::crs::MetricSelection,
    kernel: impl Fn(&PreparedPlan, &MetricRowContext<'_>) -> Result<CircleOutput> + pyo3::marker::Ungil,
) -> PyResult<(Vec<CircleOutput>, std::sync::Arc<CircleContext>)> {
    admit_array(op, array)?;
    let resolver = op.resolver_with_unit(unit).with_metric(selection);
    let mut scratch = MetricScratch::default();
    let (domain, metric) = resolver.resolve_topology_ctx(&array.frame, &mut scratch)?;
    let operation = op.metric_op().expect("circle operations select a metric");
    let context = std::sync::Arc::new(CircleContext::from_resolved(
        &array.frame,
        metric.require_resolved(operation)?,
        unit,
    )?);
    let values = execute_unary_rows(
        py,
        array.clone(),
        domain,
        metric,
        unary_row_mode(op),
        || CircleOutput(None),
        move |data, ctx, _rows| kernel(data, ctx),
    )
    .map_err(rows_err)?;
    Ok((values, context))
}

/// Resolve a retained scalar circle and its context in the same metric scope.
pub(crate) fn unary_circle_scalar(
    py: Python<'_>,
    geometry: &PyGeometry,
    op: Operation,
    unit: Option<DistanceUnit>,
    selection: crate::crs::MetricSelection,
    kernel: impl FnOnce(&PreparedPlan, &MetricRowContext<'_>) -> Result<CircleOutput>
    + pyo3::marker::Ungil,
) -> PyResult<(CircleOutput, std::sync::Arc<CircleContext>)> {
    admit_scalar(op, geometry)?;
    let plan = geometry.prepared_plan();
    let resolver = op.resolver_with_unit(unit).with_metric(selection);
    py.detach(|| {
        let mut scratch = MetricScratch::default();
        let (domain, metric) = resolver.resolve_topology_ctx(&geometry.frame, &mut scratch)?;
        let operation = op.metric_op().expect("circle operations select a metric");
        let context = std::sync::Arc::new(CircleContext::from_resolved(
            &geometry.frame,
            metric.require_resolved(operation)?,
            unit,
        )?);
        let value = execute_unary_scalar(geometry, &plan, domain, metric, kernel)?;
        Ok::<_, crate::error::Error>((value, context))
    })
    .map_err(PyErr::from)
}

/// Scalar geometry method returning a typed leaf geometry.
pub(crate) fn unary_scalar_shape(
    py: Python<'_>,
    geometry: &PyGeometry,
    op: Operation,
    unit: Option<DistanceUnit>,
    kernel: impl FnOnce(&PreparedPlan, &MetricRowContext<'_>) -> Result<Shape> + pyo3::marker::Ungil,
) -> PyResult<Typed> {
    let frame = geometry.frame.clone();
    let shape = unary_scalar(py, geometry, op, unit, kernel)?;
    Ok(Typed(PyGeometry::with_frame(shape, frame)))
}

/// Scalar geometry operation whose public contract selects a measurement
/// surface independently of the geometry's stored Space.
pub(crate) fn unary_scalar_shape_with_metric(
    py: Python<'_>,
    geometry: &PyGeometry,
    op: Operation,
    unit: Option<DistanceUnit>,
    selection: crate::crs::MetricSelection,
    kernel: impl FnOnce(&PreparedPlan, &MetricRowContext<'_>) -> Result<Shape> + pyo3::marker::Ungil,
) -> PyResult<Typed> {
    let frame = geometry.frame.clone();
    let resolver = op.resolver_with_unit(unit).with_metric(selection);
    let shape = unary_scalar_with_resolver(py, geometry, op, resolver, kernel)?;
    Ok(Typed(PyGeometry::with_frame(shape, frame)))
}

/// Array geometry method returning a `GeometryArray` — natively, without the
/// Python-object round-trip (`Py<PyAny>` -> downcast -> borrow -> clone) the
/// generic lane would pay.
///
/// Geometry-returning unaries: prefer pure-`Shape` fallback (no prepared
/// persistence). Distance-basis linref still acquires a frame cache via
/// [`unary_row_mode`].
pub(crate) fn unary_array_shapes<R: Into<GeometryOutput>>(
    py: Python<'_>,
    array: &PyGeometryArray,
    op: Operation,
    unit: Option<DistanceUnit>,
    packed: Option<&PackedUnary>,
    kernel: impl Fn(&PreparedPlan, &MetricRowContext<'_>) -> Result<R> + pyo3::marker::Ungil,
) -> PyResult<PyGeometryArray> {
    let resolver = op.resolver_with_unit(unit);
    unary_array_shapes_with_resolver(py, array, op, resolver, packed, kernel)
}

fn unary_array_shapes_with_resolver<R: Into<GeometryOutput>>(
    py: Python<'_>,
    array: &PyGeometryArray,
    op: Operation,
    resolver: MetricResolver,
    packed: Option<&PackedUnary>,
    kernel: impl Fn(&PreparedPlan, &MetricRowContext<'_>) -> Result<R> + pyo3::marker::Ungil,
) -> PyResult<PyGeometryArray> {
    admit_array(op, array)?;
    if let Some(result) = try_unary_packed_array(py, array, op, resolver, packed) {
        return result;
    }
    run_unary_shape_rows(
        py,
        array,
        resolver,
        unary_row_mode(op),
        move |data, ctx, _rows| kernel(data, ctx),
    )
}

/// Array geometry operation whose public contract selects a measurement
/// surface independently of the geometry's stored Space.
pub(crate) fn unary_array_shapes_with_metric<R: Into<GeometryOutput>>(
    py: Python<'_>,
    array: &PyGeometryArray,
    op: Operation,
    unit: Option<DistanceUnit>,
    selection: crate::crs::MetricSelection,
    packed: Option<&PackedUnary>,
    kernel: impl Fn(&PreparedPlan, &MetricRowContext<'_>) -> Result<R> + pyo3::marker::Ungil,
) -> PyResult<PyGeometryArray> {
    let resolver = op.resolver_with_unit(unit).with_metric(selection);
    unary_array_shapes_with_resolver(py, array, op, resolver, packed, kernel)
}

fn execute_scalar_linref<R: pyo3::marker::Ungil>(
    py: Python<'_>,
    geometry: &PyGeometry,
    op: Operation,
    resolver: super::metric::MetricResolver,
    kernel: impl FnOnce(&PreparedPlan, &LinearReferenceRow<'_>) -> Result<R> + pyo3::marker::Ungil,
) -> PyResult<R> {
    let frame = &geometry.frame;
    let mut scratch = MetricScratch::default();
    let result = {
        let (domain, metric) = match resolver.resolve_topology_ctx(frame, &mut scratch) {
            Ok(resolved) => resolved,
            Err(error) => {
                drop(scratch);
                return Err(error.into());
            },
        };
        let resolved_metric = match metric.require_resolved(
            op.metric_op()
                .expect("linear-reference operation must carry metric identity"),
        ) {
            Ok(metric) => metric,
            Err(error) => {
                drop(scratch);
                return Err(PyErr::from(error));
            },
        };
        let row = LinearReferenceRow {
            lane: Lane::Scalar,
            domain,
            metric: resolved_metric,
            cache: &geometry.frame_cache(),
        };
        let plan = geometry.prepared_plan();
        py.detach(move || kernel(&plan, &row))
    };
    drop(scratch);
    Ok(result?)
}

pub(crate) fn unary_scalar_linref_shape(
    py: Python<'_>,
    geometry: &PyGeometry,
    op: Operation,
    resolver: super::metric::MetricResolver,
    kernel: impl FnOnce(&PreparedPlan, &LinearReferenceRow<'_>) -> Result<Shape> + pyo3::marker::Ungil,
) -> PyResult<Typed> {
    let frame = geometry.frame.clone();
    let shape = execute_scalar_linref(py, geometry, op, resolver, kernel)?;
    Ok(Typed(PyGeometry::with_frame(shape, frame)))
}

/// Evaluate several stations on one scalar geometry while sharing its
/// prepared plan and metric context. Each station remains on the scalar lane,
/// so invalid M support keeps the same error behavior as one scalar call.
pub(crate) fn unary_scalar_linref_column(
    py: Python<'_>,
    geometry: &PyGeometry,
    op: Operation,
    resolver: super::metric::MetricResolver,
    stations: Vec<f64>,
    kernel: impl Fn(&PreparedPlan, &LinearReferenceRow<'_>, f64) -> Result<Shape> + pyo3::marker::Ungil,
) -> PyResult<PyGeometryArray> {
    let frame = geometry.frame.clone();
    let shapes = execute_scalar_linref(py, geometry, op, resolver, move |plan, row| {
        stations
            .into_iter()
            .map(|station| kernel(plan, row, station))
            .collect::<Result<Vec<_>>>()
    })?;
    Ok(PyGeometryArray::from_shapes(shapes, frame)?)
}

pub(crate) fn unary_array_linref_shapes(
    py: Python<'_>,
    array: &PyGeometryArray,
    packed: &PackedLinearReference,
    kernel: impl Fn(&PreparedPlan, &LinearReferenceRow<'_>) -> Result<Shape> + pyo3::marker::Ungil,
) -> PyResult<PyGeometryArray> {
    if let Some(result) = try_packed_linear_reference(py, array, packed) {
        return result;
    }
    let model = match packed {
        PackedLinearReference::InterpolatePoint { metric, .. }
        | PackedLinearReference::Substring { metric, .. } => metric,
    };
    unary_array_linref_with_model(py, array, model, kernel)
}

pub(crate) fn unary_array_linref_with_model(
    py: Python<'_>,
    array: &PyGeometryArray,
    model: &crate::crs::MetricModel,
    kernel: impl Fn(&PreparedPlan, &LinearReferenceRow<'_>) -> Result<Shape> + pyo3::marker::Ungil,
) -> PyResult<PyGeometryArray> {
    unary_array_linref_with_model_role(
        py,
        array,
        model,
        crate::crs::ResolvedMetric::from_selected_model,
        kernel,
    )
}

/// Evaluate M-basis rows using the original source ellipsoid.
pub(crate) fn unary_array_linref_with_source_model(
    py: Python<'_>,
    array: &PyGeometryArray,
    model: &crate::crs::MetricModel,
    kernel: impl Fn(&PreparedPlan, &LinearReferenceRow<'_>) -> Result<Shape> + pyo3::marker::Ungil,
) -> PyResult<PyGeometryArray> {
    unary_array_linref_with_model_role(
        py,
        array,
        model,
        crate::crs::ResolvedMetric::from_model,
        kernel,
    )
}

fn unary_array_linref_with_model_role(
    py: Python<'_>,
    array: &PyGeometryArray,
    model: &crate::crs::MetricModel,
    resolve: fn(&crate::crs::MetricModel) -> Result<crate::crs::ResolvedMetric>,
    kernel: impl Fn(&PreparedPlan, &LinearReferenceRow<'_>) -> Result<Shape> + pyo3::marker::Ungil,
) -> PyResult<PyGeometryArray> {
    let frame = array.frame.clone();
    let domain = py.detach(|| match model {
        crate::crs::MetricModel::Geodesic { state, .. } => {
            crate::geometry::topology_domain_at(&frame, Some(state))
        },
        crate::crs::MetricModel::Planar { .. } => crate::geometry::topology_domain(&frame),
    })?;
    let array = array.clone();
    let result = py.detach(move || {
        let mut rows = array.row_operation();
        let mut output = StreamingShapes::with_capacity(0, array.len());
        let mut resolved = None;
        for row in rows.rows_with_missing(Shape::empty_point) {
            let (logical, result) = match row {
                ArrayRow::Missing { logical, .. } => (logical, output.try_push_missing()),
                ArrayRow::Present(present) => {
                    let row_index = present.logical();
                    let shape = present.row();
                    let result = crate::array::PreparedRow::transient(shape)
                        .and_then(|data| {
                            let cache = rows.frame_cache(row_index);
                            if let crate::crs::MetricModel::Geodesic { frame, .. } = model {
                                if matches!(domain, TopologyDomain::Chart(_)) {
                                    crate::geometry::GeographicPrepared::try_new(
                                        &data, &cache, *frame,
                                    )?;
                                } else {
                                    crate::crs::ensure_geographic_domain_in_frame(
                                        *frame,
                                        data.shape(),
                                    )?;
                                }
                            }
                            if resolved.is_none() {
                                resolved = Some(resolve(model)?);
                            }
                            let row = LinearReferenceRow {
                                lane: Lane::Array(row_index),
                                domain,
                                metric: resolved
                                    .as_ref()
                                    .expect("a present linear-reference row resolves its metric"),
                                cache: &cache,
                            };
                            kernel(&data, &row)
                        })
                        .and_then(|shape| output.try_push(shape));
                    (row_index, result)
                },
            };
            result.map_err(|error| (logical, error))?;
        }
        Ok(output)
    });
    let output = result.map_err(rows_err)?;
    output.finish(frame).map_err(PyErr::from)
}

/// Geometry-returning array lane for constructive operations whose generated
/// work is bounded independently per present original row. Each row's kernel
/// shares its account across all nested parts/rings; missing rows spend nothing.
pub(crate) fn unary_array_shapes_budgeted(
    py: Python<'_>,
    array: &PyGeometryArray,
    op: Operation,
    unit: Option<DistanceUnit>,
    selection: crate::crs::MetricSelection,
    parameter: &'static str,
    mut kernel: impl FnMut(
        &PreparedPlan,
        &MetricRowContext<'_>,
        &mut crate::geometry::ExpansionBudget,
    ) -> Result<Shape>
    + pyo3::marker::Ungil,
) -> PyResult<PyGeometryArray> {
    admit_array(op, array)?;
    let resolver = op.resolver_with_unit(unit).with_metric(selection);
    let frame = array.frame.clone();
    let output_frame = frame.clone();
    let mut metric_scratch =
        (!matches!(resolver, MetricResolver::None)).then(MetricScratch::default);
    let context = metric_scratch.as_mut().map_or_else(
        || crate::geometry::topology_domain(&frame).map(|domain| (domain, MetricCtx::None)),
        |scratch| resolver.resolve_topology_ctx(&frame, scratch),
    );
    let (domain, metric) = match context {
        Ok(context) => context,
        Err(error) => {
            drop(metric_scratch);
            return Err(error.into());
        },
    };
    let array = array.clone();
    let result = {
        py.detach(move || {
            let mut rows = array.row_operation();
            let mut output = StreamingShapes::with_capacity(0, array.len());
            for row in rows.rows_with_missing(Shape::empty_point) {
                let (logical, result) = match row {
                    ArrayRow::Missing { logical, .. } => (logical, output.try_push_missing()),
                    ArrayRow::Present(present) => {
                        let row = present.logical();
                        let shape_row = present.row();
                        let ctx = MetricRowContext {
                            frame: &frame,
                            domain,
                            metric,
                            lane: Lane::Array(row),
                            frame_caches: None,
                        };
                        let result = match rows.prepared_at(row, shape_row) {
                            Ok(data) => {
                                let mut budget =
                                    crate::geometry::ExpansionBudget::new(op.name(), parameter);
                                kernel(&data, &ctx, &mut budget)
                                    .and_then(|shape| output.try_push(shape))
                            },
                            Err(error) => Err(error),
                        };
                        (row, result)
                    },
                };
                result.map_err(|error| (logical, error))?;
            }
            Ok(output)
        })
    };
    drop(metric_scratch);
    let output = result.map_err(rows_err)?;
    output.finish(output_frame).map_err(PyErr::from)
}

/// Unified unary scalar/array dispatch: classify once, resolve metric once,
/// try packed-column fast paths on the array lane, then run one kernel per row
/// inside a single ``py.detach``, bulk-convert via [`BulkElement`].
pub(crate) fn dispatch_unary_with_metric<R: BulkElement>(
    py: Python<'_>,
    value: &Bound<'_, PyAny>,
    op: Operation,
    unit: Option<DistanceUnit>,
    selection: crate::crs::MetricSelection,
    packed: Option<&PackedUnary>,
    kernel: impl Fn(&PreparedPlan, &MetricRowContext<'_>) -> Result<R> + pyo3::marker::Ungil,
) -> PyResult<Py<PyAny>> {
    use GeometryInput::{Many, One};
    let Some(input) = classify_input(value) else {
        return Err(expected_geometry_or_array());
    };
    match input {
        One(geometry) => {
            let frame = geometry.frame.clone();
            let result =
                unary_scalar_with_metric(py, geometry, op, unit, selection, |data, ctx| {
                    kernel(data, ctx)
                })?;
            R::into_py(result, py, &frame)
        },
        Many(array) => unary_array_with_metric(py, array, op, unit, selection, packed, kernel),
    }
}

#[cfg(test)]
mod scalar_boundary_tests {
    use std::sync::atomic::{AtomicBool, Ordering};

    use super::*;
    use crate::crs::frame::{Frame, crs_arc_static};
    use crate::dispatch::kernels;
    use crate::test_support::{boundary_probe, initialize_python, python_is_attached};

    type Kernel = fn(&PreparedPlan, &MetricRowContext<'_>) -> Result<bool>;

    fn make_geometry(wkt: &str, frame: Space) -> PyGeometry {
        PyGeometry::with_frame(crate::io::parse_wkt(wkt).unwrap(), frame)
    }

    #[expect(
        clippy::panic_in_result_fn,
        reason = "the attachment assertion must fail the test even when the tested kernel returns an expected error"
    )]
    fn predicate(
        py: Python<'_>,
        geometry: &PyGeometry,
        op: Operation,
        kernel: Kernel,
        expected_attached: bool,
    ) -> PyResult<bool> {
        let attached = AtomicBool::new(!expected_attached);
        let result = unary_scalar(py, geometry, op, None, |plan, ctx| {
            attached.store(python_is_attached(), Ordering::Relaxed);
            kernel(plan, ctx)
        });
        assert_eq!(attached.load(Ordering::Relaxed), expected_attached);
        result
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute CPython FFI")]
    fn structural_and_endpoint_predicates_use_attached_kernels() {
        initialize_python();
        Python::attach(|py| {
            for (wkt, op, kernel, expected) in [
                (
                    "LINESTRING (0 0, 1 1, 0 0)",
                    Operation::IsClosed,
                    kernels::unary_is_closed as Kernel,
                    true,
                ),
                (
                    "GEOMETRYCOLLECTION (LINESTRING (0 0, 1 1))",
                    Operation::IsCcw,
                    kernels::unary_is_ccw as Kernel,
                    false,
                ),
                (
                    "MULTIPOINT ((1 2), (3 4))",
                    Operation::IsConvex,
                    kernels::unary_is_convex as Kernel,
                    false,
                ),
                (
                    "LINESTRING (0 0, 1 1)",
                    Operation::IsRing,
                    kernels::unary_is_ring as Kernel,
                    false,
                ),
                (
                    "POINT (1 2)",
                    Operation::IsValid,
                    kernels::unary_is_valid as Kernel,
                    true,
                ),
            ] {
                let geometry = make_geometry(wkt, Space::default());
                assert_eq!(
                    predicate(py, &geometry, op, kernel, true).unwrap(),
                    expected,
                    "{wkt}"
                );
            }
        });
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute CPython FFI")]
    fn cartesian_validity_and_simplicity_detach_cold_but_not_cached_kernels() {
        initialize_python();
        Python::attach(|py| {
            for (wkt, op, kernel, expected) in [
                (
                    "POLYGON ((0 0, 2 0, 2 2, 0 0))",
                    Operation::IsValid,
                    kernels::unary_is_valid as Kernel,
                    true,
                ),
                (
                    "POLYGON ((0 0, 2 2, 2 0, 0 2, 0 0))",
                    Operation::IsValid,
                    kernels::unary_is_valid as Kernel,
                    false,
                ),
                (
                    "LINESTRING (0 0, 2 2, 0 2, 2 0)",
                    Operation::IsSimple,
                    kernels::unary_is_simple as Kernel,
                    false,
                ),
            ] {
                let geometry = make_geometry(wkt, Space::default());
                let plan = geometry.prepared_plan();
                assert_eq!(plan.existing_validity(), None);
                assert_eq!(plan.existing_simplicity(), None);
                assert_eq!(
                    predicate(py, &geometry, op, kernel, false).unwrap(),
                    expected
                );
                assert_eq!(
                    predicate(py, &geometry, op, kernel, true).unwrap(),
                    expected
                );
            }
        });
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute CPython FFI")]
    fn geographic_admission_remains_detached_with_warm_topology() {
        initialize_python();
        Python::attach(|py| {
            let geometry = make_geometry(
                "LINESTRING (180 10, 170 20, 175 30, -180 10)",
                Space::new(
                    Frame::Crs(crs_arc_static("EPSG:4326")),
                    GeometryModel::Chart,
                )
                .unwrap(),
            );
            for _ in 0..2 {
                assert!(
                    predicate(
                        py,
                        &geometry,
                        Operation::IsRing,
                        kernels::unary_is_ring,
                        false
                    )
                    .unwrap()
                );
                assert!(
                    predicate(
                        py,
                        &geometry,
                        Operation::IsSimple,
                        kernels::unary_is_simple,
                        false
                    )
                    .unwrap()
                );
                assert!(
                    predicate(
                        py,
                        &geometry,
                        Operation::IsValid,
                        kernels::unary_is_valid,
                        false
                    )
                    .unwrap()
                );
            }
            let invalid = make_geometry(
                "LINESTRING (0 91, 1 92)",
                Space::new(
                    Frame::Crs(crs_arc_static("EPSG:4326")),
                    GeometryModel::Chart,
                )
                .unwrap(),
            );
            predicate(
                py,
                &invalid,
                Operation::IsSimple,
                kernels::unary_is_simple,
                false,
            )
            .unwrap_err();
            predicate(
                py,
                &invalid,
                Operation::IsRing,
                kernels::unary_is_ring,
                false,
            )
            .unwrap_err();
        });
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute CPython FFI")]
    fn geographic_metadata_miss_and_generation_change_share_the_native_boundary() {
        let _guard = crate::crs::RUNTIME_STATE_TEST_LOCK.lock().unwrap();
        initialize_python();
        Python::attach(|py| {
            let geometry = make_geometry(
                "POINT (1 2)",
                Space::new(
                    Frame::Crs(crs_arc_static("EPSG:4269")),
                    GeometryModel::Chart,
                )
                .unwrap(),
            );
            crate::crs::reset_runtime_config().unwrap();
            for _ in 0..2 {
                let (result, events) = boundary_probe::capture(|| {
                    predicate(
                        py,
                        &geometry,
                        Operation::IsValid,
                        kernels::unary_is_valid,
                        false,
                    )
                });
                assert!(result.unwrap());
                assert_eq!(events, [("topology domain", false)]);
                let (result, events) = boundary_probe::capture(|| {
                    predicate(
                        py,
                        &geometry,
                        Operation::IsValid,
                        kernels::unary_is_valid,
                        true,
                    )
                });
                assert!(result.unwrap());
                assert!(
                    events.is_empty(),
                    "cache hit must not repeat domain resolution: {events:?}"
                );
                crate::crs::reset_runtime_config().unwrap();
            }
        });
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute CPython FFI")]
    fn cached_geographic_metadata_preserves_the_explicit_model() {
        let _guard = crate::crs::RUNTIME_STATE_TEST_LOCK.lock().unwrap();
        initialize_python();
        Python::attach(|py| {
            let reference = Frame::Crs(crs_arc_static("EPSG:4269"));
            // These constructors also establish the real non-WGS84 metadata
            // cache; every value still retains its own model.
            let chart = Space::new(reference.clone(), GeometryModel::Chart).unwrap();
            let spherical = Space::new(reference.clone(), GeometryModel::Spherical).unwrap();
            let planar = Space::planar(reference);
            for (space, model, expected_valid) in [
                (planar, GeometryModel::Planar, true),
                (chart, GeometryModel::Chart, false),
                (spherical, GeometryModel::Spherical, false),
            ] {
                let geometry = make_geometry("POINT (0 91)", space);
                let model_matches = AtomicBool::new(false);
                let attached = AtomicBool::new(false);
                let (result, events) = boundary_probe::capture(|| {
                    unary_scalar(py, &geometry, Operation::IsValid, None, |plan, ctx| {
                        attached.store(python_is_attached(), Ordering::Relaxed);
                        model_matches.store(
                            matches!(
                                (model, ctx.domain),
                                (GeometryModel::Planar, TopologyDomain::Cartesian)
                                    | (GeometryModel::Chart, TopologyDomain::Chart(_))
                                    | (GeometryModel::Spherical, TopologyDomain::Spherical(_))
                            ),
                            Ordering::Relaxed,
                        );
                        kernels::unary_is_valid(plan, ctx)
                    })
                });
                assert_eq!(result.unwrap(), expected_valid, "{model:?}");
                assert!(model_matches.load(Ordering::Relaxed), "{model:?}");
                assert!(attached.load(Ordering::Relaxed), "{model:?}");
                assert!(events.is_empty(), "warm metadata needs no new resolution");
            }
        });
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute CPython FFI")]
    fn projected_planar_point_keeps_its_coordinate_plane_domain() {
        initialize_python();
        Python::attach(|py| {
            let geometry = make_geometry(
                "POINT (1 2)",
                Space::planar(Frame::Crs(crs_arc_static("EPSG:3857"))),
            );
            for _ in 0..2 {
                let planar = AtomicBool::new(false);
                let valid = unary_scalar(py, &geometry, Operation::IsValid, None, |plan, ctx| {
                    planar.store(
                        matches!(ctx.domain, TopologyDomain::Cartesian),
                        Ordering::Relaxed,
                    );
                    kernels::unary_is_valid(plan, ctx)
                })
                .unwrap();
                assert!(valid);
                assert!(planar.load(Ordering::Relaxed));
            }
        });
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute CPython FFI")]
    fn invalid_context_precedes_even_a_constant_predicate_kernel() {
        initialize_python();
        Python::attach(|py| {
            let geometry = make_geometry(
                "POINT (1 2)",
                Space::planar(Frame::Crs("EPSG:not-a-code".into())),
            );
            let called = AtomicBool::new(false);
            let result = unary_scalar(py, &geometry, Operation::IsCcw, None, |plan, ctx| {
                called.store(true, Ordering::Relaxed);
                kernels::unary_is_ccw(plan, ctx)
            });
            result.unwrap_err();
            assert!(!called.load(Ordering::Relaxed));
        });
    }
}

#[cfg(test)]
mod shape_streaming_tests {
    use super::*;
    use crate::array::LogicalRow;
    use crate::geometry::storage::{GeometryArrayStorage, PackedStorage, ValidityMask};

    fn nullable_measured_lines() -> PyGeometryArray {
        let present = PyGeometryArray::from_shapes(
            vec![
                crate::io::parse_wkt("LINESTRING M (0 0 10, 1 0 20, 2 0 30)")
                    .expect("first measured line"),
                crate::io::parse_wkt("LINESTRING M (3 0 40, 4 0 50, 5 0 60)")
                    .expect("second measured line"),
            ],
            Space::default(),
        )
        .expect("homogeneous lines pack");
        PyGeometryArray::scatter_present_rows(
            &present,
            ValidityMask::from_vec(3, vec![false, true, false]).expect("mask"),
        )
        .expect("nullable lines admit")
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute CPython FFI")]
    fn unary_shape_stream_keeps_nullable_measured_lines_packed() {
        crate::test_support::initialize_python();
        Python::attach(|py| {
            let array = nullable_measured_lines();
            let output =
                unary_array_shapes(py, &array, Operation::Translate, None, None, |plan, _| {
                    Ok(plan.shape().clone())
                })
                .expect("unary shape stream");

            let GeometryArrayStorage::Packed(PackedStorage::Lines {
                coords, offsets, ..
            }) = output.storage()
            else {
                panic!("homogeneous nullable lines stay packed");
            };
            assert_eq!(coords.ms(), Some(&[10.0, 20.0, 30.0, 40.0, 50.0, 60.0][..]));
            assert_eq!(offsets.as_slice(), &[0, 3, 3, 6]);
            assert!(output.is_row_missing(1));
        });
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute CPython FFI")]
    fn unary_linref_stream_keeps_nullable_measured_lines_packed() {
        crate::test_support::initialize_python();
        Python::attach(|py| {
            let array = nullable_measured_lines();
            let output = unary_array_linref_with_model(
                py,
                &array,
                &crate::crs::MetricModel::COORDINATE,
                |plan, _| Ok(plan.shape().clone()),
            )
            .expect("linear-reference shape stream");

            let GeometryArrayStorage::Packed(PackedStorage::Lines {
                coords, offsets, ..
            }) = output.storage()
            else {
                panic!("homogeneous nullable linear-reference lines stay packed");
            };
            assert_eq!(coords.ms(), Some(&[10.0, 20.0, 30.0, 40.0, 50.0, 60.0][..]));
            assert_eq!(offsets.as_slice(), &[0, 3, 3, 6]);
            assert!(output.is_row_missing(1));
        });
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute CPython FFI")]
    fn budgeted_shape_stream_keeps_nullable_points_packed() {
        crate::test_support::initialize_python();
        Python::attach(|py| {
            let present = PyGeometryArray::from_shapes(
                vec![
                    Shape::Point(crate::geometry::Point::new_raw_xy(1.0, 2.0)),
                    Shape::Point(crate::geometry::Point::new_raw_xy(3.0, 4.0)),
                ],
                Space::default(),
            )
            .expect("homogeneous points pack");
            let array = PyGeometryArray::scatter_present_rows(
                &present,
                ValidityMask::from_vec(3, vec![false, true, false]).expect("mask"),
            )
            .expect("nullable points admit");
            let output = unary_array_shapes_budgeted(
                py,
                &array,
                Operation::Translate,
                None,
                crate::crs::MetricSelection::Default,
                "test expansion",
                |plan, _, _| Ok(plan.shape().clone()),
            )
            .expect("budgeted shape stream");

            let GeometryArrayStorage::Packed(PackedStorage::Points { coords, .. }) =
                output.storage()
            else {
                panic!("homogeneous nullable points stay packed");
            };
            assert_eq!(coords.xs(), [1.0, 3.0]);
            assert_eq!(coords.ys(), [2.0, 4.0]);
            assert!(output.is_row_missing(1));
        });
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute CPython FFI")]
    fn unary_shape_stream_preserves_present_typed_empty_results() {
        crate::test_support::initialize_python();
        Python::attach(|py| {
            let present = PyGeometryArray::from_shapes(
                vec![
                    Shape::Point(crate::geometry::Point::new_raw_xy(1.0, 2.0)),
                    Shape::Point(crate::geometry::Point::new_raw_xy(3.0, 4.0)),
                ],
                Space::default(),
            )
            .expect("homogeneous points pack");
            let array = PyGeometryArray::scatter_present_rows(
                &present,
                ValidityMask::from_vec(3, vec![false, true, false]).expect("mask"),
            )
            .expect("nullable points admit");
            let empty = Shape::typed_empty(
                crate::geometry::GeometryKind::Polygon,
                crate::geometry::CoordinateAxes::XY,
            );
            let output =
                unary_array_shapes(py, &array, Operation::Translate, None, None, |_, _| {
                    Ok(empty.clone())
                })
                .expect("typed-empty shape stream");

            assert!(matches!(output.storage(), GeometryArrayStorage::Mixed(_)));
            let Some(LogicalRow::Present { row, .. }) = output.logical_row(0) else {
                panic!("present empty polygon remains present");
            };
            assert_eq!(row.with_shape(Clone::clone).unwrap(), empty);
            assert!(matches!(
                output.logical_row(1),
                Some(LogicalRow::Missing { .. })
            ));
        });
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute CPython FFI")]
    fn unary_shape_stream_reports_first_error_with_logical_row() {
        crate::test_support::initialize_python();
        Python::attach(|py| {
            let present = PyGeometryArray::from_shapes(
                vec![
                    Shape::Point(crate::geometry::Point::new_raw_xy(1.0, 2.0)),
                    crate::io::parse_wkt("LINESTRING (0 0, 1 1)").expect("first line"),
                    crate::io::parse_wkt("LINESTRING (2 2, 3 3)").expect("second line"),
                ],
                Space::default(),
            )
            .expect("mixed geometries admit");
            let array = PyGeometryArray::scatter_present_rows(
                &present,
                ValidityMask::from_vec(4, vec![false, true, false, false]).expect("mask"),
            )
            .expect("nullable mixed geometries admit");
            let error =
                unary_array_shapes(py, &array, Operation::Translate, None, None, |plan, _| {
                    match plan.shape() {
                        Shape::LineString(_) => Err(crate::geometry::GeometryErrorKind::message(
                            "row kernel failure",
                        )),
                        Shape::Point(_)
                        | Shape::MultiPoint(_)
                        | Shape::MultiLineString(_)
                        | Shape::Polygon(_)
                        | Shape::MultiPolygon(_)
                        | Shape::GeometryCollection(_)
                        | Shape::Empty(..) => Ok(plan.shape().clone()),
                        Shape::Extended(_) => {
                            unreachable!("test fixtures hold simple features only")
                        },
                    }
                })
                .expect_err("the first row error is propagated");
            let notes = error
                .value(py)
                .getattr("__notes__")
                .expect("row error note")
                .extract::<Vec<String>>()
                .expect("row error notes are strings");

            assert_eq!(notes, ["while processing array element 2"]);
        });
    }
}
