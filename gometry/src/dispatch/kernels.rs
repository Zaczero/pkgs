//! Model-aware geometry kernels shared by scalar and array dispatch.

use std::sync::Arc;

use crate::broadcast::{degrade_linref_linestring, degrade_linref_point};
use crate::crs::local::SolvedCircle;
use crate::crs::{ResolvedMetric, metric_interpolate_m};
use crate::dispatch::MetricOp;
use crate::dispatch::metric::{GeodesicBinaryRow, LinearReferenceRow, MetricRowContext};
use crate::error::Result;
use crate::geometry::circular_arc::{self, Linearization};
use crate::geometry::constructive::PlanarGrid;
use crate::geometry::constructive::metric_disk::{DiskPolicy, DiskRadius, physical_sphere_covers};
use crate::geometry::publication::{
    GeometryOutput, finish_geographic_line, geographic_line_pending_row,
};
use crate::geometry::space::{GeometryModel, ReinterpretationAdmission};
use crate::geometry::{
    Bounds, BufferCapStyle, BufferJoinStyle, BufferSide, Dimension, GeometryKind, MeasureRange,
    OffsetMode, OriginSpec, Point, PreparedPlan, Shape, SimplifyMethod, SmoothMethod, Strictness,
    TopologyDomain, same_topological_coordinate,
};
use crate::numeric::Positive;
use crate::py::circles::CircleOutput;
use crate::{
    F64Param, line_interpolate_shape, line_interpolate_shape_m, line_substring_shape,
    line_substring_shape_m, metric_minimum_clearance, metric_minimum_clearance_line,
};

fn scale_length(value: f64, to_metre: f64) -> f64 {
    value * to_metre
}

fn scale_area(value: f64, to_metre: f64) -> f64 {
    value * to_metre * to_metre
}

fn publish_planar_geographic_edges_with_context(
    output: Shape,
    model: &crate::crs::MetricModel,
    ctx: &MetricRowContext<'_>,
    operation: &'static str,
) -> Result<Shape> {
    match (model, ctx.domain) {
        (crate::crs::MetricModel::Planar { .. }, TopologyDomain::Chart(frame)) => {
            let metric_access = || {
                ctx.metric
                    .source_chart_metric(ctx.frame.crs_str())?
                    .ok_or_else(|| {
                        crate::crs::CrsError::invalid(
                            "geographic computed-edge source ordinates require the operation's CRS metric",
                        )
                    })
            };
            let source_context =
                crate::geometry::SourceArcContext::new(ctx.domain, Some(&metric_access));
            crate::geometry::publish_raw_computed_shape_with_context(
                &output,
                frame,
                operation,
                &source_context,
            )
        },
        _ => Ok(output),
    }
}

fn publish_planar_geographic_edges_budgeted_with_context(
    output: Shape,
    model: &crate::crs::MetricModel,
    ctx: &MetricRowContext<'_>,
    budget: &mut crate::geometry::ExpansionBudget,
) -> Result<Shape> {
    match (model, ctx.domain) {
        (crate::crs::MetricModel::Planar { .. }, TopologyDomain::Chart(frame)) => {
            let metric_access = || {
                ctx.metric
                    .source_chart_metric(ctx.frame.crs_str())?
                    .ok_or_else(|| {
                        crate::crs::CrsError::invalid(
                            "geographic computed-edge source ordinates require the operation's CRS metric",
                        )
                    })
            };
            crate::geometry::publish_raw_computed_shape_with_budget_and_context(
                &output,
                frame,
                &crate::geometry::SourceArcContext::new(ctx.domain, Some(&metric_access)),
                budget,
            )
        },
        _ => Ok(output),
    }
}

/// Centroid kernel shared by the spine-routed free function.
pub(crate) fn unary_centroid(data: &PreparedPlan, ctx: &MetricRowContext<'_>) -> Result<Shape> {
    match ctx.metric.require_resolved(MetricOp::Centroid)? {
        ResolvedMetric::Geodesic(metric) => {
            if let Some(kind) = data.shape().extended_kind() {
                return Err(crate::geometry::GeometryErrorKind::curve_geodesic(
                    "centroid", kind,
                ));
            }
            crate::crs::physical_centroid(metric, data.shape(), ctx.domain)
        },
        ResolvedMetric::Planar { .. } => data.shape().centroid(),
    }
}

/// Envelope kernel shared by scalar and array public surfaces.
pub(crate) fn unary_envelope(
    data: &PreparedPlan,
    ctx: &MetricRowContext<'_>,
    tolerance: Option<&F64Param>,
) -> Result<Shape> {
    let shape = data.shape();
    if shape.has_full_polygon() {
        return Ok(Shape::Polygon(crate::geometry::Polygon::full()));
    }
    match ctx.domain {
        TopologyDomain::Chart(frame) => {
            crate::geographic::GeographicSupportEnvelope::try_from_shape_with_bounds(
                frame,
                shape,
                data.bounds(),
            )
            .map_err(crate::error::Error::from)?
            .into_shape(frame)
        },
        TopologyDomain::Spherical(frame) => {
            let metric = ctx.metric.geographic_chart_metric()?.ok_or_else(|| {
                crate::crs::CrsError::invalid(
                    "spherical envelope tolerance requires the CRS metric",
                )
            })?;
            let Some(bounds) = crate::geometry::spherical_shape_bounds(shape, frame)? else {
                return Ok(Shape::empty_polygon());
            };
            let radius_bound = metric.maximum_principal_radius();
            let requested = tolerance.map(|value| value.get(ctx.lane.row()));
            let tolerance = crate::geometry::spherical_rectangle_tolerance(
                bounds,
                frame,
                radius_bound,
                requested,
            );
            if !tolerance.is_finite() {
                return Err(crate::geometry::GeometryErrorKind::message(
                    "spherical envelope tolerance overflows the geographic distance scale",
                ));
            }
            crate::NonNegative::try_new("tolerance", tolerance)?;
            let mut budget = crate::geometry::ExpansionBudget::new("envelope", "tolerance");
            if same_topological_coordinate(bounds.miny(), bounds.maxy()) {
                return crate::geometry::spherical_parallel_point_set(
                    frame,
                    bounds,
                    shape,
                    tolerance,
                    radius_bound,
                    &mut budget,
                );
            }
            let half = frame.longitude().half_period();
            let full_longitude = same_topological_coordinate(bounds.minx(), -half)
                && same_topological_coordinate(bounds.maxx(), half);
            if !full_longitude && same_topological_coordinate(bounds.minx(), bounds.maxx()) {
                return spherical_meridian_envelope(bounds, frame, &mut budget);
            }
            crate::geometry::spherical_rectangle(
                bounds,
                frame,
                tolerance,
                radius_bound,
                &mut budget,
                |point| crate::geometry::spherical_site(frame, point).map(|site| site.ray),
            )
        },
        TopologyDomain::Cartesian => {
            let output = data.bounds().map_or_else(
                || Ok(Shape::empty_polygon()),
                crate::geometry::bounds_to_shape,
            )?;
            Ok(output)
        },
    }
}

/// Retain a degenerate meridian as linework, disambiguating its antipodal
/// endpoint case with the required equatorial waypoint.
fn spherical_meridian_envelope(
    bounds: Bounds,
    frame: crate::geographic::GeographicFrame,
    budget: &mut crate::geometry::ExpansionBudget,
) -> Result<Shape> {
    let south_pole = frame.native_latitude_pole(crate::geographic::GeodeticPole::South);
    let north_pole = frame.native_latitude_pole(crate::geographic::GeodeticPole::North);
    let (south_y, north_y) = if frame.latitude_orientation_sign() > 0.0 {
        (bounds.miny(), bounds.maxy())
    } else {
        (bounds.maxy(), bounds.miny())
    };
    if !same_topological_coordinate(south_y, south_pole)
        || !same_topological_coordinate(north_y, north_pole)
    {
        return crate::geometry::bounds_to_shape(bounds);
    }

    let points = [
        Point::new_raw_xy(bounds.minx(), bounds.miny()),
        Point::new_raw_xy(bounds.minx(), 0.0),
        Point::new_raw_xy(bounds.minx(), bounds.maxy()),
    ];
    budget.add(1)?;
    let coords = crate::geometry::CoordSeq::try_from_points(&points)?;
    Ok(Shape::LineString(crate::geometry::LineSeq::try_new(
        coords,
    )?))
}

/// Convex-hull kernel shared by the spine-routed free function.
pub(crate) fn unary_convex_hull(data: &PreparedPlan, ctx: &MetricRowContext<'_>) -> Result<Shape> {
    convex_hull_shape(data, ctx)
}

pub(crate) fn unary_convex_hull_array(
    data: &PreparedPlan,
    ctx: &MetricRowContext<'_>,
) -> Result<GeometryOutput> {
    Ok(GeometryOutput::Shape(convex_hull_shape(data, ctx)?))
}

fn convex_hull_shape(data: &PreparedPlan, ctx: &MetricRowContext<'_>) -> Result<Shape> {
    let shape = data.shape();
    match ctx.domain {
        TopologyDomain::Cartesian => shape.convex_hull(),
        TopologyDomain::Chart(_) => unreachable!("Chart hull admission is rejected"),
        TopologyDomain::Spherical(frame) => {
            ctx.with_source_arc_capture_for_axes(shape.axes(), |source_capture| {
                let fallback = crate::geometry::SourceArcContext::new(ctx.domain, None);
                let context = source_capture.context().unwrap_or(&fallback);
                crate::geometry::spherical_hull(shape, frame, context, shape.axes())
            })
        },
    }
}

pub(crate) fn simplify_chart_tolerance(metric: &crate::crs::ResolvedMetric, tolerance: f64) -> f64 {
    match metric {
        crate::crs::ResolvedMetric::Planar { to_metre } => tolerance / to_metre.get(),
        crate::crs::ResolvedMetric::Geodesic(metric) => {
            // The maximum principal radius is a/(1-f) for oblate ellipsoids,
            // and a*(1-f)^2 for prolate ellipsoids. Combined with the larger
            // angular-axis factor this bounds chart-curve lengths globally.
            let angular = metric
                .frame
                .longitude()
                .radians_per_unit()
                .max(metric.frame.latitude_radians_per_unit());
            geographic_simplify_chart_tolerance(
                tolerance,
                metric.geodesic.a,
                metric.geodesic.f,
                angular,
            )
        },
    }
}

fn geographic_simplify_chart_tolerance(
    tolerance: f64,
    semi_major: f64,
    flattening: f64,
    angular: f64,
) -> f64 {
    use crate::geometry::interval::Interval;
    let ratio = Interval::exact(1.0).sub(Interval::exact(flattening));
    let radius_ratio = Interval::exact(1.0)
        .div(ratio)
        .upper()
        .max(ratio.mul(ratio).upper());
    // Interval division widens indeterminate products instead of emitting NaN
    // endpoints; clamping its lower bound keeps zero as the conservative limit.
    Interval::exact(tolerance)
        .div(Interval::exact(semi_major))
        .div(Interval::exact(radius_ratio))
        .div(Interval::exact(angular.next_up()))
        .lower()
        .clamp(0.0, f64::MAX)
}

#[test]
fn prolate_simplify_scale_bounds_equatorial_meridional_radius() {
    let tolerance = geographic_simplify_chart_tolerance(1.0, 1.0, -0.01, 1.0);
    let expected = 1.0_f64 / 1.0201;
    assert!(tolerance <= expected.next_up());
    assert!((tolerance - expected).abs() < 1e-14);
}

/// Simplify kernel shared by the scalar and per-row array spine.
pub(crate) fn unary_simplify(
    data: &PreparedPlan,
    ctx: &MetricRowContext<'_>,
    tolerance: &F64Param,
    method: SimplifyMethod,
    preserve_topology: bool,
) -> Result<Shape> {
    let metric = ctx.metric.require_resolved(MetricOp::Simplify)?;
    if let ResolvedMetric::Geodesic(metric) = metric {
        crate::crs::ensure_geographic_domain_in_frame(metric.frame, data.shape())?;
    }
    let input = tolerance.get(ctx.lane.row());
    let chart_frame = match ctx.domain {
        crate::geometry::TopologyDomain::Spherical(frame) => {
            let ResolvedMetric::Geodesic(metric) = metric else {
                return Err(crate::crs::CrsError::message(
                    "spherical simplification requires a geographic measuring surface",
                ));
            };
            return data.shape().simplify_spherical(
                frame,
                metric,
                input,
                method,
                preserve_topology,
            );
        },
        crate::geometry::TopologyDomain::Chart(frame) => Some(frame),
        crate::geometry::TopologyDomain::Cartesian => None,
    };
    if let (ResolvedMetric::Geodesic(metric), SimplifyMethod::Vw) = (metric, method) {
        return data
            .shape()
            .simplify_vw_physical(metric, input, preserve_topology, chart_frame);
    }
    let tolerance = simplify_chart_tolerance(metric, input);
    if let ResolvedMetric::Planar { to_metre } = metric
        && to_metre.get().to_bits() != 1.0_f64.to_bits()
        && input != 0.0
        && input.is_finite()
        && !tolerance.is_normal()
    {
        return data
            .shape()
            .simplify_scaled(input, to_metre.get(), method, preserve_topology);
    }
    match (chart_frame, method) {
        (Some(frame), SimplifyMethod::Vw) => {
            data.shape()
                .simplify_vw_geographic(tolerance, preserve_topology, frame)
        },
        (Some(frame), SimplifyMethod::Dp) => {
            data.shape()
                .simplify_dp_geographic(tolerance, preserve_topology, frame)
        },
        (None, SimplifyMethod::Vw) => data.shape().simplify_vw(tolerance, preserve_topology),
        (None, SimplifyMethod::Dp) => data.shape().simplify_dp(tolerance, preserve_topology),
    }
}

/// Buffer kernel shared by the spine-routed free function.
pub(crate) fn unary_buffer(
    data: &PreparedPlan,
    ctx: &MetricRowContext<'_>,
    distance: &F64Param,
    cap_style: BufferCapStyle,
    join_style: BufferJoinStyle,
    tolerance: Option<f64>,
    miter_limit: Positive,
    side: BufferSide,
) -> Result<Shape> {
    let mut budget = crate::geometry::ExpansionBudget::new("buffer", "tolerance");
    unary_buffer_budgeted(
        data,
        ctx,
        distance,
        cap_style,
        join_style,
        tolerance,
        miter_limit,
        side,
        &mut budget,
    )
}

pub(crate) fn unary_buffer_budgeted(
    data: &PreparedPlan,
    ctx: &MetricRowContext<'_>,
    distance: &F64Param,
    cap_style: BufferCapStyle,
    join_style: BufferJoinStyle,
    tolerance: Option<f64>,
    miter_limit: Positive,
    side: BufferSide,
    budget: &mut crate::geometry::ExpansionBudget,
) -> Result<Shape> {
    let distance = distance.get(ctx.lane.row());
    let resolved = ctx.metric.require_resolved(MetricOp::Buffer)?;
    if matches!(resolved, ResolvedMetric::Planar { .. })
        && !matches!(ctx.frame.model(), GeometryModel::Planar)
    {
        return Err(crate::geometry::GeometryErrorKind::message(
            "Cartesian buffering requires Planar Space; use to_space() first",
        ));
    }
    if side != BufferSide::Both && distance < 0.0 {
        return Err(crate::geometry::GeometryErrorKind::NegativeSidedBufferDistance.into());
    }
    if matches!(side, BufferSide::Both)
        && let Shape::Point(center) = data.shape()
    {
        use crate::geometry::constructive::metric_disk::{
            DiskAccuracy, realize_metric_disk_from_distance,
        };

        if let ResolvedMetric::Geodesic(metric) = resolved {
            crate::crs::ensure_geographic_domain_in_frame(metric.frame, data.shape())?;
        }
        if distance <= 0.0 {
            return Ok(Shape::empty_polygon());
        }
        return realize_metric_disk_from_distance(
            *center,
            distance,
            resolved,
            ctx.frame,
            DiskAccuracy::new(tolerance, false)?,
            DiskPolicy::Inscribed,
            budget,
        );
    }
    if same_topological_coordinate(distance, 0.0) {
        return match side {
            BufferSide::Both if ctx.domain != crate::geometry::TopologyDomain::Cartesian => {
                crate::geometry::zero_buffer_in_domain(data.shape(), ctx.domain)
            },
            BufferSide::Both => data.shape().buffer_with_style_budgeted(
                distance,
                cap_style,
                join_style,
                tolerance,
                miter_limit,
                budget,
            ),
            BufferSide::Left | BufferSide::Right => data.shape().buffer_sided_budgeted(
                distance,
                side,
                join_style,
                tolerance,
                miter_limit,
                budget,
            ),
        };
    }
    let model = ctx.metric.require_model(MetricOp::Buffer)?;
    if matches!(side, BufferSide::Both) && data.shape().has_full_polygon() {
        return Ok(Shape::Polygon(crate::geometry::Polygon::full()));
    }
    if matches!(side, BufferSide::Both)
        && distance < 0.0
        && !crate::geometry::buffer_has_areal_component(data.shape())
    {
        return Ok(Shape::empty_polygon());
    }
    if matches!(side, BufferSide::Both)
        && distance > 0.0
        && let ResolvedMetric::Geodesic(metric) = ctx.metric.require_resolved(MetricOp::Buffer)?
        && let Some(radius) = metric.spherical_radius()
        && physical_sphere_covers(distance, radius.get())?
    {
        let source = data.shape();
        let nonempty = if source.is_empty() {
            false
        } else if matches!(
            source,
            Shape::Point(_)
                | Shape::MultiPoint(_)
                | Shape::LineString(_)
                | Shape::MultiLineString(_)
        ) {
            if let TopologyDomain::Spherical(frame) = ctx.domain {
                ReinterpretationAdmission::Spherical(frame).row(source.into())?;
            } else {
                crate::crs::ensure_geographic_domain_in_frame(metric.frame, source)?;
            }
            true
        } else {
            crate::geometry::buffer_source_nonempty(source, ctx.domain, budget)?
        };
        if !nonempty {
            return Ok(Shape::empty_polygon());
        }
        if matches!(ctx.domain, TopologyDomain::Cartesian) {
            return Err(crate::geometry::GeometryErrorKind::message(
                "a full geographic buffer cannot be represented in Planar Space; \
                     use to_space() to choose Chart or Spherical Space",
            ));
        }
        return Ok(Shape::Polygon(crate::geometry::Polygon::full()));
    }
    if matches!(side, BufferSide::Both)
        && distance.is_finite()
        && distance < 0.0
        && let crate::crs::MetricModel::Planar { to_metre } = model
        && (distance / to_metre.get()).is_infinite()
    {
        // A finite-coordinate polygon's inradius cannot exceed f64::MAX.
        // This native erosion magnitude is strictly larger.
        return Ok(Shape::empty_polygon());
    }
    if let Some(output) = crate::geometry::geographic_buffer(
        data.shape(),
        resolved,
        ctx.frame,
        crate::geometry::GeographicBufferOptions {
            distance,
            cap: cap_style,
            join: join_style,
            miter_limit: *miter_limit,
            side,
            tolerance,
        },
        budget,
    )? {
        return Ok(output);
    }
    let crate::crs::MetricModel::Planar { to_metre } = model else {
        return Err(crate::error::ErrorKind::IntegrationIncomplete {
            component: "physical buffer",
            missing: "complete selected-source normal, style and disk construction".into(),
        }
        .into());
    };
    let tolerance = constructive_plane_tolerance(model, tolerance)?;
    let distance = distance / to_metre.get();
    let output = match side {
        BufferSide::Both => data.shape().buffer_with_style_budgeted(
            distance,
            cap_style,
            join_style,
            tolerance,
            miter_limit,
            budget,
        ),
        BufferSide::Left | BufferSide::Right => data.shape().buffer_sided_budgeted(
            distance,
            side,
            join_style,
            tolerance,
            miter_limit,
            budget,
        ),
    }?;
    publish_planar_geographic_edges_budgeted_with_context(output, model, ctx, budget)
}

/// Offset-curve kernel shared by the spine-routed free function.
pub(crate) fn unary_offset_curve(
    data: &PreparedPlan,
    ctx: &MetricRowContext<'_>,
    distance: &F64Param,
    join_style: BufferJoinStyle,
    tolerance: Option<f64>,
    miter_limit: Positive,
    mode: OffsetMode,
) -> Result<Shape> {
    let mut budget = crate::geometry::ExpansionBudget::new("offset_curve", "tolerance");
    unary_offset_curve_budgeted(
        data,
        ctx,
        distance,
        join_style,
        tolerance,
        miter_limit,
        mode,
        &mut budget,
    )
}

pub(crate) fn unary_offset_curve_budgeted(
    data: &PreparedPlan,
    ctx: &MetricRowContext<'_>,
    distance: &F64Param,
    join_style: BufferJoinStyle,
    tolerance: Option<f64>,
    miter_limit: Positive,
    mode: OffsetMode,
    budget: &mut crate::geometry::ExpansionBudget,
) -> Result<Shape> {
    let distance = distance.get(ctx.lane.row());
    if same_topological_coordinate(distance, 0.0) {
        return data.shape().offset_curve_budgeted(
            distance,
            join_style,
            tolerance,
            miter_limit,
            mode,
            budget,
        );
    }
    let model = ctx.metric.require_model(MetricOp::OffsetCurve)?;
    let resolved = ctx.metric.require_resolved(MetricOp::OffsetCurve)?;
    if let ResolvedMetric::Geodesic(metric) = resolved {
        let mut offset = |source_context: &crate::geometry::SourceArcContext<
            '_,
            '_,
            crate::crs::GeodesicMetric,
        >| {
            if matches!(mode, OffsetMode::Clean)
                && let Some(output) = crate::geometry::geographic_clean_offset(
                    data.shape(),
                    resolved,
                    ctx.frame,
                    crate::geometry::GeographicOffsetOptions {
                        distance,
                        join: join_style,
                        miter_limit: *miter_limit,
                        tolerance,
                    },
                    source_context,
                    budget,
                )?
            {
                return Ok(Some(output));
            }
            if matches!(mode, OffsetMode::Raw) {
                // Raw owns both its direct two-record path and its shared
                // original-carrier walk, including a complete-row decline.
                return crate::geometry::geographic_raw_offset(
                    data.shape(),
                    resolved,
                    ctx.frame,
                    crate::geometry::GeographicOffsetOptions {
                        distance,
                        join: join_style,
                        miter_limit: *miter_limit,
                        tolerance,
                    },
                    source_context,
                    budget,
                );
            }
            crate::geometry::normal_edge_offset(
                data.shape(),
                metric,
                distance,
                tolerance,
                mode,
                source_context,
                budget,
            )
        };
        let output = if data.shape().axes() == crate::geometry::CoordinateAxes::XY {
            offset(&crate::geometry::SourceArcContext::new(ctx.domain, None))?
        } else {
            ctx.with_source_arc_context(offset)?
        };
        if let Some(output) = output {
            return Ok(output);
        }
    }
    let crate::crs::MetricModel::Planar { to_metre } = model else {
        return Err(crate::error::ErrorKind::IntegrationIncomplete {
            component: "physical offset",
            missing: "complete selected-source normal and carried-style walks".into(),
        }
        .into());
    };
    let tolerance = constructive_plane_tolerance(model, tolerance)?;
    let output = data.shape().offset_curve_budgeted(
        distance / to_metre.get(),
        join_style,
        tolerance,
        miter_limit,
        mode,
        budget,
    )?;
    publish_planar_geographic_edges_budgeted_with_context(output, model, ctx, budget)
}

/// Convert an admitted positional tolerance to the native construction plane.
/// Geographic construction uses metres; a plane uses its active unit factor.
fn constructive_plane_tolerance(
    model: &crate::crs::MetricModel,
    tolerance: Option<f64>,
) -> Result<Option<f64>> {
    let crate::crs::MetricModel::Planar { to_metre } = model else {
        return Ok(tolerance);
    };
    tolerance
        .map(|value| {
            Ok(DiskRadius::from_parts(value, 0)?
                .quotient(to_metre.get())?
                .scaled(1.0)
                .min(f64::MAX))
        })
        .transpose()
}

/// Point-on-surface kernel shared by the spine-routed free function.
pub(crate) fn unary_point_on_surface(
    data: &PreparedPlan,
    ctx: &MetricRowContext<'_>,
) -> Result<Shape> {
    crate::geometry::point_on_surface_in_domain(data.shape(), ctx.domain)
}

/// Concave-hull kernel shared by the spine-routed free function.
pub(crate) fn unary_concave_hull(
    data: &PreparedPlan,
    ctx: &MetricRowContext<'_>,
    concavity: &F64Param,
    length_threshold: &F64Param,
    allow_holes: bool,
) -> Result<Shape> {
    let model = ctx.metric.require_model(MetricOp::ConcaveHull)?;
    let concavity = concavity.get(ctx.lane.row());
    let geodesic = ctx.metric.geographic_chart_metric()?;
    let unit_geodesic = if matches!(ctx.domain, TopologyDomain::Chart(_)) {
        None
    } else {
        ctx.metric.unit_geographic_chart_metric()?
    };
    let length_threshold = length_threshold.get(ctx.lane.row());
    let shape = data.shape();
    if !matches!(ctx.domain, TopologyDomain::Chart(_))
        && let Some(geodesic) = geodesic
    {
        crate::crs::ensure_geographic_domain_in_frame(geodesic.frame, shape)?;
    }
    let output = if shape.axes().has_z() || shape.axes().has_m() {
        ctx.with_source_arc_context(|source_context| {
            crate::geometry::source_concave_hull(
                model,
                ctx.domain,
                shape,
                concavity,
                length_threshold,
                allow_holes,
                geodesic,
                unit_geodesic,
                source_context,
            )
        })?
    } else {
        let source_context = crate::geometry::SourceArcContext::new(ctx.domain, None);
        crate::geometry::source_concave_hull(
            model,
            ctx.domain,
            shape,
            concavity,
            length_threshold,
            allow_holes,
            geodesic,
            unit_geodesic,
            &source_context,
        )?
    };
    publish_planar_geographic_edges_with_context(output, model, ctx, "concave_hull")
}

/// Polylabel kernel shared by the spine-routed free function.
pub(crate) fn unary_polylabel(
    data: &PreparedPlan,
    ctx: &MetricRowContext<'_>,
    tolerance: Option<&F64Param>,
) -> Result<Shape> {
    let tolerance = tolerance.map(|value| value.get(ctx.lane.row()));
    match ctx.metric.require_resolved(MetricOp::Polylabel)? {
        crate::crs::ResolvedMetric::Planar { to_metre } => {
            data.shape().polylabel_scaled(tolerance, to_metre.get())
        },
        crate::crs::ResolvedMetric::Geodesic(metric) => {
            crate::geometry::physical_inscribed_circle(metric, ctx.domain, data.shape(), tolerance)
                .map(|solution| {
                    solution.map_or_else(Shape::empty_point, |solution| {
                        let center = match solution {
                            crate::geometry::PhysicalInscribedCircle::Finite { center, .. }
                            | crate::geometry::PhysicalInscribedCircle::Unbounded { center } => {
                                center
                            },
                        };
                        Shape::Point(center)
                    })
                })
        },
    }
}

pub(crate) fn unary_circle(
    data: &PreparedPlan,
    ctx: &MetricRowContext<'_>,
    tolerance: Option<f64>,
    inscribed: bool,
) -> Result<CircleOutput> {
    let operation = if inscribed {
        MetricOp::MaximumInscribedCircle
    } else {
        MetricOp::MinimumBoundingCircle
    };
    let policy = if inscribed {
        DiskPolicy::Inscribed
    } else {
        DiskPolicy::Enclosing
    };
    let disk = SolvedCircle::solve(
        ctx.metric.require_resolved(operation)?,
        data.shape(),
        ctx.domain,
        tolerance,
        policy,
    )?;
    Ok(CircleOutput(Some(Arc::new(disk))))
}

pub(crate) fn unary_minimum_width(data: &PreparedPlan, ctx: &MetricRowContext<'_>) -> Result<f64> {
    match ctx.metric.require_model(MetricOp::MinimumWidth)? {
        crate::crs::MetricModel::Planar { to_metre } => {
            crate::geometry::minimum_width(data.shape(), to_metre.get())
        },
        crate::crs::MetricModel::Geodesic { .. } => {
            Err(crate::geometry::GeometryErrorKind::message(
                "minimum_width requires a cartesian metric; choose metric='cartesian' for a geographic CRS",
            ))
        },
    }
}

/// Minimum-rotated-rectangle kernel shared by the spine-routed free function.
pub(crate) fn unary_minimum_rotated_rectangle(
    data: &PreparedPlan,
    _ctx: &MetricRowContext<'_>,
) -> Result<Shape> {
    data.shape().minimum_rotated_rectangle()
}

pub(crate) fn unary_minimum_rotated_rectangle_array(
    data: &PreparedPlan,
    _ctx: &MetricRowContext<'_>,
) -> Result<GeometryOutput> {
    Ok(GeometryOutput::Shape(
        data.shape().minimum_rotated_rectangle()?,
    ))
}

/// Boundary kernel shared by the spine-routed free function.
pub(crate) fn unary_boundary(data: &PreparedPlan, ctx: &MetricRowContext<'_>) -> Result<Shape> {
    let metric_access = || {
        ctx.metric.geographic_chart_metric()?.ok_or_else(|| {
            crate::crs::CrsError::invalid(
                "geographic boundary source ordinates require the operation's CRS metric",
            )
        })
    };
    crate::geometry::boundary_with_metric(
        data,
        &crate::geometry::SourceArcContext::new(ctx.domain, Some(&metric_access)),
    )
}

pub(crate) fn unary_boundary_array(
    data: &PreparedPlan,
    ctx: &MetricRowContext<'_>,
) -> Result<GeometryOutput> {
    let metric_access = || {
        ctx.metric.geographic_chart_metric()?.ok_or_else(|| {
            crate::crs::CrsError::invalid(
                "geographic boundary source ordinates require the operation's CRS metric",
            )
        })
    };
    crate::geometry::boundary_array_with_metric(
        data,
        &crate::geometry::SourceArcContext::new(ctx.domain, Some(&metric_access)),
        ctx.frame,
        ctx.lane.row(),
    )
}

/// ``is_empty`` kernel shared by the spine-routed free function.
#[expect(
    clippy::unnecessary_wraps,
    reason = "dispatch spine requires Result<bool>"
)]
pub(crate) fn unary_is_empty(data: &PreparedPlan, _ctx: &MetricRowContext<'_>) -> Result<bool> {
    Ok(data.shape().is_empty())
}

/// ``is_closed`` kernel shared by the spine-routed free function.
#[expect(
    clippy::unnecessary_wraps,
    reason = "dispatch spine requires Result<bool>"
)]
pub(crate) fn unary_is_closed(data: &PreparedPlan, ctx: &MetricRowContext<'_>) -> Result<bool> {
    Ok(crate::geometry::shape_is_closed_in_domain(
        data.shape(),
        ctx.domain,
    ))
}

/// ``is_ring`` kernel shared by the spine-routed free function.
pub(crate) fn unary_is_ring(data: &PreparedPlan, ctx: &MetricRowContext<'_>) -> Result<bool> {
    crate::geometry::is_ring_data_in_frame(data, ctx.domain)
}

/// ``is_ccw`` kernel shared by the spine-routed free function.
#[expect(
    clippy::unnecessary_wraps,
    reason = "dispatch spine requires Result<bool>"
)]
pub(crate) fn unary_is_ccw(data: &PreparedPlan, _ctx: &MetricRowContext<'_>) -> Result<bool> {
    Ok(data.shape().is_ccw())
}

/// ``is_simple`` kernel shared by the spine-routed free function.
pub(crate) fn unary_is_simple(data: &PreparedPlan, ctx: &MetricRowContext<'_>) -> Result<bool> {
    crate::geometry::is_simple_data_in_frame(data, ctx.domain)
}

/// ``is_valid`` kernel shared by the spine-routed free function.
pub(crate) fn unary_is_valid(data: &PreparedPlan, ctx: &MetricRowContext<'_>) -> Result<bool> {
    Ok(crate::geometry::validate_data_in_frame(data, ctx.domain)?.is_none())
}

/// ``is_convex`` kernel shared by the spine-routed free function.
pub(crate) fn unary_is_convex(data: &PreparedPlan, ctx: &MetricRowContext<'_>) -> Result<bool> {
    if matches!(ctx.domain, TopologyDomain::Chart(_))
        && matches!(
            data.shape(),
            Shape::Polygon(_) | Shape::Empty(GeometryKind::Polygon, _)
        )
    {
        return Err(crate::geometry::GeometryErrorKind::ModelMismatch {
            operation: "is_convex".into(),
            left: "chart",
            right: "planar or spherical",
        }
        .into());
    }
    Ok(match data.shape() {
        Shape::Empty(GeometryKind::Polygon, _) => true,
        Shape::Polygon(_) => match ctx.domain {
            TopologyDomain::Cartesian => data.shape().is_convex()?,
            TopologyDomain::Spherical(frame) => {
                crate::geometry::spherical_polygon_is_convex(data.shape(), frame)?
            },
            TopologyDomain::Chart(_) => unreachable!("Chart polygons were rejected above"),
        },
        Shape::Point(_)
        | Shape::MultiPoint(_)
        | Shape::LineString(_)
        | Shape::MultiLineString(_)
        | Shape::MultiPolygon(_)
        | Shape::GeometryCollection(_)
        | Shape::Empty(..) => false,
        crate::geometry::Shape::Extended(extended) => {
            return Err(crate::geometry::GeometryErrorKind::curve_or_surface(
                "this operation",
                extended.kind(),
            ));
        },
    })
}

/// ``crosses_antimeridian`` kernel shared by the spine-routed free function.
pub(crate) fn unary_crosses_antimeridian(
    data: &PreparedPlan,
    ctx: &MetricRowContext<'_>,
) -> Result<bool> {
    let frame = crate::geometry::antimeridian_query_frame(ctx.frame, ctx.domain)?;
    crate::geometry::represented_crosses_antimeridian(data.shape(), frame, ctx.domain)
}

/// ``node`` kernel shared by the spine-routed free function.
pub(crate) fn unary_node(data: &PreparedPlan, ctx: &MetricRowContext<'_>) -> Result<Shape> {
    let metric_access = || {
        ctx.metric.geographic_chart_metric()?.ok_or_else(|| {
            crate::crs::CrsError::invalid(
                "geographic node source ordinates require the operation's CRS metric",
            )
        })
    };
    let source_context = crate::geometry::SourceArcContext::new(ctx.domain, Some(&metric_access));
    data.shape().node_with_publication_frame(
        Strictness::Lenient,
        &source_context,
        ctx.frame.clone(),
    )
}

pub(crate) fn unary_node_array(
    data: &PreparedPlan,
    ctx: &MetricRowContext<'_>,
) -> Result<GeometryOutput> {
    let metric_access = || {
        ctx.metric.geographic_chart_metric()?.ok_or_else(|| {
            crate::crs::CrsError::invalid(
                "geographic node source ordinates require the operation's CRS metric",
            )
        })
    };
    let source_context = crate::geometry::SourceArcContext::new(ctx.domain, Some(&metric_access));
    if matches!(ctx.domain, TopologyDomain::Spherical(_)) {
        return Ok(GeometryOutput::Shape(crate::geometry::spherical_node(
            data.shape(),
            &source_context,
        )?));
    }
    if ctx.domain.is_geographic() {
        return Ok(GeometryOutput::Pending(
            crate::geometry::geographic_node_pending_row(
                data.shape(),
                &source_context,
                ctx.frame,
                ctx.lane.row(),
            )?,
        ));
    }
    Ok(GeometryOutput::Shape(
        data.shape().node_with_publication_frame(
            Strictness::Lenient,
            &source_context,
            ctx.frame.clone(),
        )?,
    ))
}

/// Build-area kernel shared by the scalar and array unary method spine.
pub(crate) fn unary_build_area(data: &PreparedPlan, ctx: &MetricRowContext<'_>) -> Result<Shape> {
    let metric_access = || {
        ctx.metric.geographic_chart_metric()?.ok_or_else(|| {
            crate::crs::CrsError::invalid(
                "geographic build_area source ordinates require the operation's CRS metric",
            )
        })
    };
    let source_context = crate::geometry::SourceArcContext::new(ctx.domain, Some(&metric_access));
    if matches!(ctx.domain, TopologyDomain::Spherical(_)) {
        return data.shape().build_area_with_context(false, &source_context);
    }
    if ctx.domain.is_geographic() {
        return crate::geometry::geographic_build_area_with_publication_frame(
            data.shape(),
            false,
            &source_context,
            ctx.frame.clone(),
        );
    }
    data.shape().build_area_with_context(false, &source_context)
}

pub(crate) fn unary_build_area_array(
    data: &PreparedPlan,
    ctx: &MetricRowContext<'_>,
) -> Result<GeometryOutput> {
    let metric_access = || {
        ctx.metric.geographic_chart_metric()?.ok_or_else(|| {
            crate::crs::CrsError::invalid(
                "geographic build_area source ordinates require the operation's CRS metric",
            )
        })
    };
    let source_context = crate::geometry::SourceArcContext::new(ctx.domain, Some(&metric_access));
    if matches!(ctx.domain, TopologyDomain::Spherical(_)) {
        return Ok(GeometryOutput::Shape(
            data.shape()
                .build_area_with_context(false, &source_context)?,
        ));
    }
    if ctx.domain.is_geographic() {
        return Ok(GeometryOutput::Pending(
            crate::geometry::geographic_build_area_pending_row(
                data.shape(),
                &source_context,
                ctx.frame,
                ctx.lane.row(),
            )?,
        ));
    }
    Ok(GeometryOutput::Shape(
        data.shape()
            .build_area_with_context(false, &source_context)?,
    ))
}

/// Smooth kernel shared by the spine-routed free function.
pub(crate) fn unary_smooth(
    data: &PreparedPlan,
    _ctx: &MetricRowContext<'_>,
    tolerance: Option<f64>,
    method: SmoothMethod,
    keep_endpoints: bool,
) -> Result<Shape> {
    let mut budget = crate::geometry::ExpansionBudget::new("smooth", "tolerance");
    data.shape()
        .smooth_budgeted(tolerance, method, keep_endpoints, &mut budget)
}

pub(crate) fn unary_smooth_budgeted(
    data: &PreparedPlan,
    _ctx: &MetricRowContext<'_>,
    tolerance: Option<f64>,
    method: SmoothMethod,
    keep_endpoints: bool,
    budget: &mut crate::geometry::ExpansionBudget,
) -> Result<Shape> {
    data.shape()
        .smooth_budgeted(tolerance, method, keep_endpoints, budget)
}

/// Resolve segmentize's route option against its CRS-aware metric.
pub(crate) fn segmentize_placement(
    metric: Option<&ResolvedMetric>,
    domain: TopologyDomain,
    path: Option<crate::NavigationPath>,
) -> Result<(crate::geometry::SegmentPlacementOwned, f64)> {
    Ok(match metric {
        Some(ResolvedMetric::Geodesic(metric)) => {
            metric.ensure_measuring_surface()?;
            let placement = crate::geometry::SegmentPlacementOwned::physical(metric, domain, path);
            (placement, 1.0)
        },
        Some(ResolvedMetric::Planar { to_metre }) => {
            if matches!(path, Some(crate::NavigationPath::Rhumb)) {
                return Err(segmentize_rhumb_crs_error());
            }
            (
                crate::geometry::SegmentPlacementOwned::Planar,
                to_metre.get(),
            )
        },
        None => {
            if matches!(path, Some(crate::NavigationPath::Rhumb)) {
                return Err(segmentize_rhumb_crs_error());
            }
            (crate::geometry::SegmentPlacementOwned::Planar, 1.0)
        },
    })
}

fn segmentize_rhumb_crs_error() -> crate::error::Error {
    crate::crs::CrsError::message(
        "segmentize path='rhumb' requires a geographic CRS; use with_space(...) to assign one or to_space(...) to transform coordinates",
    )
}

/// Segmentize kernel shared by the spine-routed free function.
pub(crate) fn unary_segmentize(
    data: &PreparedPlan,
    ctx: &MetricRowContext<'_>,
    max_segment_length: &F64Param,
    path: Option<crate::NavigationPath>,
) -> Result<Shape> {
    let metric = ctx.metric.require_resolved(MetricOp::Segmentize)?;
    let mut budget = crate::geometry::ExpansionBudget::new("segmentize", "max_length");
    let length = max_segment_length.get(ctx.lane.row());
    let (placement, to_metre) = segmentize_placement(Some(metric), ctx.domain, path)?;
    if let Some(frame) = placement.frame() {
        crate::crs::ensure_geographic_domain_in_frame(frame, data.shape())?;
    }
    let (placement, limit) = placement.for_segmentize(length, to_metre);
    data.shape()
        .segmentize_budgeted(limit, &placement, &mut budget)
}

/// Densify kernel shared by the spine-routed free function.
pub(crate) fn unary_densify(
    data: &PreparedPlan,
    ctx: &MetricRowContext<'_>,
    fraction: &F64Param,
    path: Option<crate::NavigationPath>,
) -> Result<Shape> {
    let fraction = fraction.get(ctx.lane.row());
    let metric = ctx.metric.require_resolved(MetricOp::Segmentize)?;
    let (placement, _) = segmentize_placement(Some(metric), ctx.domain, path)?;
    if let Some(frame) = placement.frame() {
        crate::crs::ensure_geographic_domain_in_frame(frame, data.shape())?;
    }
    data.shape().densified_budgeted_with_placement(
        fraction,
        &placement.as_borrowed(),
        &mut crate::geometry::ExpansionBudget::new("segmentize", "fraction"),
    )
}

/// Area kernel shared by the spine-routed free function.
///
/// Polygonal operands are measured as stored: the ring sum is exact for a
/// valid polygon, and repairing an invalid one is the caller's decision. The
/// members of a valid geometry collection may overlap, so a collection
/// measures its occupied support once.
pub(crate) fn unary_area(data: &PreparedPlan, ctx: &MetricRowContext<'_>) -> Result<f64> {
    admit_unary_measure_source(data.shape(), ctx, MetricOp::Area)?;
    if data.shape().is_empty() {
        return Ok(0.0);
    }
    let metric = ctx.metric.require_resolved(MetricOp::Area)?;
    if let ResolvedMetric::Geodesic(metric) = metric {
        metric.ensure_measuring_surface()?;
    }
    area_in_domain_admitted(data.shape(), ctx.domain, metric)
}

/// Admit source coordinates and curves before acquiring a physical surface.
fn admit_unary_measure_source(
    shape: &Shape,
    ctx: &MetricRowContext<'_>,
    operation: MetricOp,
) -> Result<()> {
    if let crate::crs::MetricModel::Geodesic { frame, .. } = ctx.metric.require_model(operation)? {
        if let Some(kind) = shape.extended_kind() {
            return Err(crate::geometry::GeometryErrorKind::curve_geodesic(
                operation.name(),
                kind,
            ));
        }
        if let TopologyDomain::Spherical(frame) = ctx.domain {
            ReinterpretationAdmission::Spherical(frame).row(shape.into())?;
        } else {
            crate::crs::ensure_geographic_domain_in_frame(*frame, shape)?;
        }
    }
    Ok(())
}

/// Measure a shape's area under an admitted model and resolved metric.
pub(crate) fn area_in_domain(
    shape: &Shape,
    domain: TopologyDomain,
    metric: &ResolvedMetric,
) -> Result<f64> {
    if let ResolvedMetric::Geodesic(metric) = metric {
        if let Some(kind) = shape.extended_kind() {
            return Err(crate::geometry::GeometryErrorKind::curve_geodesic(
                "area", kind,
            ));
        }
        if let TopologyDomain::Spherical(frame) = domain {
            ReinterpretationAdmission::Spherical(frame).row(shape.into())?;
        } else {
            crate::crs::ensure_geographic_domain_in_frame(metric.frame, shape)?;
        }
        if !shape.is_empty() {
            metric.ensure_measuring_surface()?;
        }
    }
    area_in_domain_admitted(shape, domain, metric)
}

/// Measure area after geographic source and selected-surface admission.
fn area_in_domain_admitted(
    shape: &Shape,
    domain: TopologyDomain,
    metric: &ResolvedMetric,
) -> Result<f64> {
    let collection = matches!(shape, Shape::GeometryCollection(_));
    match metric {
        ResolvedMetric::Planar { to_metre } => {
            if !matches!(domain, crate::geometry::TopologyDomain::Cartesian) {
                return Err(crate::geometry::GeometryErrorKind::message(
                    "Cartesian area requires a planar Space; use with_space(...) or to_space(...) to choose one",
                ));
            }
            let scale = to_metre.get();
            if collection {
                return if scale.to_bits() == 1.0_f64.to_bits() {
                    crate::geometry::occupied_cartesian_area(shape)
                } else {
                    crate::geometry::occupied_cartesian_area_scaled(shape, scale)
                };
            }
            let measured = shape;
            let area = measured.area();
            if (!area.is_finite() && scale < 1.0)
                || (area.is_finite() && !area.is_normal() && scale > 1.0)
            {
                crate::geometry::shape_area_scaled(measured, scale)
            } else {
                Ok(scale_area(area, scale))
            }
        },
        ResolvedMetric::Geodesic(metric) => {
            if domain.is_geographic()
                && (matches!(shape, Shape::Polygon(polygon) if polygon.is_full())
                    || matches!(shape, Shape::GeometryCollection(_)) && shape.has_full_polygon())
            {
                let area =
                    crate::geometry::normal_surface_area(metric, &mut crate::work::Unmetered)?;
                return crate::geometry::round_geographic_area(&area);
            }
            if let TopologyDomain::Spherical(frame) = domain {
                if shape.is_empty() {
                    return Ok(0.0);
                }
                return match shape {
                    Shape::Polygon(polygon) => {
                        let area = crate::geometry::normal_polygon_area(
                            metric,
                            polygon,
                            frame,
                            &mut crate::work::Unmetered,
                        )?;
                        crate::geometry::round_geographic_area(&area)
                    },
                    Shape::MultiPolygon(polygons) => {
                        let area = crate::geometry::normal_multipolygon_area(
                            metric,
                            polygons,
                            frame,
                            &mut crate::work::Unmetered,
                        )?;
                        crate::geometry::round_geographic_area(&area)
                    },
                    Shape::GeometryCollection(_) if !shape.has_area_parts() => Ok(0.0),
                    Shape::GeometryCollection(_) => {
                        crate::geometry::spherical_shape_area(metric, shape, frame)
                    },
                    Shape::Point(_)
                    | Shape::MultiPoint(_)
                    | Shape::LineString(_)
                    | Shape::MultiLineString(_)
                    | Shape::Empty(..) => Ok(0.0),
                    crate::geometry::Shape::Extended(extended) => {
                        return Err(crate::geometry::GeometryErrorKind::curve_or_surface(
                            "this operation",
                            extended.kind(),
                        ));
                    },
                };
            }
            if matches!(domain, TopologyDomain::Cartesian) {
                return if collection {
                    let support = crate::geometry::occupied_support_shape(shape, domain)?;
                    crate::crs::planar_geographic_shape_area(metric, &support, metric.frame)
                } else {
                    crate::crs::planar_geographic_shape_area(metric, shape, metric.frame)
                };
            }
            if collection {
                let support = crate::geometry::occupied_support_shape(shape, domain)?;
                crate::crs::chart_shape_area(metric, &support, metric.frame)
            } else {
                crate::crs::chart_shape_area(metric, shape, metric.frame)
            }
        },
    }
}

/// Length kernel shared by the spine-routed free function.
pub(crate) fn unary_length(data: &PreparedPlan, ctx: &MetricRowContext<'_>) -> Result<f64> {
    admit_unary_measure_source(data.shape(), ctx, MetricOp::Length)?;
    if data.shape().is_empty() {
        return Ok(0.0);
    }
    let metric = ctx.metric.require_resolved(MetricOp::Length)?;
    match metric {
        ResolvedMetric::Planar { to_metre } => {
            let native = data.shape().length();
            let scale = to_metre.get();
            Ok(
                if (native.is_infinite() && scale < 1.0)
                    || (native.is_finite() && !native.is_normal() && scale > 1.0)
                {
                    data.shape().scaled_length::<false>(scale)
                } else {
                    scale_length(native, scale)
                },
            )
        },
        ResolvedMetric::Geodesic(metric) => {
            metric.ensure_measuring_surface()?;
            match ctx.domain {
                TopologyDomain::Cartesian => {
                    crate::crs::literal_shape_length(metric, data.shape(), metric.frame)
                },
                TopologyDomain::Chart(_) => crate::crs::chart_shape_length(
                    metric,
                    data.shape(),
                    data.shape_data().existing_bounds(),
                ),
                TopologyDomain::Spherical(frame) => {
                    crate::crs::normal_shape_length(metric, data.shape(), frame)
                },
            }
        },
    }
}

/// 3D length kernel shared by the spine-routed free function.
pub(crate) fn unary_length_3d(data: &PreparedPlan, ctx: &MetricRowContext<'_>) -> Result<f64> {
    let to_metre = ctx
        .metric
        .require_model(MetricOp::Length3d)?
        .coordinate_scale();
    if data.shape().is_empty() || data.shape().topological_dimension() == Dimension::Point {
        return Ok(0.0);
    }
    match data.shape().length_3d() {
        Ok(value) => Ok(
            if (value.is_infinite() && to_metre < 1.0)
                || (value.is_finite() && !value.is_normal() && to_metre > 1.0)
            {
                data.shape().scaled_length::<true>(to_metre)
            } else {
                scale_length(value, to_metre)
            },
        ),
        Err(_) if ctx.lane.is_array() => Ok(f64::NAN),
        Err(error) => Err(error),
    }
}

/// Affine-transform kernel shared by the spine-routed free function.
pub(crate) fn unary_affine_transform(
    data: &PreparedPlan,
    _ctx: &MetricRowContext<'_>,
    matrix: &[f64; 6],
) -> Result<Shape> {
    data.shape().affine_transform(matrix)
}

/// Translate kernel shared by the spine-routed free function.
pub(crate) fn unary_translate(
    data: &PreparedPlan,
    _ctx: &MetricRowContext<'_>,
    xoff: f64,
    yoff: f64,
) -> Result<Shape> {
    data.shape().translate(xoff, yoff)
}

/// Rotate kernel shared by the spine-routed free function.
pub(crate) fn unary_rotate(
    data: &PreparedPlan,
    _ctx: &MetricRowContext<'_>,
    angle: f64,
    origin: OriginSpec,
) -> Result<Shape> {
    data.shape()
        .rotate(angle, origin.resolve_shape(data.shape())?)
}

/// Scale kernel shared by the spine-routed free function.
pub(crate) fn unary_scale(
    data: &PreparedPlan,
    _ctx: &MetricRowContext<'_>,
    xfact: f64,
    yfact: f64,
    origin: OriginSpec,
) -> Result<Shape> {
    data.shape()
        .scale(xfact, yfact, origin.resolve_shape(data.shape())?)
}

/// Skew kernel shared by the spine-routed free function.
pub(crate) fn unary_skew(
    data: &PreparedPlan,
    _ctx: &MetricRowContext<'_>,
    x_angle: f64,
    y_angle: f64,
    origin: OriginSpec,
) -> Result<Shape> {
    data.shape()
        .skew(x_angle, y_angle, origin.resolve_shape(data.shape())?)
}

/// Reverse kernel shared by the spine-routed free function.
pub(crate) fn unary_reverse(data: &PreparedPlan, _ctx: &MetricRowContext<'_>) -> Result<Shape> {
    data.shape().reverse()
}

/// Linearize kernel: replace curves and surfaces with simple features.
pub(crate) fn unary_linearize(data: &PreparedPlan, policy: Linearization) -> Result<Shape> {
    let mut budget = crate::geometry::ExpansionBudget::new("linearize", policy.parameter());
    circular_arc::linearize(data.shape(), policy, &mut budget)
}

/// Normalize kernel shared by the spine-routed free function.
pub(crate) fn unary_normalize(data: &PreparedPlan, _ctx: &MetricRowContext<'_>) -> Result<Shape> {
    data.shape().normalize()
}

/// Swap-XY kernel shared by the spine-routed free function.
pub(crate) fn unary_swap_xy(data: &PreparedPlan, _ctx: &MetricRowContext<'_>) -> Result<Shape> {
    data.shape().swap_xy()
}

/// Orient-polygons kernel shared by the spine-routed free function.
pub(crate) fn unary_orient_polygons(
    data: &PreparedPlan,
    _ctx: &MetricRowContext<'_>,
    ccw: bool,
) -> Result<Shape> {
    data.shape().orient_polygons(!ccw)
}

/// Unique-points kernel shared by the spine-routed free function.
pub(crate) fn unary_unique_points(
    data: &PreparedPlan,
    _ctx: &MetricRowContext<'_>,
) -> Result<Shape> {
    data.shape().unique_points()
}

/// Remove-repeated-points kernel shared by the spine-routed free function.
pub(crate) fn unary_remove_repeated_points(
    data: &PreparedPlan,
    ctx: &MetricRowContext<'_>,
    tolerance: &F64Param,
) -> Result<Shape> {
    data.shape().remove_repeated_points_proximity(
        tolerance.get(ctx.lane.row()),
        ctx.metric
            .require_resolved(MetricOp::RemoveRepeatedPoints)?,
        ctx.domain,
    )
}

/// Snap-to-grid kernel shared by the spine-routed free function.
pub(crate) fn unary_snap_to_grid(
    data: &PreparedPlan,
    ctx: &MetricRowContext<'_>,
    grid: PlanarGrid,
    repair: bool,
) -> Result<Shape> {
    if repair {
        let metric_access = || {
            ctx.metric.geographic_chart_metric()?.ok_or_else(|| {
                crate::crs::CrsError::invalid(
                    "geographic snap_to_grid repair requires the operation's CRS metric",
                )
            })
        };
        let source_context =
            crate::geometry::SourceArcContext::new(ctx.domain, Some(&metric_access));
        data.shape()
            .snap_to_grid_repaired(grid, ctx.domain, &source_context)
    } else {
        data.shape().snap_to_grid(grid)
    }
}

/// Force-2D kernel shared by the spine-routed free function.
pub(crate) fn unary_force_2d(data: &PreparedPlan, _ctx: &MetricRowContext<'_>) -> Result<Shape> {
    data.shape().force_2d()
}

/// Force-3D kernel shared by the spine-routed free function.
pub(crate) fn unary_force_3d(
    data: &PreparedPlan,
    _ctx: &MetricRowContext<'_>,
    z: f64,
) -> Result<Shape> {
    data.shape().replace_z(Some(z), false)
}

/// Quantize kernel shared by the spine-routed free function.
pub(crate) fn unary_quantize(
    data: &PreparedPlan,
    _ctx: &MetricRowContext<'_>,
    precision: i32,
) -> Result<Shape> {
    data.shape().quantize(precision)
}

/// Bounds kernel shared by the spine-routed free function.
pub(crate) fn unary_bounds(
    data: &PreparedPlan,
    ctx: &MetricRowContext<'_>,
) -> Result<Option<Bounds>> {
    match ctx.domain {
        crate::geometry::TopologyDomain::Cartesian => Ok(data.bounds()),
        crate::geometry::TopologyDomain::Chart(frame) => Ok(
            crate::geographic::GeographicSupportProducts::public_bounds_for_shape(
                frame,
                data.shape(),
                data.bounds(),
            ),
        ),
        crate::geometry::TopologyDomain::Spherical(frame) => {
            crate::geometry::spherical_shape_bounds(data.shape(), frame)
        },
    }
}

/// Original-feature minimum-clearance kernel for scalar and array methods.
pub(crate) fn unary_minimum_clearance(
    data: &PreparedPlan,
    ctx: &MetricRowContext<'_>,
) -> Result<f64> {
    let metric = ctx.metric.require_resolved(MetricOp::MinimumClearance)?;
    metric_minimum_clearance(metric, ctx.domain, data.shape())
}

/// Scalar minimum-clearance connector with the input's complete Space.
pub(crate) fn unary_minimum_clearance_line(
    data: &PreparedPlan,
    ctx: &MetricRowContext<'_>,
) -> Result<Shape> {
    let metric = ctx
        .metric
        .require_resolved(MetricOp::MinimumClearanceLine)?;
    let source = || {
        ctx.metric
            .source_chart_metric(ctx.frame.crs_str())?
            .ok_or_else(|| {
                crate::crs::CrsError::invalid(
                    "clearance connector fields require the original CRS ellipsoid",
                )
            })
    };
    let context = crate::geometry::SourceArcContext::new(ctx.domain, Some(&source));
    let output = metric_minimum_clearance_line(metric, ctx.domain, data.shape(), &context)?;
    match ctx.domain {
        TopologyDomain::Cartesian => Ok(output),
        TopologyDomain::Chart(_) | TopologyDomain::Spherical(_) => {
            finish_geographic_line(output, ctx.frame.clone())
        },
    }
}

/// Row-preserving connector publication, including missing-row layout.
pub(crate) fn unary_minimum_clearance_line_array(
    data: &PreparedPlan,
    ctx: &MetricRowContext<'_>,
) -> Result<GeometryOutput> {
    let metric = ctx
        .metric
        .require_resolved(MetricOp::MinimumClearanceLine)?;
    let source = || {
        ctx.metric
            .source_chart_metric(ctx.frame.crs_str())?
            .ok_or_else(|| {
                crate::crs::CrsError::invalid(
                    "clearance connector fields require the original CRS ellipsoid",
                )
            })
    };
    let context = crate::geometry::SourceArcContext::new(ctx.domain, Some(&source));
    let output = metric_minimum_clearance_line(metric, ctx.domain, data.shape(), &context)?;
    match ctx.domain {
        TopologyDomain::Cartesian => Ok(GeometryOutput::Shape(output)),
        TopologyDomain::Chart(_) | TopologyDomain::Spherical(_) => Ok(GeometryOutput::Pending(
            geographic_line_pending_row(output, ctx.lane.row(), "minimum_clearance_line")?,
        )),
    }
}

/// Distance kernel shared by the spine-routed free function.
pub(crate) fn binary_distance(
    left: &PreparedPlan,
    right: &PreparedPlan,
    ctx: &GeodesicBinaryRow<'_>,
) -> Result<f64> {
    if ctx.metric.geodesic.f < 0.0 {
        if left.shape().is_empty() || right.shape().is_empty() {
            return Ok(f64::INFINITY);
        }
        if let TopologyDomain::Spherical(frame) = ctx.domain {
            let admission = ReinterpretationAdmission::Spherical(frame);
            admission.row(left.shape().into())?;
            admission.row(right.shape().into())?;
        } else {
            crate::crs::ensure_geographic_domain_in_frame(ctx.metric.frame, left.shape())?;
            crate::crs::ensure_geographic_domain_in_frame(ctx.metric.frame, right.shape())?;
        }
        ctx.metric.ensure_measuring_surface()?;
    }
    if matches!(ctx.domain, TopologyDomain::Cartesian)
        && let Some(search) = ctx.selected_search
        && let (Shape::Point(point), _) | (_, Shape::Point(point)) = (left.shape(), right.shape())
    {
        return Ok(search(*point, None)?.0.unwrap_or(f64::INFINITY));
    }
    if (ctx.metric.spherical_radius().is_some()
        || matches!(ctx.domain, TopologyDomain::Spherical(_)))
        && let Some(distance) =
            crate::broadcast::point_multipoint_distance(ctx.metric, left.shape(), right.shape())?
    {
        return Ok(distance);
    }
    if matches!(ctx.domain, TopologyDomain::Cartesian) {
        let point_and_target = match (left.shape(), right.shape()) {
            (Shape::Point(_), Shape::Point(_)) => None,
            (Shape::Point(point), target) | (target, Shape::Point(point)) => Some((*point, target)),
            _ => None,
        };
        if let Some((point, target)) = point_and_target {
            if target.is_empty() {
                return Ok(f64::INFINITY);
            }
            if let Some(search) = ctx.selected_search {
                return Ok(search(point, None)?.0.unwrap_or(f64::INFINITY));
            }
            crate::crs::ensure_geographic_domain_in_frame(ctx.metric.frame, left.shape())?;
            crate::crs::ensure_geographic_domain_in_frame(ctx.metric.frame, right.shape())?;
            ctx.metric.ensure_measuring_surface()?;
            return Ok(
                crate::geometry::LiteralPointSearch::<false>::new(target, ctx.metric)?
                    .search(point, None)?
                    .0
                    .unwrap_or(f64::INFINITY),
            );
        }
        if !matches!(
            (left.shape(), right.shape()),
            (Shape::Point(_), Shape::Point(_))
        ) {
            if left.shape().is_empty() || right.shape().is_empty() {
                return Ok(f64::INFINITY);
            }
            crate::crs::ensure_geographic_domain_in_frame(ctx.metric.frame, left.shape())?;
            crate::crs::ensure_geographic_domain_in_frame(ctx.metric.frame, right.shape())?;
            ctx.metric.ensure_measuring_surface()?;
            return crate::geometry::LiteralPairSearch::<false>::new(
                left.shape(),
                right.shape(),
                ctx.metric,
            )?
            .distance();
        }
    }
    if let TopologyDomain::Spherical(frame) = ctx.domain {
        if left.shape().is_empty() || right.shape().is_empty() {
            return Ok(f64::INFINITY);
        }
        if matches!(
            (left.shape(), right.shape()),
            (Shape::Point(_), Shape::Point(_))
        ) {
            return crate::broadcast::pair_distance_geodesic(
                ctx.metric,
                left,
                ctx.left_cache,
                right,
                ctx.right_cache,
            );
        }
        let admission = ReinterpretationAdmission::Spherical(frame);
        if ctx.selected_search.is_some() {
            let point = match (left.shape(), right.shape()) {
                (Shape::Point(point), _) | (_, Shape::Point(point)) => *point,
                _ => unreachable!("selected support search is prepared for point rows"),
            };
            admission.row((&Shape::Point(point)).into())?;
        } else {
            admission.row(left.shape().into())?;
            admission.row(right.shape().into())?;
        }
        let point_and_region = match (left.shape(), right.shape()) {
            (Shape::Point(point), region) | (region, Shape::Point(point)) => Some((*point, region)),
            _ => None,
        };
        if let Some((point, region)) = point_and_region {
            if let Some(search) = ctx.selected_search {
                return Ok(search(point, None)?.0.unwrap_or(f64::INFINITY));
            }
            if let Some(distance) =
                crate::broadcast::point_spherical_line_distance(ctx.metric, point, region, frame)?
            {
                return Ok(distance);
            }
            let complex = crate::geometry::SelectedSphericalComplex::build(region, frame)?;
            return Ok(crate::geometry::point_selected_normal_distance(
                point, &complex, ctx.metric,
            )?
            .unwrap_or(f64::INFINITY));
        }
        let left = crate::geometry::SelectedSphericalComplex::build(left.shape(), frame)?;
        let right = crate::geometry::SelectedSphericalComplex::build(right.shape(), frame)?;
        let mut left_search =
            crate::geometry::SelectedNormalSearch::new(left.support_view(), ctx.metric)?;
        let mut right_search =
            crate::geometry::SelectedNormalSearch::new(right.support_view(), ctx.metric)?;
        if ctx.metric.spherical_radius().is_some() {
            return crate::geometry::selected_sphere_distance(&mut left_search, &mut right_search);
        }
        return crate::geometry::selected_oblate_distance(&mut left_search, &mut right_search);
    }
    crate::broadcast::pair_distance_geodesic(
        ctx.metric,
        left,
        ctx.left_cache,
        right,
        ctx.right_cache,
    )
}

/// ``dwithin`` kernel shared by the spine-routed free function.
pub(crate) fn binary_dwithin(
    left: &PreparedPlan,
    right: &PreparedPlan,
    ctx: &GeodesicBinaryRow<'_>,
    distance: f64,
) -> Result<bool> {
    if ctx.metric.geodesic.f < 0.0 && ctx.selected_search.is_some() {
        crate::DwithinDistance::try_new("distance", distance)?;
        if left.shape().is_empty() || right.shape().is_empty() {
            return Ok(false);
        }
        if let TopologyDomain::Spherical(frame) = ctx.domain {
            let admission = ReinterpretationAdmission::Spherical(frame);
            admission.row(left.shape().into())?;
            admission.row(right.shape().into())?;
        } else {
            crate::crs::ensure_geographic_domain_in_frame(ctx.metric.frame, left.shape())?;
            crate::crs::ensure_geographic_domain_in_frame(ctx.metric.frame, right.shape())?;
        }
        ctx.metric.ensure_measuring_surface()?;
    }
    if let Some(search) = ctx.selected_search {
        let point = match (left.shape(), right.shape()) {
            (Shape::Point(point), target) | (target, Shape::Point(point))
                if !matches!(target, Shape::Point(_))
                    && !left.shape().is_empty()
                    && !right.shape().is_empty() =>
            {
                Some(*point)
            },
            _ => None,
        };
        if let Some(point) = point {
            crate::DwithinDistance::try_new("distance", distance)?;
            if let TopologyDomain::Spherical(frame) = ctx.domain {
                let admission = ReinterpretationAdmission::Spherical(frame);
                admission.row((&Shape::Point(point)).into())?;
            } else {
                crate::crs::ensure_geographic_domain_in_frame(
                    ctx.metric.frame,
                    &Shape::Point(point),
                )?;
            }
            ctx.metric.ensure_measuring_surface()?;
            return search(point, Some(distance))?.1.into_bool();
        }
    }
    crate::broadcast::pair_dwithin_geodesic_in_domain(
        ctx.metric,
        left,
        ctx.left_cache,
        right,
        ctx.right_cache,
        ctx.domain,
        distance,
    )
}

/// 3D distance kernel shared by the spine-routed free function.
pub(crate) fn binary_distance_3d(
    left: &PreparedPlan,
    right: &PreparedPlan,
    ctx: &MetricRowContext<'_>,
) -> Result<f64> {
    let to_metre = ctx
        .metric
        .require_model(MetricOp::Distance3d)?
        .coordinate_scale();
    if left.axes_all_z() && right.axes_all_z() {
        return crate::geometry::distance_3d_with_parts_scaled(
            left.distance_3d_parts(),
            right.distance_3d_parts(),
            to_metre,
        );
    }
    Ok(scale_length(left.distance_3d(right)?, to_metre))
}

/// Overlay kernel shared by the spine-routed set-op free functions.
pub(crate) fn binary_overlay(
    left: &PreparedPlan,
    right: &PreparedPlan,
    ctx: &MetricRowContext<'_>,
    op: crate::OverlayOp,
    strictness: crate::geometry::Strictness,
) -> Result<GeometryOutput> {
    match ctx.domain {
        TopologyDomain::Cartesian => Ok(GeometryOutput::Shape(
            crate::geometry::overlay_binary_cartesian_with_bounds(
                left.shape(),
                left.bounds(),
                right.shape(),
                right.bounds(),
                op,
                strictness,
            )?,
        )),
        TopologyDomain::Chart(frame) => {
            let metric_access = || {
                ctx.metric.geographic_chart_metric()?.ok_or_else(|| {
                    crate::crs::CrsError::invalid(
                        "geographic overlay source ordinates require the operation's CRS metric",
                    )
                })
            };
            if ctx.lane.is_array() {
                crate::geometry::overlay_all_geographic_output_with_metric_and_frame(
                    &[left.shape(), right.shape()],
                    frame,
                    ctx.frame,
                    op,
                    strictness,
                    &metric_access,
                    ctx.lane.row(),
                )
            } else {
                Ok(GeometryOutput::Shape(
                    crate::geometry::overlay_all_geographic_with_metric_and_frame(
                        &[left.shape(), right.shape()],
                        frame,
                        ctx.frame,
                        op,
                        strictness,
                        &metric_access,
                    )?,
                ))
            }
        },
        TopologyDomain::Spherical(_) => {
            let metric_access = || {
                ctx.metric.geographic_chart_metric()?.ok_or_else(|| {
                    crate::crs::CrsError::invalid(
                        "spherical overlay source ordinates require the source CRS metric",
                    )
                })
            };
            let context = crate::geometry::SourceArcContext::new(ctx.domain, Some(&metric_access));
            Ok(GeometryOutput::Shape(crate::geometry::spherical_overlay(
                &[left.shape(), right.shape()],
                op,
                strictness.is_strict(),
                &context,
            )?))
        },
    }
}

/// ``line_interpolate_point`` kernel shared by the spine-routed free function.
pub(crate) fn unary_line_interpolate_point(
    data: &PreparedPlan,
    ctx: &LinearReferenceRow<'_>,
    distance: &F64Param,
    normalized: bool,
) -> Result<Shape> {
    degrade_linref_point(line_interpolate_shape(
        ctx.metric,
        ctx.domain,
        data,
        ctx.cache,
        distance.get(ctx.lane.row()),
        normalized,
    ))
}

/// ``line_substring`` kernel shared by the spine-routed free function.
pub(crate) fn unary_line_substring(
    data: &PreparedPlan,
    ctx: &LinearReferenceRow<'_>,
    start_distance: &F64Param,
    end_distance: &F64Param,
    normalized: bool,
) -> Result<Shape> {
    let range = MeasureRange::substring_distance(
        start_distance.get(ctx.lane.row()),
        end_distance.get(ctx.lane.row()),
    )?;
    degrade_linref_linestring(line_substring_shape(
        ctx.metric, ctx.domain, data, ctx.cache, range, normalized,
    ))
}

/// ``line_interpolate_point_m`` kernel shared by the spine-routed free function.
pub(crate) fn unary_line_interpolate_point_m(
    data: &PreparedPlan,
    ctx: &LinearReferenceRow<'_>,
    m: &F64Param,
) -> Result<Shape> {
    degrade_linref_point(line_interpolate_shape_m(
        ctx.metric,
        ctx.domain,
        data,
        ctx.cache,
        m.get(ctx.lane.row()),
    ))
}

/// ``line_substring_m`` kernel shared by the spine-routed free function.
pub(crate) fn unary_line_substring_m(
    data: &PreparedPlan,
    ctx: &LinearReferenceRow<'_>,
    start_m: &F64Param,
    end_m: &F64Param,
) -> Result<Shape> {
    let range =
        MeasureRange::substring_measure(start_m.get(ctx.lane.row()), end_m.get(ctx.lane.row()))?;
    degrade_linref_linestring(line_substring_shape_m(
        ctx.metric, ctx.domain, data, ctx.cache, range,
    ))
}

/// ``interpolate_m`` kernel shared by the spine-routed free function.
pub(crate) fn unary_interpolate_m(
    data: &PreparedPlan,
    ctx: &MetricRowContext<'_>,
    start_m: &F64Param,
    end_m: &F64Param,
    overwrite: bool,
) -> Result<Shape> {
    let model = ctx.metric.require_model(MetricOp::InterpolateM)?;
    let range =
        MeasureRange::interpolate_m(start_m.get(ctx.lane.row()), end_m.get(ctx.lane.row()))?;
    metric_interpolate_m(model, ctx.domain, data.shape(), range, overwrite)
}

#[cfg(test)]
mod area_domain_tests {
    use super::unary_area;
    use crate::crs::frame::Frame;
    use crate::dispatch::metric::{Lane, MetricResolver, MetricRowContext, MetricScratch};
    use crate::dispatch::operation::MetricOp;
    use crate::geographic::GeographicFrame;
    use crate::geometry::space::{GeometryModel, Space};
    use crate::geometry::types::{SurfaceRing, SurfaceSide};
    use crate::geometry::{CoordSeq, Point, Polygon, PreparedPlan, Ring, Shape, TopologyDomain};

    fn surface_polygon() -> Polygon {
        let points = [
            Point::new_raw_xy(0.0, 0.0),
            Point::new_raw_xy(0.0, 1.0),
            Point::new_raw_xy(2.0, 1.0),
            Point::new_raw_xy(2.0, 0.0),
            Point::new_raw_xy(0.0, 0.0),
        ];
        let ring = Ring::try_from_closed(CoordSeq::try_from_points(&points).unwrap()).unwrap();
        Polygon::surface(SurfaceRing::new(ring, SurfaceSide::Right), Vec::new())
    }

    #[test]
    fn cartesian_area_requires_the_coordinate_plane() {
        let frame = Frame::Crs("OGC:CRS84".into());
        let planar = Space::planar(frame.clone());
        let chart = Space::restored(frame, GeometryModel::Chart);
        let resolver = MetricResolver::Metric {
            op: MetricOp::Area,
            unit: None,
            selection: crate::crs::MetricSelection::Cartesian,
        };
        let mut scratch = MetricScratch::default();
        let metric = resolver.resolve_ctx(&planar, &mut scratch).unwrap();
        let planar_context = MetricRowContext {
            frame: &planar,
            domain: TopologyDomain::Cartesian,
            metric,
            lane: Lane::Scalar,
            frame_caches: None,
        };
        // Explicit Planar reinterpretation measures the stored coordinates,
        // even when the polygon retains its original surface-side metadata.
        let selected = PreparedPlan::new(Shape::Polygon(surface_polygon()));
        // This checks the coordinate-plane measure, not exact area arithmetic:
        // the four-edge binary64 reduction permits reassociation.
        approx::assert_relative_eq!(
            unary_area(&selected, &planar_context).unwrap(),
            2.0,
            max_relative = 64.0 * f64::EPSILON
        );

        let chart_context = MetricRowContext {
            frame: &chart,
            domain: TopologyDomain::Chart(GeographicFrame::crs84()),
            metric,
            lane: Lane::Scalar,
            frame_caches: None,
        };
        unary_area(&selected, &chart_context).unwrap_err();
        let full = PreparedPlan::new(Shape::Polygon(Polygon::full()));
        unary_area(&full, &chart_context).unwrap_err();
    }
}

#[cfg(test)]
mod root_capture_tests {
    use super::{unary_convex_hull, unary_minimum_rotated_rectangle};
    use crate::crs::frame::Frame;
    use crate::dispatch::metric::{Lane, MetricResolver, MetricRowContext, MetricScratch};
    use crate::geometry::space::Space;
    use crate::geometry::{
        CoordSeq, CoordinateAxes, LineSeq, Point, Polygon, PreparedPlan, Ring, RootWorkCounters,
        Shape, reset_root_work_counters, root_work_counters,
    };

    fn line(points: &[Point]) -> Shape {
        Shape::LineString(
            LineSeq::try_new(CoordSeq::try_from_points(points).expect("line coordinates"))
                .expect("valid line"),
        )
    }

    fn polygon(points: &[Point]) -> Shape {
        Shape::Polygon(Polygon::new(
            Ring::try_from_closed(CoordSeq::try_from_points(points).expect("polygon coordinates"))
                .expect("closed ring"),
            Vec::new(),
        ))
    }

    fn points(points: &[Point]) -> Shape {
        Shape::multi_point(
            CoordinateAxes::XY,
            CoordSeq::try_from_points(points).expect("multipoint coordinates"),
        )
    }

    #[rstest::rstest]
    #[case::line(line(&[Point::new_raw_xy(0.0, 1.0), Point::new_raw_xy(360.0, 60.0)]))]
    #[case::polygon(polygon(&[
        Point::new_raw_xy(-10.0, -5.0),
        Point::new_raw_xy(10.0, -5.0),
        Point::new_raw_xy(10.0, 5.0),
        Point::new_raw_xy(-10.0, 5.0),
        Point::new_raw_xy(-10.0, -5.0),
    ]))]
    #[case::multipoint(points(&[
        Point::new_raw_xy(170.0, 0.0),
        Point::new_raw_xy(-170.0, 0.0),
        Point::new_raw_xy(180.0, 10.0),
    ]))]
    #[cfg_attr(miri, ignore = "Miri cannot execute native PROJ FFI")]
    fn geographic_xy_hull_and_rectangle_kernels_skip_root_capture(#[case] input: Shape) {
        let _guard = crate::crs::RUNTIME_STATE_TEST_LOCK.lock().unwrap();
        let frame = Space::planar(Frame::Crs("OGC:CRS84".into()));
        let mut scratch = MetricScratch::default();
        let (domain, metric) = MetricResolver::GeographicCarry
            .resolve_topology_ctx(&frame, &mut scratch)
            .expect("geographic topology context");
        let context = MetricRowContext {
            frame: &frame,
            domain,
            metric,
            lane: Lane::Scalar,
            frame_caches: None,
        };
        let data = PreparedPlan::new(input);

        reset_root_work_counters();
        let hull = unary_convex_hull(&data, &context).expect("geographic XY hull");
        assert!(!hull.is_empty());
        assert_eq!(hull.axes(), CoordinateAxes::XY);
        assert_eq!(root_work_counters(), RootWorkCounters::default());

        reset_root_work_counters();
        let rectangle =
            unary_minimum_rotated_rectangle(&data, &context).expect("geographic XY MRR");
        assert!(!rectangle.is_empty());
        assert_eq!(rectangle.axes(), CoordinateAxes::XY);
        assert_eq!(root_work_counters(), RootWorkCounters::default());
    }
}
