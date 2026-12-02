//! Physical affine-carrier scenes in their original Cartesian or Chart topology.
//!
//! Original native area, physical normal/style/disk primitives and requested
//! walks enter one drawing in their original model. Selection precedes fields
//! and publication; Cartesian sheets and quotient banks retain their own native
//! encoding without projection or spherical chord relabeling.

use std::collections::BTreeMap;

use super::super::super::metric_disk::{
    CAP_OBSERVATION_SITES, CapProposalPurpose, DiskAccuracy, DiskPolicy, DiskRadius,
    GeographicTravel, propose_geographic_cap, realize_metric_disk_from_distance,
};
use super::super::super::offset::row;
use super::super::clean::{RequestedBinding, RequestedInput};
use super::super::curves::{
    CurveProgram, CurveSpan, CurveView, InputContours, Planning, PolarChartAdmission, ProgramUse,
    chart_departure_below,
};
use super::super::fields::Source;
use super::super::region::{FaceComposition, PatchRole, planar_patch_faces};
use super::super::source::{Edge, admit_planar_longitude_span, principal_radius_lower};
use super::{
    CapacityRefinement, CarrierUse, FootprintPatch, FootprintSources, GeographicBufferOptions,
    Goal, MIN_FINITE_AREAL_COORDINATES, PathFootprint, PendingDisk, Publication, local_style_limit,
    prepare_footprints, unrepresentable,
};
use crate::crs::{GeodesicMetric, ResolvedMetric};
use crate::error::{ErrorKind, Result};
use crate::geometry::distance::point_distance_bounds;
use crate::geometry::graph::CellTopology as _;
use crate::geometry::interval::PI_UPPER;
use crate::geometry::numerics::product_sum::ExactSum;
use crate::geometry::overlay::DerivedPlanarDrawing;
use crate::geometry::proximity::same_position;
use crate::geometry::space::{GeometryModel, Space};
use crate::geometry::{
    BufferCapStyle, BufferSide, Coordinates as _, ExactRational, ExpansionBudget,
    GeometryErrorKind, Point, Segment, Shape, SharedShapeOwners, SourceArcContext, TopologyDomain,
    XY, polygon_parts_to_shape, same_topological_coordinate,
};

mod chart;
mod chart_source;
mod disks;
mod planar_source;

/// Original requested-source directory until its actual walks are prepared.
struct RequestedSources<'access, 'metric> {
    side: super::super::curves::NormalSide,
    context: SourceArcContext<'access, 'metric, GeodesicMetric>,
    origins: Vec<Source>,
    ranges: Vec<std::ops::Range<usize>>,
}

/// Original area or a physical producer behind one native observation.
#[derive(Clone, Copy)]
enum Binding {
    /// Literal edge of the already selected original occupied area.
    Area,
    /// Constructed normal/style or shared-disk observation.
    Footprint { source: BoundarySource, ring: usize },
    /// Requested Raw support compared with this same whole-owner footprint.
    Requested(RequestedInput),
}

impl Binding {
    /// Primitive ownership, absent for original area membership edges.
    const fn primitive(self) -> Option<usize> {
        match self {
            Self::Area | Self::Requested(_) => None,
            Self::Footprint { ring, .. } => Some(ring),
        }
    }
}

impl RequestedBinding for Binding {
    fn requested(self) -> Option<RequestedInput> {
        match self {
            Self::Requested(request) => Some(request),
            Self::Area | Self::Footprint { .. } => None,
        }
    }
}

/// The physical producer which owns refinement of one native observation.
#[derive(Clone, Copy)]
enum BoundarySource {
    Curve(CurveSpan),
    Disk(usize),
}

/// Construct admitted angular linework in its original source topology.
pub(in crate::geometry::constructive::geographic) fn buffer(
    original: &Shape,
    resolved: &ResolvedMetric,
    space: &Space,
    options: GeographicBufferOptions,
    budget: &mut ExpansionBudget,
) -> Result<Option<Shape>> {
    construct(original, resolved, space, options, Goal::Buffer, budget)
}

/// Prepare one affine scene for buffer area or requested whole-owner visibility.
pub(super) fn construct(
    original: &Shape,
    resolved: &ResolvedMetric,
    space: &Space,
    options: GeographicBufferOptions,
    intent: Goal<'_, '_>,
    budget: &mut ExpansionBudget,
) -> Result<Option<Shape>> {
    let ResolvedMetric::Geodesic(metric) = resolved else {
        return Ok(None);
    };
    let frame = metric.frame;
    let domain = match space.model() {
        GeometryModel::Planar => TopologyDomain::Cartesian,
        GeometryModel::Chart => TopologyDomain::Chart(frame),
        GeometryModel::Spherical => return Ok(None),
    };
    crate::crs::ensure_geographic_domain_in_frame(frame, original)?;
    let accuracy = DiskAccuracy::new(options.tolerance, false)?;
    let native_paths;
    let chart_lines;
    let mut paths = Vec::new();
    let mut area = Vec::new();
    let mut chart_area = None;
    let mut chart_paths = Vec::new();
    let mut point_sites = Vec::new();
    let mut round_cap_paths = 0;
    let normalize = match row::collect_paths(
        original,
        &mut paths,
        &mut SharedShapeOwners::for_collections(),
    ) {
        Ok(()) => {
            matches!(intent, Goal::Buffer)
                && matches!(domain, TopologyDomain::Chart(_))
                && matches!(options.side, BufferSide::Both)
                && paths
                    .iter()
                    .any(|path| chart_source::parallel_cycle(path, frame))
        },
        Err(error)
            if matches!(intent, Goal::Buffer)
                && matches!(
                    error.kind(),
                    ErrorKind::Geometry(GeometryErrorKind::LinealRequired)
                ) =>
        {
            true
        },
        Err(error) => return Err(error),
    };
    if normalize {
        paths.clear();
        if !matches!(options.side, BufferSide::Both) {
            return Ok(None);
        }
        if matches!(domain, TopologyDomain::Chart(_)) {
            match chart_source::prepare(original, metric, &options, budget)? {
                chart_source::Preparation::Complete(shape) => return Ok(Some(shape)),
                chart_source::Preparation::Finite {
                    area: selected_area,
                    native_paths,
                    original_lines,
                    points,
                } => {
                    chart_area = selected_area;
                    chart_paths = native_paths;
                    chart_lines = original_lines;
                    point_sites = points;
                    paths.extend(chart_lines.iter());
                },
            }
        } else {
            match planar_source::prepare(original, options.distance > 0.0, budget)? {
                planar_source::Preparation::Full => {
                    return Ok(Some(Shape::Polygon(crate::geometry::Polygon::full())));
                },
                planar_source::Preparation::Finite {
                    area: selected_area,
                    paths: selected_paths,
                    points,
                    round_cap_paths: native_round_paths,
                } => {
                    round_cap_paths = native_round_paths;
                    area = selected_area;
                    native_paths = selected_paths;
                    point_sites = points;
                    paths.extend(native_paths.iter());
                },
            }
            if options.distance == 0.0 {
                let drawing = DerivedPlanarDrawing::build(
                    area.iter().copied().map(|segment| (segment, ())).collect(),
                    budget.operation(),
                )?;
                let faces = super::super::super::winding::region::face_windings(&drawing, |()| [1])
                    .into_iter()
                    .map(|[value]| value > 0)
                    .collect();
                return super::super::super::winding::region::select(
                    &drawing,
                    faces,
                    budget.operation(),
                )?
                .publish(
                    super::super::super::winding::region::Publication::Input,
                    budget,
                )
                .map(polygon_parts_to_shape)
                .map(Some);
            }
            if options.distance < 0.0 && area.is_empty() {
                return Ok(Some(Shape::empty_polygon()));
            }
        }
    }
    let has_area = !area.is_empty() || chart_area.is_some();
    let composition = if !has_area {
        FaceComposition::Footprint
    } else if options.distance < 0.0 {
        FaceComposition::Erode
    } else {
        FaceComposition::Expand
    };
    if let Goal::Clean { context, .. } = intent {
        let mut constant = true;
        for path in &paths {
            if !constant_path(path, domain, frame)? {
                constant = false;
                break;
            }
        }
        if constant {
            return super::super::clean::Row::new(original, paths, Vec::new(), context)
                .empty()
                .map(Some);
        }
    }
    if options.distance <= 0.0 && !has_area {
        return Ok(Some(Shape::empty_polygon()));
    }
    if paths.is_empty() && chart_paths.is_empty() && point_sites.is_empty() && !has_area {
        return Ok(Some(Shape::empty_polygon()));
    }
    if matches!(intent, Goal::Buffer)
        && paths.is_empty()
        && chart_paths.is_empty()
        && !has_area
        && let [center] = point_sites.as_slice()
    {
        return realize_metric_disk_from_distance(
            *center,
            options.distance,
            resolved,
            space,
            accuracy,
            DiskPolicy::Inscribed,
            budget,
        )
        .map(Some);
    }
    if matches!(intent, Goal::Buffer)
        && let [path] = paths.as_slice()
        && point_sites.is_empty()
        && chart_paths.is_empty()
        && !has_area
    {
        let first = path.nth_coord(0);
        if constant_path(path, domain, frame)? {
            if !matches!(options.side, BufferSide::Both) {
                return Ok(Some(Shape::empty_polygon()));
            }
            return realize_metric_disk_from_distance(
                first.to_xy(),
                options.distance,
                resolved,
                space,
                accuracy,
                DiskPolicy::Inscribed,
                budget,
            )
            .map(Some);
        }
    }
    let radius = DiskRadius::from_parts(options.distance.abs(), 0)?.quotient(metric.geodesic.a)?;
    if matches!(intent, Goal::Buffer)
        && matches!(domain, TopologyDomain::Chart(_))
        && matches!(options.side, BufferSide::Both)
        && metric.spherical_radius().is_some()
        && chart_paths.is_empty()
        && !has_area
    {
        let mut constant = true;
        for path in &paths {
            if !constant_path(path, domain, frame)? {
                constant = false;
                break;
            }
        }
        let mut endpoint_arcs = false;
        if !constant
            && matches!(options.cap, BufferCapStyle::Round)
            && matches!(options.join, crate::geometry::BufferJoinStyle::Round)
            && !radius
                .compare(DiskRadius::from_parts(PI_UPPER * 0.5, 0)?)
                .is_lt()
        {
            endpoint_arcs = true;
            'paths: for path in &paths {
                for index in 0..path.len().wrapping_sub(1) {
                    let pair = [path.nth_coord(index), path.nth_coord(index.wrapping_add(1))];
                    if !Edge::new(pair, domain, frame)?.chart_minor_spherical_support()? {
                        endpoint_arcs = false;
                        break 'paths;
                    }
                }
            }
        }
        if constant || endpoint_arcs {
            let mut centers = point_sites;
            let count = paths.iter().fold(0_usize, |count, path| {
                count.saturating_add(if constant { 1 } else { path.len() })
            });
            centers.reserve(count);
            for path in paths {
                let count = if constant { 1 } else { path.len() };
                centers.extend((0..count).map(|index| path.nth_coord(index).to_xy()));
            }
            // At radius >= π/2, endpoint disks already contain each minor
            // great-circle arc's complete neighborhood. These are actual source
            // vertices; curved affine paths retain their normal-scene owner.
            return disks::buffer(centers, metric, radius, options.distance, accuracy, budget)
                .map(Some);
        }
    }
    let working = metric.unit_surface();
    // Admitted polar normals have bounded native branches even when their
    // enclosing travel balls touch a coordinate pole. A two-sided round
    // neighborhood can supply its vertices as disks in the same native scene.
    let round_join_disks = matches!(options.side, BufferSide::Both)
        && matches!(options.join, crate::geometry::BufferJoinStyle::Round)
        // A full disk at an interior point of a flat- or square-ended line
        // can extend past its ends, even when that point is only a subdivision.
        && (matches!(options.cap, BufferCapStyle::Round)
            || paths.iter().all(|path| path.len() <= 2))
        && (!chart_paths.is_empty() || paths.iter().any(|path| path.len() > 2));
    let mixed_independent = chart_paths.is_empty()
        && !has_area
        && paths.len() > 1
        && paths.iter().all(|path| path.len() == 2);
    let direct_local_joins = matches!(intent, Goal::Buffer)
        && (!matches!(options.side, BufferSide::Both)
            || !matches!(options.join, crate::geometry::BufferJoinStyle::Round)
            || !matches!(options.cap, BufferCapStyle::Round))
        && (!chart_paths.is_empty() || paths.iter().any(|path| path.len() > 2));
    let direct_square = matches!(intent, Goal::Buffer)
        && matches!(options.side, BufferSide::Both)
        && matches!(options.cap, BufferCapStyle::Square)
        && chart_paths.is_empty()
        && !has_area
        && !paths.is_empty()
        && paths.iter().all(|path| path.len() == 2);
    let mut polar_quadrant = matches!(domain, TopologyDomain::Chart(_))
        && metric.geodesic.f >= 0.0
        && (!matches!(options.side, BufferSide::Both)
            || matches!(options.cap, BufferCapStyle::Round | BufferCapStyle::Flat)
            || round_join_disks
            || direct_local_joins
            || direct_square)
        && (!paths.is_empty() || !chart_paths.is_empty())
        && (round_join_disks
            || mixed_independent
            || direct_local_joins
            || direct_square
            || (chart_paths.is_empty() && !has_area && paths.iter().all(|path| path.len() == 2)));
    let mut reaches_pole = false;
    let mut sources_off_poles = true;
    if polar_quadrant {
        if let Some(normal_ball) = crate::crs::normal_radius_lower_bound(&working.geodesic) {
            let principal = principal_radius_lower(normal_ball)?;
            let (significand, exponent) = radius.parts();
            let upper = if radius.is_zero() {
                radius
            } else {
                DiskRadius::from_parts(significand.next_up(), exponent)?
            };
            let points = paths
                .iter()
                .flat_map(|path| (0..path.len()).map(move |index| path.nth_coord(index)))
                .chain(
                    chart_paths
                        .iter()
                        .flat_map(|path| path.curves.iter().flat_map(|curve| curve.points)),
                );
            for point in points {
                sources_off_poles &= point.y.abs() < frame.pole();
                // This is a conservative trigger for the equivalent disk
                // representation, not a new domain or output limit.
                let lower = DiskRadius::from_parts(native_pole_gap_lower(frame, point.y), 0)?
                    .product_radius(principal)?;
                let (significand, exponent) = lower.parts();
                let lower = if lower.is_zero() {
                    lower
                } else {
                    // Two products and their normalization round in the
                    // retained significand; keep this trigger below them.
                    DiskRadius::from_parts(
                        significand.next_down().next_down().next_down(),
                        exponent,
                    )?
                };
                reaches_pole |= !upper.compare(lower).is_lt();
            }
        }
        polar_quadrant &= reaches_pole;
        if round_join_disks || mixed_independent {
            // Pole-crossing cross sections need their own directed-port
            // construction. This mixed path has only off-pole sources.
            polar_quadrant &= sources_off_poles;
        }
    }
    if polar_quadrant && round_join_disks && matches!(options.cap, BufferCapStyle::Square) {
        // Account for the rounded unit tangent and the additions constructing
        // its square corners before using this as a whole-template bound.
        let reach = radius.product(std::f64::consts::SQRT_2 * (1.0 + 64.0 * f64::EPSILON))?;
        for path in &paths {
            let first = path.nth_coord(0);
            let last = path.nth_coord(path.len().wrapping_sub(1));
            if same_position(domain, first, last) {
                continue;
            }
            for center in [first, last] {
                if !admit_disk(center, &working, reach)?
                    || !chart_departure_below(&working, center, reach, std::f64::consts::FRAC_PI_2)?
                {
                    polar_quadrant = false;
                    break;
                }
            }
        }
    }
    let mut mixed_joined = false;
    if polar_quadrant && !round_join_disks && !mixed_independent {
        for path in &chart_paths {
            for &curve in &path.curves {
                let source = Edge::native_chart(curve, frame)?;
                if !source.is_point() && !source.chart_normal_quadrant(&working, radius)? {
                    if direct_local_joins && sources_off_poles {
                        mixed_joined = true;
                    } else {
                        polar_quadrant = false;
                        break;
                    }
                }
            }
        }
        for path in &paths {
            for index in 0..path.len().saturating_sub(1) {
                let points = [path.nth_coord(index), path.nth_coord(index.wrapping_add(1))];
                let source = Edge::new(points, domain, frame)?;
                if !source.is_point() && !source.chart_normal_quadrant(&working, radius)? {
                    if direct_local_joins && sources_off_poles {
                        mixed_joined = true;
                    } else {
                        polar_quadrant = false;
                        break;
                    }
                }
            }
        }
    }
    let round_vertex_disks = polar_quadrant && round_join_disks;
    let mixed_sources = polar_quadrant && (round_join_disks || mixed_independent || mixed_joined);
    let local_joins = direct_local_joins || direct_square;
    let polar_admission = if (round_vertex_disks && matches!(intent, Goal::Clean { .. }))
        || (mixed_sources && local_joins)
    {
        PolarChartAdmission::MixedLocalJoins
    } else if polar_quadrant && local_joins {
        PolarChartAdmission::QuadrantLocalJoins
    } else if mixed_sources {
        PolarChartAdmission::MixedStrips
    } else if polar_quadrant {
        PolarChartAdmission::Quadrant
    } else {
        PolarChartAdmission::Meridian
    };
    let round_disk_ends = polar_quadrant
        && matches!(options.side, BufferSide::Both)
        && matches!(options.cap, BufferCapStyle::Round);
    if local_style_limit(&working)?.is_none_or(|limit| !radius.compare(limit).is_lt()) {
        if matches!(domain, TopologyDomain::Chart(_))
            && (matches!(composition, FaceComposition::Erode)
                || (matches!(intent, Goal::Buffer)
                    && matches!(options.side, BufferSide::Both)
                    && matches!(options.cap, BufferCapStyle::Round)
                    && matches!(options.join, crate::geometry::BufferJoinStyle::Round)))
            && !radius
                .compare(super::super::super::metric_disk::unit_surface_diameter_bound(&working)?)
                .is_lt()
        {
            // Every pair of selected-surface points lies within this bound.
            // The original native owner already distinguished empty support
            // and Full before this positive-neighborhood/complement decision.
            return Ok(Some(if matches!(composition, FaceComposition::Erode) {
                Shape::empty_polygon()
            } else {
                Shape::Polygon(crate::geometry::Polygon::full())
            }));
        }
        return Ok(None);
    }
    let target = accuracy.native_tolerance(radius, radius, metric.geodesic.a)?;
    let disk_radius = DiskRadius::from_ratio(
        options.distance.abs(),
        metric.geodesic.a,
        DiskPolicy::Inscribed,
    )?;
    let edge_count = paths.iter().fold(
        chart_paths.iter().fold(0_usize, |count, path| {
            count.saturating_add(path.curves.len())
        }),
        |count, path| count.saturating_add(path.len().saturating_sub(1)),
    );
    let mut sources = Vec::with_capacity(edge_count);
    let mut requested = match intent {
        Goal::Buffer => None,
        Goal::Clean { side, context } => Some(RequestedSources {
            side,
            context,
            origins: Vec::with_capacity(edge_count),
            ranges: Vec::with_capacity(paths.len()),
        }),
    };
    let mut pole_pairs = Vec::with_capacity(edge_count);
    let mut tangents = Vec::with_capacity(edge_count);
    let mut ranges = Vec::with_capacity(paths.len().saturating_add(chart_paths.len()));
    let mut carriers = ((round_cap_paths != 0 || !chart_paths.is_empty())
        && options.may_consume_strips())
    .then(|| Vec::with_capacity(edge_count));
    let mut disks = Vec::with_capacity(point_sites.len());
    for center in point_sites {
        if matches!(domain, TopologyDomain::Cartesian) && !admit_disk(center, &working, radius)? {
            return Ok(None);
        }
        disks.push(PendingDisk {
            center,
            accuracy: DiskAccuracy::Absolute(target),
        });
    }
    for path in chart_paths {
        let begin = sources.len();
        for curve in path.curves {
            let source = Edge::native_chart(curve, frame)?;
            if source.is_point() {
                continue;
            }
            let quadrant = polar_quadrant
                && (!mixed_sources || source.chart_normal_quadrant(&working, radius)?);
            let Some(admitted) =
                admit_edge(&source, curve.points, &working, radius, quadrant, false)?
            else {
                return Ok(None);
            };
            if round_vertex_disks {
                disks.push(PendingDisk {
                    center: curve.points[0].to_xy(),
                    accuracy: DiskAccuracy::Absolute(target),
                });
            }
            pole_pairs.push(admitted.poles);
            tangents.push(admitted.tangents);
            sources.push(source);
            if let Some(carriers) = &mut carriers {
                carriers.push(CarrierUse::InputEdge(sources.len().wrapping_sub(1)));
            }
        }
        if begin != sources.len() {
            if round_vertex_disks && !path.closed {
                disks.push(PendingDisk {
                    center: sources
                        .last()
                        .expect("a nonempty normalized path has a final source")
                        .sample_xy(1.0)?,
                    accuracy: DiskAccuracy::Absolute(target),
                });
            }
            if let Some(carriers) = &mut carriers {
                bind_normalized_carriers(&sources, begin..sources.len(), path.closed, carriers)?;
            }
            ranges.push(PathFootprint {
                edges: begin..sources.len(),
                closed: path.closed,
                cap: if round_vertex_disks {
                    BufferCapStyle::Flat
                } else {
                    BufferCapStyle::Round
                },
            });
        }
    }
    for (owner, path) in paths.iter().enumerate() {
        let begin = sources.len();
        let closed = same_position(
            domain,
            path.nth_coord(0),
            path.nth_coord(path.len().wrapping_sub(1)),
        );
        let planar_round_neighborhood = matches!(domain, TopologyDomain::Cartesian)
            && matches!(intent, Goal::Buffer)
            && options.distance > 0.0
            && matches!(options.side, BufferSide::Both)
            && (closed || matches!(options.cap, BufferCapStyle::Round))
            && (path.len() <= 2 || matches!(options.join, crate::geometry::BufferJoinStyle::Round));
        for index in 0..path.len().saturating_sub(1) {
            let points = [path.nth_coord(index), path.nth_coord(index.wrapping_add(1))];
            let source = Edge::new(points, domain, frame)?;
            if source.is_point() {
                continue;
            }
            if matches!(domain, TopologyDomain::Cartesian) {
                admit_planar_longitude_span([points[0].x, points[1].x], frame)?;
            }
            let quadrant = polar_quadrant
                && (!mixed_sources || source.chart_normal_quadrant(&working, radius)?);
            let Some(domain) = admit_edge(
                &source,
                points,
                &working,
                radius,
                quadrant,
                planar_round_neighborhood,
            )?
            else {
                return Ok(None);
            };
            pole_pairs.push(domain.poles);
            tangents.push(domain.tangents);
            sources.push(source);
            if let Some(requested) = &mut requested {
                requested.origins.push(Source {
                    owner,
                    segment: index,
                });
            }
            if let Some(carriers) = &mut carriers {
                carriers.push(CarrierUse::InputEdge(sources.len().wrapping_sub(1)));
            }
        }
        if let Some(requested) = &mut requested {
            requested.ranges.push(begin..sources.len());
        }
        if begin == sources.len() {
            if !matches!(options.side, BufferSide::Both) {
                continue;
            }
            let center = path.nth_coord(0).to_xy();
            if matches!(domain, TopologyDomain::Cartesian)
                && requested.is_none()
                && !admit_disk(center, &working, radius)?
            {
                return Ok(None);
            }
            disks.push(PendingDisk {
                center,
                accuracy: DiskAccuracy::Absolute(target),
            });
            continue;
        }
        let disk_ends = round_disk_ends || (round_vertex_disks && owner < round_cap_paths);
        if round_vertex_disks {
            let first = usize::from(!closed && !disk_ends);
            let end = path.len().saturating_sub(usize::from(closed || !disk_ends));
            disks.extend((first..end).map(|index| PendingDisk {
                center: path.nth_coord(index).to_xy(),
                accuracy: DiskAccuracy::Absolute(target),
            }));
        } else if disk_ends {
            disks.extend(
                [
                    path.nth_coord(0),
                    path.nth_coord(path.len().wrapping_sub(1)),
                ]
                .map(|point| PendingDisk {
                    center: point.to_xy(),
                    accuracy: DiskAccuracy::Absolute(target),
                }),
            );
        }
        if owner < round_cap_paths
            && let Some(carriers) = &mut carriers
        {
            bind_normalized_carriers(&sources, begin..sources.len(), closed, carriers)?;
        }
        ranges.push(PathFootprint {
            edges: begin..sources.len(),
            closed,
            cap: if disk_ends {
                BufferCapStyle::Flat
            } else if owner < round_cap_paths {
                BufferCapStyle::Round
            } else {
                options.cap
            },
        });
    }
    if requested.is_some() && matches!(domain, TopologyDomain::Cartesian) {
        for disk in &disks {
            if !admit_disk(disk.center, &working, radius)? {
                return Ok(None);
            }
        }
    }
    if sources.is_empty() && disks.is_empty() && !has_area {
        return Ok(Some(Shape::empty_polygon()));
    }
    let mut program = CurveProgram::<Planning>::new(
        &sources,
        GeographicTravel::new(&working, space.model(), budget.operation()),
        radius,
        domain,
    );
    let requested_side = requested.as_ref().map(|request| request.side);
    let publication = if let Some(RequestedSources {
        side,
        context,
        origins,
        ranges: raw_ranges,
    }) = requested
    {
        let normals: Vec<_> = (0..sources.len())
            .map(|source| program.requested_normal(source, side))
            .collect();
        let mut walks = Vec::with_capacity(paths.len());
        for (path, range) in paths.iter().zip(raw_ranges) {
            let closed = same_position(
                domain,
                path.nth_coord(0),
                path.nth_coord(path.len().wrapping_sub(1)),
            );
            let Some(walk) = super::super::raw::prepare_walk(
                &mut program,
                &normals,
                |source| {
                    #[expect(
                        clippy::indexing_slicing,
                        reason = "requested walk ranges use original source edge ordinals in this tangent column"
                    )]
                    let [start, _] = tangents[source];
                    start
                },
                range,
                closed,
                side,
                &super::GeographicOffsetOptions {
                    distance: if matches!(side, super::super::curves::NormalSide::Right) {
                        -options.distance
                    } else {
                        options.distance
                    },
                    join: options.join,
                    miter_limit: options.miter_limit,
                    tolerance: options.tolerance,
                },
                target,
            )?
            else {
                return Ok(None);
            };
            walks.push(walk);
        }
        program.condition_polar_chart_curves()?;
        if !program.admits_affine_raw(polar_admission)? {
            return Ok(None);
        }
        Publication::Clean {
            row: super::super::clean::Row::new(original, paths, origins, context),
            walks,
        }
    } else {
        drop(paths);
        Publication::Buffer {
            composition,
            minimum_coordinates: if matches!(composition, FaceComposition::Erode) {
                0
            } else {
                MIN_FINITE_AREAL_COORDINATES
            },
        }
    };
    let Some(patches) = prepare_footprints(
        &mut program,
        FootprintSources {
            pole_pairs: &pole_pairs,
            tangents: &tangents,
            carriers: carriers.as_deref(),
            paths: ranges,
        },
        &options,
        requested_side,
        round_vertex_disks,
        |incoming, outgoing| {
            Ok(carriers.as_ref().is_some_and(|keys| {
                #[expect(
                    clippy::indexing_slicing,
                    reason = "both incident source edges name keys in the aligned carrier census"
                )]
                let [a, b] = [incoming, outgoing].map(|source| keys[source]);
                matches!(a, CarrierUse::Areal(_)) && a == b
            }))
        },
    )?
    else {
        return Ok(None);
    };
    drop(carriers);
    drop(tangents);
    drop(pole_pairs);
    if matches!(domain, TopologyDomain::Chart(_)) {
        program.condition_polar_chart_curves()?;
        if !program.admits_affine_raw(polar_admission)? {
            return Ok(None);
        }
        return chart::render(
            program.finish(ProgramUse::Footprint)?,
            &patches,
            &mut disks,
            disk_radius,
            target,
            chart_area.as_ref(),
            &publication,
            budget,
        )
        .map(Some);
    }
    for ball in program.local_travel_bounds() {
        let (center, reach) = ball?;
        for pole in [-frame.pole(), frame.pole()] {
            let lower =
                point_distance_bounds(&working, center, Point::new_raw_xy(center.x, pole))?.lower;
            if !reach.compare(DiskRadius::from_parts(lower, 0)?).is_lt() {
                return Ok(None);
            }
        }
    }
    render(
        program.finish(ProgramUse::Footprint)?,
        &patches,
        &mut disks,
        disk_radius,
        target,
        &area,
        &publication,
        budget,
    )
    .map(Some)
}

/// Whether one admitted affine path has only physically constant intervals.
fn constant_path(
    path: &crate::geometry::CoordSeq,
    domain: TopologyDomain,
    frame: crate::geographic::GeographicFrame,
) -> Result<bool> {
    let first = path.nth_coord(0);
    for index in 1..path.len() {
        if !Edge::new([first, path.nth_coord(index)], domain, frame)?.is_point() {
            return Ok(false);
        }
    }
    Ok(true)
}

/// Bind maximal directed straight runs of actual normalized polygon support.
///
/// These are positive geometric supplies after polygon union, not raw Ring
/// occurrences or field roots. Separate normalized paths and original Line
/// inputs remain independent even when their geometry coincides.
fn bind_normalized_carriers(
    sources: &[Edge<'_>],
    range: std::ops::Range<usize>,
    closed: bool,
    keys: &mut [CarrierUse],
) -> Result<()> {
    let start = range.start;
    #[expect(
        clippy::indexing_slicing,
        reason = "the supplied part range was enrolled in both original sources and its aligned carrier column"
    )]
    let (sources, keys) = (&sources[range.clone()], &mut keys[range]);
    let Some((first_key, rest)) = keys.split_first_mut() else {
        debug_assert!(
            !closed,
            "a normalized closed path supplies at least one edge"
        );
        return Ok(());
    };
    let mut carrier = start;
    *first_key = CarrierUse::Areal(carrier);
    for (offset, ([first, last], key)) in sources.array_windows::<2>().zip(rest).enumerate() {
        if !first.continues_affine(last)? {
            carrier = start.wrapping_add(offset).wrapping_add(1);
        }
        *key = CarrierUse::Areal(carrier);
    }
    if closed {
        let first = sources.first().expect("a closed path has a first source");
        let last = sources.last().expect("a closed path has a last source");
        if last.continues_affine(first)? {
            let first = *first_key;
            let last = CarrierUse::Areal(carrier);
            *first_key = last;
            for key in keys.iter_mut().skip(1).take_while(|key| **key == first) {
                *key = last;
            }
        }
    }
    Ok(())
}

/// Admit one complete disk without crossing a geographic pole in its literal sheet.
fn admit_disk(center: Point, metric: &GeodesicMetric, radius: DiskRadius) -> Result<bool> {
    for pole in [-metric.frame.pole(), metric.frame.pole()] {
        let lower = point_distance_bounds(metric, center, Point::new_raw_xy(center.x, pole))?.lower;
        if !radius.compare(DiskRadius::from_parts(lower, 0)?).is_lt() {
            return Ok(false);
        }
    }
    Ok(true)
}

/// Endpoint tangents and excluded poles after whole-interval travel admission.
struct EdgeDomain {
    poles: [Point; 2],
    tangents: [[f64; 2]; 2],
}

/// Conservative physical angle between an admitted latitude and its pole.
///
/// An unrecognized unit's native pole is the rounded quotient of a binary64
/// quarter turn by its held factor. Its product with that factor can differ
/// from the mathematical quarter turn by at most four binary64 epsilons,
/// including a subnormal native pole. Conventional axes own an exact native
/// quarter-turn anchor and need no such subtraction. This only selects the
/// conservative scene path; it does not move or collapse a coordinate.
fn native_pole_gap_lower(frame: crate::geographic::GeographicFrame, latitude: f64) -> f64 {
    const HELD_FACTOR_POLE_ANCHOR_ERROR: f64 = 4.0 * f64::EPSILON;

    let gap = (frame.pole() - latitude.abs()).next_down().max(0.0);
    let unit = frame.latitude_radians_per_unit().next_down();
    let angular = (gap * unit).next_down().max(0.0);
    if frame.latitude_unit().recognized_period().is_some() {
        angular
    } else {
        (angular - HELD_FACTOR_POLE_ANCHOR_ERROR)
            .next_down()
            .max(0.0)
    }
}

/// Admit one complete source normal strip and the endpoint travel balls.
///
/// A round neighborhood selects the complete endpoint disks, so proven pole
/// reach is a Planar representation conflict. Other travel balls only bound
/// templates; insufficient clearance alone does not prove such a conflict.
fn admit_edge(
    source: &Edge<'_>,
    points: [Point; 2],
    metric: &GeodesicMetric,
    radius: DiskRadius,
    polar_quadrant: bool,
    planar_round_neighborhood: bool,
) -> Result<Option<EdgeDomain>> {
    let frame = metric.frame;
    let native_meridian =
        source.chart_curve().is_some() && metric.geodesic.f >= 0.0 && source.affine_meridian()?;
    // Monotone affine latitude supplies whole-interval pole clearance. Native
    // sphere/oblate meridians instead use their actual carrier-pole exclusion;
    // carried caps/corners retain their complete template travel bounds.
    let mut poles = [(Point::new_raw_xy(0.0, 0.0), f64::INFINITY); 2];
    if !native_meridian && !polar_quadrant {
        for point in points {
            for (witness, pole) in poles.iter_mut().zip([-frame.pole(), frame.pole()]) {
                let bounds =
                    point_distance_bounds(metric, point, Point::new_raw_xy(point.x, pole))?;
                if planar_round_neighborhood
                    && bounds.upper.is_finite()
                    && !radius
                        .compare(DiskRadius::from_parts(bounds.upper, 0)?)
                        .is_lt()
                {
                    return Err(GeometryErrorKind::message(
                        "physical buffer reaches a pole outside its Planar longitude sheet; \
                         use to_space() to select geographic geometry",
                    ));
                }
                let lower = bounds.lower;
                if !radius.compare(DiskRadius::from_parts(lower, 0)?).is_lt() {
                    return Ok(None);
                }
                witness.0 = Point::new_raw_xy(points[0].x, pole);
                witness.1 = witness.1.min(lower);
            }
        }
    }
    let exclusions = if polar_quadrant {
        let latitude = if same_topological_coordinate(points[0].y, 0.0) {
            points[1].y
        } else {
            points[0].y
        };
        let pole = -frame.pole().copysign(latitude);
        let point = Point::new_raw_xy(points[0].x, pole);
        let mut lower = f64::INFINITY;
        for source in points {
            lower = lower.min(point_distance_bounds(metric, source, point)?.lower);
        }
        [(point, lower); 2]
    } else if source.affine_meridian()? {
        let Some(exclusions) = source.normal_exclusions(metric, radius.scaled(1.0))? else {
            return Ok(None);
        };
        exclusions
    } else {
        let Some(limit) = source.literal_normal_limit(metric)? else {
            return Ok(None);
        };
        if !radius.compare(limit).is_lt() {
            return Ok(None);
        }
        poles
    };
    for (_, lower) in exclusions {
        if !lower.is_finite()
            || lower <= 0.0
            || !radius.compare(DiskRadius::from_parts(lower, 0)?).is_lt()
        {
            return Ok(None);
        }
    }
    Ok(Some(EdgeDomain {
        poles: exclusions.map(|(point, _)| point),
        tangents: [
            source
                .tangent_at(metric, &ExactRational::zero(), points[0])?
                .expect("a nonconstant angular source has an endpoint tangent"),
            source
                .tangent_at(metric, &ExactRational::one(), points[1])?
                .expect("a nonconstant angular source has an endpoint tangent"),
        ],
    }))
}

/// Publish complete bounded positive primitives, refining actual source intervals.
///
/// Every contour retains whole program curves and their source intervals, even
/// when their current encoded segments coincide. A repeated encoded image is
/// not a stopping condition: a later source observation may reveal an extremum.
fn render(
    mut program: CurveProgram<'_, '_>,
    patches: &[FootprintPatch],
    disks: &mut [PendingDisk],
    disk_radius: DiskRadius,
    target: f64,
    area: &[Segment],
    publication: &Publication<'_, '_, '_>,
    budget: &mut ExpansionBudget,
) -> Result<Shape> {
    let frame = program.metric().frame;
    let composition = publication.composition();
    let radius = program.radius();
    let maximum_local = local_style_limit(program.metric())?
        .expect("a literal scene admits its local travel domain before rendering");
    let disk_minimum = disks.len().saturating_mul(CAP_OBSERVATION_SITES);
    let publication_floor = match publication {
        Publication::Buffer {
            minimum_coordinates,
            ..
        } => *minimum_coordinates,
        Publication::Clean { .. } => 0,
    };
    let mut refinement =
        CapacityRefinement::new(program.minimum_sites().saturating_add(disk_minimum));
    let roles = patches
        .iter()
        .any(|patch| matches!(patch.role, PatchRole::Clip { .. }))
        .then(|| {
            let mut roles = Vec::with_capacity(
                1_usize
                    .saturating_add(patches.len())
                    .saturating_add(disks.len()),
            );
            // One aggregate channel describes the native selected original area.
            roles.push(PatchRole::Original { component: 0 });
            roles.extend(patches.iter().map(|patch| {
                match &patch.role {
                    PatchRole::Support => PatchRole::Support,
                    PatchRole::ComplementSupport => PatchRole::ComplementSupport,
                    PatchRole::Original { component } => PatchRole::Original {
                        component: component.wrapping_add(1),
                    },
                    PatchRole::Clip { targets } => PatchRole::Clip {
                        targets: targets
                            .iter()
                            .map(|target| target.wrapping_add(1))
                            .collect(),
                    },
                }
            }));
            roles.extend(std::iter::repeat_n(PatchRole::Support, disks.len()));
            roles
        });
    loop {
        let capacity = budget
            .proposal_capacity(program.minimum_sites())
            .reserve(refinement.held().min(budget.remaining()))?;
        let proposal = program.propose(target, capacity)?;
        let mut observed = proposal.observed_sites();
        let InputContours { arcs, rings } = proposal.contours(
            patches.iter().map(|patch| patch.boundary.as_slice()),
            CurveView::Original,
        );
        let requested = match publication {
            Publication::Buffer { .. } => None,
            Publication::Clean { walks, .. } => {
                Some(proposal.contours(walks.iter().map(Vec::as_slice), CurveView::Requested))
            },
        };
        drop(proposal);
        let mut inputs = Vec::with_capacity(arcs.len().saturating_add(area.len()));
        inputs.extend(area.iter().copied().map(|segment| (segment, Binding::Area)));
        let mut arcs = arcs.into_iter();
        let mut ring_count = rings.len();
        for (ring, range) in rings.iter().enumerate() {
            for _ in 0..range.len() {
                let (points, span) = arcs
                    .next()
                    .expect("ring ranges partition source observations");
                inputs.push((
                    Segment {
                        start: XY::new(points[0].x, points[0].y),
                        end: XY::new(points[1].x, points[1].y),
                    },
                    Binding::Footprint {
                        source: BoundarySource::Curve(span),
                        ring,
                    },
                ));
            }
        }
        debug_assert_eq!(arcs.len(), 0);
        let mut optional = observed.saturating_sub(program.minimum_sites());
        for (disk, pending) in disks.iter().enumerate() {
            // Absolute targets are already in this same unit-surface metric.
            // The disk owner alone qualifies the inscribed boundary; its
            // temporary closing occurrence is not publication credit.
            let proposal = propose_geographic_cap(
                pending.center,
                disk_radius,
                radius,
                maximum_local,
                program.metric(),
                GeometryModel::Planar,
                pending.accuracy,
                DiskPolicy::Inscribed,
                CapProposalPurpose::Comparison {
                    held: refinement.held().saturating_add(optional),
                },
                budget,
            )?;
            let coordinates = proposal.boundary();
            let count = coordinates.len().wrapping_sub(1);
            let observations = proposal.observations.max(CAP_OBSERVATION_SITES);
            observed = observed.saturating_add(observations);
            optional = optional.saturating_add(observations.saturating_sub(CAP_OBSERVATION_SITES));
            let ring = ring_count;
            ring_count = ring_count.wrapping_add(1);
            inputs.reserve(count);
            for ordinal in 0..count {
                let start = coordinates.nth_coord(ordinal);
                let end = coordinates.nth_coord(ordinal.wrapping_add(1));
                inputs.push((
                    Segment {
                        start: XY::new(start.x, start.y),
                        end: XY::new(end.x, end.y),
                    },
                    Binding::Footprint {
                        source: BoundarySource::Disk(disk),
                        ring,
                    },
                ));
            }
        }
        if let Some(requested) = requested {
            super::super::clean::append_requested(
                &mut inputs,
                requested,
                TopologyDomain::Cartesian,
                |points, request| {
                    (
                        Segment {
                            start: XY::new(points[0].x, points[0].y),
                            end: XY::new(points[1].x, points[1].y),
                        },
                        Binding::Requested(request),
                    )
                },
            );
        }
        let bindings: Vec<_> = inputs.iter().map(|(_, binding)| *binding).collect();
        let drawing = DerivedPlanarDrawing::build(inputs, budget.operation())?;
        let orientation = frame.orientation();
        let positive = orientation.longitude_east() == orientation.latitude_north();
        let valid = simple_rings(&drawing, ring_count, positive, |binding| {
            binding.primitive()
        });
        let all_valid = valid.iter().all(|&valid| valid);
        if all_valid {
            let sign = if positive { 1 } else { -1 };
            let faces = roles.as_ref().map_or_else(
                || {
                    super::super::super::winding::region::face_windings(&drawing, |binding| {
                        match binding {
                            Binding::Area => [1, 0],
                            Binding::Footprint { .. } => [0, sign],
                            Binding::Requested(_) => [0, 0],
                        }
                    })
                    .into_iter()
                    .map(|[source, footprint]| composition.selected(source > 0, footprint > 0))
                    .collect()
                },
                |roles| {
                    planar_patch_faces(&drawing, roles, composition, |binding| match binding {
                        Binding::Area => Some((0, 1)),
                        Binding::Footprint { ring, .. } => Some((ring.wrapping_add(1), sign)),
                        Binding::Requested(_) => None,
                    })
                },
            );
            if let Publication::Clean { row, .. } = publication {
                let selected = row.select(&drawing, &faces, &bindings)?;
                let count = selected.coordinate_count();
                if count > budget.remaining() && refinement.coarsen(observed, count, budget) {
                    continue;
                }
                return row.publish(selected, &program, budget);
            }
            let selected =
                super::super::super::winding::region::select(&drawing, faces, budget.operation())?;
            let count = selected.coordinate_count();
            if count != 0 || matches!(composition, FaceComposition::Erode) {
                if count > budget.remaining() && refinement.coarsen(observed, count, budget) {
                    continue;
                }
                let mut extents = BTreeMap::<usize, [f64; 2]>::new();
                for (component, point) in selected.component_points() {
                    let extent = extents.entry(component).or_insert([point.x, point.x]);
                    extent[0] = extent[0].min(point.x);
                    extent[1] = extent[1].max(point.x);
                }
                for (_, extent) in extents {
                    admit_planar_longitude_span(extent, frame)?;
                }
                return selected
                    .publish(
                        super::super::super::winding::region::Publication::Generated,
                        budget,
                    )
                    .map(polygon_parts_to_shape);
            }
        }
        let changed = budget.with_reserved(publication_floor, |work| {
            let mut changed = false;
            let mut refine_disks = vec![false; disks.len()];
            for binding in &bindings {
                if let Binding::Footprint { source, ring } = *binding {
                    #[expect(
                        clippy::indexing_slicing,
                        reason = "the footprint binding owns a ring in the validity census"
                    )]
                    let ring_valid = valid[ring];
                    if ring_valid && !all_valid {
                        continue;
                    }
                    match source {
                        BoundarySource::Curve(span) => {
                            changed |= program.refine_geometry(span, work)?;
                        },
                        BoundarySource::Disk(disk) => {
                            super::mark_disk_for_refinement(&mut refine_disks, disk);
                        },
                    }
                }
            }
            for (disk, refine) in disks.iter_mut().zip(refine_disks) {
                if refine {
                    changed |= disk.refine(radius.scaled(1.0));
                }
            }
            Ok(changed)
        })?;
        // Source-driven primitives include a whole [0,1] curve and contours
        // preserve every consecutive source interval, including zero segments.
        // Fewer than the row's finite work limit cannot tile even [1/2,1] with
        // adjacent binary64 parameters. At least one new midpoint must remain;
        // mandatory knots already present cannot lie inside a proposal interval.
        // Those charged insertions and the disk producer's strictly decreasing
        // finite target sequence bound refinement without interpreting a
        // temporary sampled-image plateau as model incompatibility.
        if !changed {
            // Only producer-owned disk targets can exhaust before a full
            // source interval does. No complete native selection was accepted.
            return Err(unrepresentable(budget.operation()));
        }
        refinement = CapacityRefinement::new(program.minimum_sites().saturating_add(disk_minimum));
    }
}

/// Positive encoded areal cycle after computational backtracks cancel.
fn simple_rings<B>(
    drawing: &DerivedPlanarDrawing<B>,
    ring_count: usize,
    positive: bool,
    label: impl Fn(&B) -> Option<usize>,
) -> Vec<bool> {
    let cells = drawing.cells();
    let mut valid = super::super::drawing::simple_cycles(drawing, ring_count, &label);
    let mut areas: Vec<_> = std::iter::repeat_with(ExactSum::zero)
        .take(ring_count)
        .collect();
    // A coarsened simple cycle can reverse before it visibly self-intersects.
    // Each positive primitive must retain its own physical orientation; otherwise
    // its negative winding could consume support from a different primitive.
    for span in 0..cells.span_count() {
        let [start, end] = cells.span_nodes(span);
        let start = drawing.point(start);
        let end = drawing.point(end);
        for use_ in drawing.span_uses(span) {
            let Some(ring) = label(drawing.binding(use_.input)) else {
                continue;
            };
            let (start, end) = if use_.reversed {
                (end, start)
            } else {
                (start, end)
            };
            #[expect(
                clippy::indexing_slicing,
                reason = "the input binding labels its ring in the same winding census"
            )]
            let area = &mut areas[ring];
            area.add_product(start.x, end.y);
            area.subtract_product(start.y, end.x);
        }
    }
    for (valid, area) in valid.iter_mut().zip(areas) {
        *valid &= if positive {
            area.ordering().is_gt()
        } else {
            area.ordering().is_lt()
        };
    }
    valid
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::crs::frame::Frame;
    use crate::geometry::{BufferJoinStyle, GeodesicMetric as _};

    #[test]
    fn literal_disk_admission_retains_native_pole_clearance() {
        let unit = crate::geographic::AngularFactor::try_new("test angle", 0.11).unwrap();
        let frame = crate::geographic::GeographicFrame::try_new(unit, unit, 0.0).unwrap();
        let metric = GeodesicMetric::from_retained("native angle", frame, 1.0, 0.0, None).unwrap();
        let center = Point::new_raw_xy(0.0, frame.pole().next_down());
        let pole = Point::new_raw_xy(0.0, frame.pole());
        let clearance = point_distance_bounds(&metric, center, pole).unwrap();
        assert!(clearance.lower > 0.0);
        let radius = DiskRadius::from_parts(clearance.lower * 0.5, 0).unwrap();
        assert!(admit_disk(center, &metric, radius).unwrap());
    }

    #[rstest::rstest]
    #[case::north(1.0)]
    #[case::south(-1.0)]
    fn native_pole_trigger_bounds_held_factor_anchor_error(#[case] sign: f64) {
        let unit = crate::geographic::AngularFactor::try_new("test angle", 0.11).unwrap();
        let frame = crate::geographic::GeographicFrame::try_new(unit, unit, 0.0).unwrap();
        let mut latitude = frame.pole();
        for (index, true_colatitude) in [
            (1, 1.598_867_764_622_721_5e-16),
            (5, 9.414_837_857_983_824e-16),
        ] {
            latitude =
                (0..if index == 1 { 1 } else { 4 }).fold(latitude, |value, _| value.next_down());
            let old = (frame.pole() - latitude) * frame.latitude_radians_per_unit();
            assert!(old > true_colatitude);
            assert!(native_pole_gap_lower(frame, sign * latitude) <= true_colatitude);
        }
    }

    #[test]
    fn native_pole_trigger_keeps_conventional_degree_separation() {
        let frame = crate::geographic::GeographicFrame::crs84();
        let lower = native_pole_gap_lower(frame, 80.0);
        assert!(lower <= 10.0_f64.to_radians());
        assert!(lower > 9.99_f64.to_radians());
    }

    #[rstest::rstest]
    #[case::sphere(0.0)]
    #[case::oblate(1.0 / 298.257_223_563)]
    #[cfg_attr(miri, ignore = "PROJ metric construction")]
    fn regional_oblique_chart_uses_its_native_physical_scene(#[case] flattening: f64) {
        let metric = GeodesicMetric::from_retained(
            "OGC:CRS84",
            crate::geographic::GeographicFrame::crs84(),
            1.0,
            flattening,
            None,
        )
        .unwrap();
        let working = metric.unit_surface();
        let radius = DiskRadius::from_parts(0.12, 0).unwrap();
        let endpoint = Point::new_raw_xy(1.0, 80.0);
        assert!(working.segment_length(endpoint, Point::new_raw_xy(1.0, 90.0)) > 0.12);
        assert!(
            !super::super::super::curves::chart_departure_below(
                &working,
                endpoint,
                radius,
                std::f64::consts::FRAC_PI_4,
            )
            .unwrap()
        );
        assert!(
            super::super::super::curves::chart_departure_below(
                &working,
                endpoint,
                radius,
                std::f64::consts::FRAC_PI_2,
            )
            .unwrap()
        );
        let resolved = ResolvedMetric::Geodesic(metric);
        let space = Space::new(Frame::Crs("OGC:CRS84".into()), GeometryModel::Chart).unwrap();
        let source = crate::io::parse_wkt("LINESTRING(0 70,1 80)").unwrap();
        let result = buffer(
            &source,
            &resolved,
            &space,
            GeographicBufferOptions {
                distance: 0.12,
                cap: BufferCapStyle::Round,
                join: BufferJoinStyle::Round,
                miter_limit: 5.0,
                side: BufferSide::Both,
                tolerance: Some(0.001),
            },
            &mut ExpansionBudget::new("buffer", "tolerance"),
        )
        .unwrap()
        .expect("the admitted regional Chart construction uses its native owner");
        assert!(!result.is_empty());
    }

    #[rstest::rstest]
    #[case::sphere_near_pole(0.0, "LINESTRING(0 80,1 85)")]
    #[case::sphere_equator_start(0.0, "LINESTRING(0 0,1 85)")]
    #[case::oblate_near_pole(1.0 / 298.257_223_563, "LINESTRING(0 80,1 85)")]
    #[case::oblate_equator_start(1.0 / 298.257_223_563, "LINESTRING(0 0,1 85)")]
    #[cfg_attr(miri, ignore = "PROJ metric construction")]
    fn oblique_chart_round_end_can_include_a_pole(#[case] flattening: f64, #[case] input: &str) {
        let metric = GeodesicMetric::from_retained(
            "OGC:CRS84",
            crate::geographic::GeographicFrame::crs84(),
            1.0,
            flattening,
            None,
        )
        .unwrap();
        let frame = metric.frame;
        let resolved = ResolvedMetric::Geodesic(metric);
        let space = Space::new(Frame::Crs("OGC:CRS84".into()), GeometryModel::Chart).unwrap();
        let source = crate::io::parse_wkt(input).unwrap();
        let result = buffer(
            &source,
            &resolved,
            &space,
            GeographicBufferOptions {
                distance: 0.1,
                cap: BufferCapStyle::Round,
                join: BufferJoinStyle::Round,
                miter_limit: 5.0,
                side: BufferSide::Both,
                tolerance: Some(0.001),
            },
            &mut ExpansionBudget::new("buffer", "tolerance"),
        )
        .unwrap()
        .expect("the local pole-containing cap has a native Chart scene");
        let native = crate::geometry::NativeChartSource::build(&result, frame).unwrap();
        assert!(
            native
                .query()
                .unwrap()
                .covers(Point::new_raw_xy(0.0, 90.0))
                .unwrap()
        );
        for side in [BufferSide::Both, BufferSide::Left, BufferSide::Right] {
            let flat = buffer(
                &source,
                &resolved,
                &space,
                GeographicBufferOptions {
                    distance: 0.1,
                    cap: BufferCapStyle::Flat,
                    join: BufferJoinStyle::Round,
                    miter_limit: 5.0,
                    side,
                    tolerance: Some(0.001),
                },
                &mut ExpansionBudget::new("buffer", "tolerance"),
            )
            .unwrap()
            .expect("local flat and sided strips use the native Chart scene");
            let native = crate::geometry::NativeChartSource::build(&flat, frame).unwrap();
            assert!(
                !native
                    .query()
                    .unwrap()
                    .covers(Point::new_raw_xy(0.0, 90.0))
                    .unwrap()
            );
        }
        let context = SourceArcContext::new(TopologyDomain::Chart(frame), None);
        let controls = || super::super::GeographicOffsetOptions {
            distance: 0.1,
            join: BufferJoinStyle::Round,
            miter_limit: 5.0,
            tolerance: Some(0.001),
        };
        let raw = super::super::super::raw::geographic_raw_offset(
            &source,
            &resolved,
            &space,
            controls(),
            &context,
            &mut ExpansionBudget::new("offset_curve", "tolerance"),
        )
        .unwrap()
        .expect("the requested original normal is admitted");
        assert!(!raw.is_empty());
        let clean = super::super::super::geographic_clean_offset(
            &source,
            &resolved,
            &space,
            controls(),
            &context,
            &mut ExpansionBudget::new("offset_curve", "tolerance"),
        )
        .unwrap()
        .expect("the same native disk footprint admits Clean");
        assert!(!clean.is_empty());
    }

    #[rstest::rstest]
    #[case::sphere_round(0.0, BufferCapStyle::Round)]
    #[case::sphere_flat(0.0, BufferCapStyle::Flat)]
    #[case::sphere_square(0.0, BufferCapStyle::Square)]
    #[case::oblate_round(1.0 / 298.257_223_563, BufferCapStyle::Round)]
    #[case::oblate_flat(1.0 / 298.257_223_563, BufferCapStyle::Flat)]
    #[case::oblate_square(1.0 / 298.257_223_563, BufferCapStyle::Square)]
    #[cfg_attr(miri, ignore = "PROJ metric construction")]
    fn joined_chart_round_vertex_disk_can_include_a_pole(
        #[case] flattening: f64,
        #[case] cap: BufferCapStyle,
    ) {
        let metric = GeodesicMetric::from_retained(
            "OGC:CRS84",
            crate::geographic::GeographicFrame::crs84(),
            1.0,
            flattening,
            None,
        )
        .unwrap();
        let frame = metric.frame;
        let resolved = ResolvedMetric::Geodesic(metric);
        let space = Space::new(Frame::Crs("OGC:CRS84".into()), GeometryModel::Chart).unwrap();
        let source = crate::io::parse_wkt("LINESTRING(0 80,1 85,2 80)").unwrap();
        let result = buffer(
            &source,
            &resolved,
            &space,
            GeographicBufferOptions {
                distance: 0.1,
                cap,
                join: BufferJoinStyle::Round,
                miter_limit: 5.0,
                side: BufferSide::Both,
                tolerance: Some(0.001),
            },
            &mut ExpansionBudget::new("buffer", "tolerance"),
        )
        .unwrap()
        .expect("the local joined round footprint uses its native Chart scene");
        let native = crate::geometry::NativeChartSource::build(&result, frame).unwrap();
        let query = native.query().unwrap();
        assert!(query.covers(Point::new_raw_xy(0.0, 90.0)).unwrap());
        assert_eq!(
            query.covers(Point::new_raw_xy(0.0, 77.0)).unwrap(),
            !matches!(cap, BufferCapStyle::Flat)
        );
    }

    #[rstest::rstest]
    #[case::sphere(0.0)]
    #[case::oblate(1.0 / 298.257_223_563)]
    #[cfg_attr(miri, ignore = "native geographic topology")]
    fn flat_chart_line_does_not_gain_a_disk_at_a_collinear_station(#[case] flattening: f64) {
        let metric = GeodesicMetric::from_retained(
            "OGC:CRS84",
            crate::geographic::GeographicFrame::crs84(),
            1.0,
            flattening,
            None,
        )
        .unwrap();
        let frame = metric.frame;
        let resolved = ResolvedMetric::Geodesic(metric);
        let space = Space::new(Frame::Crs("OGC:CRS84".into()), GeometryModel::Chart).unwrap();
        for input in ["LINESTRING(0 89,0 88.8)", "LINESTRING(0 89,0 88.9,0 88.8)"] {
            let source = crate::io::parse_wkt(input).unwrap();
            let result = buffer(
                &source,
                &resolved,
                &space,
                GeographicBufferOptions {
                    distance: 0.1,
                    cap: BufferCapStyle::Flat,
                    join: BufferJoinStyle::Round,
                    miter_limit: 5.0,
                    side: BufferSide::Both,
                    tolerance: Some(0.001),
                },
                &mut ExpansionBudget::new("buffer", "tolerance"),
            )
            .unwrap()
            .expect("the flat meridian strip has a native Chart scene");
            let native = crate::geometry::NativeChartSource::build(&result, frame).unwrap();
            let query = native.query().unwrap();
            assert!(query.covers(Point::new_raw_xy(0.0, 88.9)).unwrap());
            assert!(!query.covers(Point::new_raw_xy(0.0, 90.0)).unwrap());
        }
    }

    #[rstest::rstest]
    #[case::sphere(0.0)]
    #[case::oblate(1.0 / 298.257_223_563)]
    #[cfg_attr(miri, ignore = "native geographic topology")]
    fn square_chart_end_retains_a_natural_tangent_pole(#[case] flattening: f64) {
        let metric = GeodesicMetric::from_retained(
            "OGC:CRS84",
            crate::geographic::GeographicFrame::crs84(),
            1.0,
            flattening,
            None,
        )
        .unwrap();
        let frame = metric.frame;
        let distance =
            metric.segment_length(Point::new_raw_xy(0.0, 85.0), Point::new_raw_xy(0.0, 90.0));
        let resolved = ResolvedMetric::Geodesic(metric);
        let space = Space::new(Frame::Crs("OGC:CRS84".into()), GeometryModel::Chart).unwrap();
        let source = crate::io::parse_wkt("LINESTRING(0 80,0 85)").unwrap();
        let result = buffer(
            &source,
            &resolved,
            &space,
            GeographicBufferOptions {
                distance,
                cap: BufferCapStyle::Square,
                join: BufferJoinStyle::Round,
                miter_limit: 5.0,
                side: BufferSide::Both,
                tolerance: Some(0.001),
            },
            &mut ExpansionBudget::new("buffer", "tolerance"),
        )
        .unwrap()
        .expect("the square end uses its actual pole-crossing native template");
        let native = crate::geometry::NativeChartSource::build(&result, frame).unwrap();
        assert!(
            native
                .query()
                .unwrap()
                .covers(Point::new_raw_xy(0.0, 90.0))
                .unwrap()
        );
    }

    #[rstest::rstest]
    #[case::sphere(0.0, false)]
    #[case::sphere_with_point(0.0, true)]
    #[case::oblate(1.0 / 298.257_223_563, false)]
    #[case::oblate_with_point(1.0 / 298.257_223_563, true)]
    #[cfg_attr(miri, ignore = "native geographic topology")]
    fn independent_square_caps_share_polar_and_pole_free_sources(
        #[case] flattening: f64,
        #[case] include_point: bool,
    ) {
        let metric = GeodesicMetric::from_retained(
            "OGC:CRS84",
            crate::geographic::GeographicFrame::crs84(),
            1.0,
            flattening,
            None,
        )
        .unwrap();
        let frame = metric.frame;
        let resolved = ResolvedMetric::Geodesic(metric);
        let space = Space::new(Frame::Crs("OGC:CRS84".into()), GeometryModel::Chart).unwrap();
        let source = crate::io::parse_wkt(if include_point {
            "GEOMETRYCOLLECTION(LINESTRING(0 80,0 85),LINESTRING EMPTY,LINESTRING(0 0,1 0),POINT(100 -40))"
        } else {
            "GEOMETRYCOLLECTION(LINESTRING(0 80,0 85),LINESTRING(0 0,1 0))"
        })
        .unwrap();
        let result = buffer(
            &source,
            &resolved,
            &space,
            GeographicBufferOptions {
                distance: 0.1,
                cap: BufferCapStyle::Square,
                join: BufferJoinStyle::Round,
                miter_limit: 5.0,
                side: BufferSide::Both,
                tolerance: Some(0.001),
            },
            &mut ExpansionBudget::new("buffer", "tolerance"),
        )
        .unwrap()
        .expect("each original square cap shares one native Chart scene");
        let native = crate::geometry::NativeChartSource::build(&result, frame).unwrap();
        let query = native.query().unwrap();
        assert!(query.covers(Point::new_raw_xy(0.0, 90.0)).unwrap());
        assert!(query.covers(Point::new_raw_xy(0.5, 0.0)).unwrap());
        if include_point {
            assert!(query.covers(Point::new_raw_xy(100.0, -40.0)).unwrap());
        }
    }

    #[rstest::rstest]
    #[case::sphere_both(0.0, BufferSide::Both)]
    #[case::sphere_left(0.0, BufferSide::Left)]
    #[case::sphere_right(0.0, BufferSide::Right)]
    #[case::oblate_both(1.0 / 298.257_223_563, BufferSide::Both)]
    #[case::oblate_left(1.0 / 298.257_223_563, BufferSide::Left)]
    #[case::oblate_right(1.0 / 298.257_223_563, BufferSide::Right)]
    #[cfg_attr(miri, ignore = "native geographic topology")]
    fn joined_flat_caps_share_polar_and_pole_free_sources(
        #[case] flattening: f64,
        #[case] side: BufferSide,
    ) {
        let metric = GeodesicMetric::from_retained(
            "OGC:CRS84",
            crate::geographic::GeographicFrame::crs84(),
            1.0,
            flattening,
            None,
        )
        .unwrap();
        let frame = metric.frame;
        let resolved = ResolvedMetric::Geodesic(metric);
        let space = Space::new(Frame::Crs("OGC:CRS84".into()), GeometryModel::Chart).unwrap();
        let source = crate::io::parse_wkt(
            "GEOMETRYCOLLECTION(LINESTRING(0 80,0 85,1 84),LINESTRING(0 0,1 0))",
        )
        .unwrap();
        let result = buffer(
            &source,
            &resolved,
            &space,
            GeographicBufferOptions {
                distance: 0.1,
                cap: BufferCapStyle::Flat,
                join: BufferJoinStyle::Round,
                miter_limit: 5.0,
                side,
                tolerance: Some(0.001),
            },
            &mut ExpansionBudget::new("buffer", "tolerance"),
        )
        .unwrap()
        .expect("the joined and pole-free sources share one native Chart scene");
        let native = crate::geometry::NativeChartSource::build(&result, frame).unwrap();
        let query = native.query().unwrap();
        assert!(query.covers(Point::new_raw_xy(0.0, 82.0)).unwrap());
        assert!(query.covers(Point::new_raw_xy(0.5, 0.0)).unwrap());
    }

    #[rstest::rstest]
    #[case::sphere(0.0)]
    #[case::oblate(1.0 / 298.257_223_563)]
    #[cfg_attr(miri, ignore = "native geographic topology")]
    fn independent_chart_sources_keep_their_own_polar_and_pole_free_admission(
        #[case] flattening: f64,
    ) {
        let metric = GeodesicMetric::from_retained(
            "OGC:CRS84",
            crate::geographic::GeographicFrame::crs84(),
            1.0,
            flattening,
            None,
        )
        .unwrap();
        let frame = metric.frame;
        let resolved = ResolvedMetric::Geodesic(metric);
        let space = Space::new(Frame::Crs("OGC:CRS84".into()), GeometryModel::Chart).unwrap();
        let source =
            crate::io::parse_wkt("GEOMETRYCOLLECTION(LINESTRING(0 80,1 85),LINESTRING(0 0,1 0))")
                .unwrap();
        let result = buffer(
            &source,
            &resolved,
            &space,
            GeographicBufferOptions {
                distance: 0.1,
                cap: BufferCapStyle::Round,
                join: BufferJoinStyle::Round,
                miter_limit: 5.0,
                side: BufferSide::Both,
                tolerance: Some(0.001),
            },
            &mut ExpansionBudget::new("buffer", "tolerance"),
        )
        .unwrap()
        .expect("mixed independent sources share the native Chart footprint");
        let native = crate::geometry::NativeChartSource::build(&result, frame).unwrap();
        let query = native.query().unwrap();
        assert!(query.covers(Point::new_raw_xy(0.0, 90.0)).unwrap());
        assert!(query.covers(Point::new_raw_xy(0.5, 0.0)).unwrap());

        let context = SourceArcContext::new(TopologyDomain::Chart(frame), None);
        let controls = || super::super::GeographicOffsetOptions {
            distance: 0.1,
            join: BufferJoinStyle::Round,
            miter_limit: 5.0,
            tolerance: Some(0.001),
        };
        assert!(
            super::super::super::raw::geographic_raw_offset(
                &source,
                &resolved,
                &space,
                controls(),
                &context,
                &mut ExpansionBudget::new("offset_curve", "tolerance"),
            )
            .unwrap()
            .is_some()
        );
        assert!(
            super::super::super::geographic_clean_offset(
                &source,
                &resolved,
                &space,
                controls(),
                &context,
                &mut ExpansionBudget::new("offset_curve", "tolerance"),
            )
            .unwrap()
            .is_some()
        );
    }

    #[rstest::rstest]
    #[case::sphere_right(0.0, BufferSide::Right)]
    #[case::sphere_left(0.0, BufferSide::Left)]
    #[case::oblate_right(1.0 / 298.257_223_563, BufferSide::Right)]
    #[case::oblate_left(1.0 / 298.257_223_563, BufferSide::Left)]
    #[cfg_attr(miri, ignore = "native geographic topology")]
    fn sided_chart_join_uses_its_away_facing_polar_primitive(
        #[case] flattening: f64,
        #[case] side: BufferSide,
    ) {
        let metric = GeodesicMetric::from_retained(
            "OGC:CRS84",
            crate::geographic::GeographicFrame::crs84(),
            1.0,
            flattening,
            None,
        )
        .unwrap();
        let frame = metric.frame;
        let resolved = ResolvedMetric::Geodesic(metric);
        let space = Space::new(Frame::Crs("OGC:CRS84".into()), GeometryModel::Chart).unwrap();
        let source = crate::io::parse_wkt("LINESTRING(0 89,1 85,2 89)").unwrap();
        let result = buffer(
            &source,
            &resolved,
            &space,
            GeographicBufferOptions {
                distance: 0.1,
                cap: BufferCapStyle::Flat,
                join: BufferJoinStyle::Round,
                miter_limit: 5.0,
                side,
                tolerance: Some(0.001),
            },
            &mut ExpansionBudget::new("buffer", "tolerance"),
        )
        .unwrap()
        .expect("the away-facing sided join uses its native Chart scene");
        let native = crate::geometry::NativeChartSource::build(&result, frame).unwrap();
        let query = native.query().unwrap();
        assert_eq!(
            query.covers(Point::new_raw_xy(1.0, 81.0)).unwrap(),
            matches!(side, BufferSide::Right)
        );
        assert!(!query.covers(Point::new_raw_xy(0.0, 90.0)).unwrap());
    }

    #[rstest::rstest]
    #[case::sphere(0.0)]
    #[case::oblate(1.0 / 298.257_223_563)]
    #[cfg_attr(miri, ignore = "native geographic topology")]
    fn flat_chart_line_keeps_its_away_facing_round_join(#[case] flattening: f64) {
        let metric = GeodesicMetric::from_retained(
            "OGC:CRS84",
            crate::geographic::GeographicFrame::crs84(),
            1.0,
            flattening,
            None,
        )
        .unwrap();
        let frame = metric.frame;
        let resolved = ResolvedMetric::Geodesic(metric);
        let space = Space::new(Frame::Crs("OGC:CRS84".into()), GeometryModel::Chart).unwrap();
        let source = crate::io::parse_wkt("LINESTRING(0 89,1 85,2 89)").unwrap();
        let result = buffer(
            &source,
            &resolved,
            &space,
            GeographicBufferOptions {
                distance: 0.1,
                cap: BufferCapStyle::Flat,
                join: BufferJoinStyle::Round,
                miter_limit: 5.0,
                side: BufferSide::Both,
                tolerance: Some(0.001),
            },
            &mut ExpansionBudget::new("buffer", "tolerance"),
        )
        .unwrap()
        .expect("the flat-ended line retains its actual away-facing round join");
        let native = crate::geometry::NativeChartSource::build(&result, frame).unwrap();
        let query = native.query().unwrap();
        assert!(query.covers(Point::new_raw_xy(1.0, 81.0)).unwrap());
        assert!(!query.covers(Point::new_raw_xy(0.0, 90.0)).unwrap());
    }

    #[rstest::rstest]
    #[case::sphere_bevel(0.0, BufferJoinStyle::Bevel)]
    #[case::sphere_miter(0.0, BufferJoinStyle::Miter)]
    #[case::oblate_bevel(1.0 / 298.257_223_563, BufferJoinStyle::Bevel)]
    #[case::oblate_miter(1.0 / 298.257_223_563, BufferJoinStyle::Miter)]
    #[cfg_attr(miri, ignore = "native geographic topology")]
    fn chart_nonround_join_uses_its_away_facing_polar_primitive(
        #[case] flattening: f64,
        #[case] join: BufferJoinStyle,
    ) {
        let metric = GeodesicMetric::from_retained(
            "OGC:CRS84",
            crate::geographic::GeographicFrame::crs84(),
            1.0,
            flattening,
            None,
        )
        .unwrap();
        let frame = metric.frame;
        let resolved = ResolvedMetric::Geodesic(metric);
        let space = Space::new(Frame::Crs("OGC:CRS84".into()), GeometryModel::Chart).unwrap();
        let source = crate::io::parse_wkt("LINESTRING(0 89,1 85,2 89)").unwrap();
        let result = buffer(
            &source,
            &resolved,
            &space,
            GeographicBufferOptions {
                distance: 0.1,
                cap: BufferCapStyle::Flat,
                join,
                miter_limit: 1.0,
                side: BufferSide::Both,
                tolerance: Some(0.001),
            },
            &mut ExpansionBudget::new("buffer", "tolerance"),
        )
        .unwrap()
        .expect("the away-facing nonround join uses its native Chart scene");
        let native = crate::geometry::NativeChartSource::build(&result, frame).unwrap();
        let query = native.query().unwrap();
        assert!(query.covers(Point::new_raw_xy(0.5, 87.0)).unwrap());
        assert_eq!(
            query.covers(Point::new_raw_xy(1.0, 81.0)).unwrap(),
            matches!(join, BufferJoinStyle::Miter)
        );
        assert!(!query.covers(Point::new_raw_xy(0.0, 90.0)).unwrap());
    }

    #[rstest::rstest]
    #[case::sphere_expand(0.0, 0.05)]
    #[case::sphere_erode(0.0, -0.05)]
    #[case::oblate_expand(1.0 / 298.257_223_563, 0.05)]
    #[case::oblate_erode(1.0 / 298.257_223_563, -0.05)]
    #[cfg_attr(miri, ignore = "native geographic topology")]
    fn selected_chart_area_keeps_nonround_local_joins(
        #[case] flattening: f64,
        #[case] distance: f64,
    ) {
        let metric = GeodesicMetric::from_retained(
            "OGC:CRS84",
            crate::geographic::GeographicFrame::crs84(),
            1.0,
            flattening,
            None,
        )
        .unwrap();
        let frame = metric.frame;
        let resolved = ResolvedMetric::Geodesic(metric);
        let space = Space::new(Frame::Crs("OGC:CRS84".into()), GeometryModel::Chart).unwrap();
        let source = crate::io::parse_wkt(if distance > 0.0 {
            "GEOMETRYCOLLECTION(POLYGON((-35 75,35 75,0 89,-35 75)),LINESTRING(0 0,1 0))"
        } else {
            "POLYGON((-35 75,35 75,0 89,-35 75))"
        })
        .unwrap();
        let result = buffer(
            &source,
            &resolved,
            &space,
            GeographicBufferOptions {
                distance,
                cap: BufferCapStyle::Flat,
                join: BufferJoinStyle::Bevel,
                miter_limit: 5.0,
                side: BufferSide::Both,
                tolerance: Some(0.001),
            },
            &mut ExpansionBudget::new("buffer", "tolerance"),
        )
        .unwrap()
        .expect("selected area and its actual local joins share the native Chart scene");
        let native = crate::geometry::NativeChartSource::build(&result, frame).unwrap();
        let query = native.query().unwrap();
        assert!(query.covers(Point::new_raw_xy(0.0, 80.0)).unwrap());
        if distance > 0.0 {
            assert!(query.covers(Point::new_raw_xy(0.5, 0.0)).unwrap());
        }
    }

    #[rstest::rstest]
    #[case::sphere_quadrants(0.0, "POLYGON((0 75,35 82,0 89,-35 82,0 75))", BufferCapStyle::Round)]
    #[case::oblate_quadrants(1.0 / 298.257_223_563, "POLYGON((0 75,35 82,0 89,-35 82,0 75))", BufferCapStyle::Round)]
    #[case::sphere_mixed(0.0, "POLYGON((-35 75,35 75,0 89,-35 75))", BufferCapStyle::Round)]
    #[case::oblate_mixed(1.0 / 298.257_223_563, "POLYGON((-35 75,35 75,0 89,-35 75))", BufferCapStyle::Round)]
    #[case::sphere_square_cap(0.0, "POLYGON((-35 75,35 75,0 89,-35 75))", BufferCapStyle::Square)]
    #[case::oblate_square_cap(1.0 / 298.257_223_563, "POLYGON((-35 75,35 75,0 89,-35 75))", BufferCapStyle::Square)]
    #[cfg_attr(miri, ignore = "native geographic topology")]
    fn selected_chart_area_uses_polar_round_vertex_disks(
        #[case] flattening: f64,
        #[case] input: &str,
        #[case] cap: BufferCapStyle,
    ) {
        let metric = GeodesicMetric::from_retained(
            "OGC:CRS84",
            crate::geographic::GeographicFrame::crs84(),
            1.0,
            flattening,
            None,
        )
        .unwrap();
        let frame = metric.frame;
        let resolved = ResolvedMetric::Geodesic(metric);
        let space = Space::new(Frame::Crs("OGC:CRS84".into()), GeometryModel::Chart).unwrap();
        let source = crate::io::parse_wkt(input).unwrap();
        for distance in [0.02, -0.02] {
            let result = buffer(
                &source,
                &resolved,
                &space,
                GeographicBufferOptions {
                    distance,
                    cap,
                    join: BufferJoinStyle::Round,
                    miter_limit: 5.0,
                    side: BufferSide::Both,
                    tolerance: Some(0.0001),
                },
                &mut ExpansionBudget::new("buffer", "tolerance"),
            )
            .unwrap()
            .expect("selected area and its round boundary use one native Chart scene");
            let native = crate::geometry::NativeChartSource::build(&result, frame).unwrap();
            let query = native.query().unwrap();
            assert!(query.covers(Point::new_raw_xy(0.0, 82.0)).unwrap());
            assert_eq!(
                query.covers(Point::new_raw_xy(0.0, 90.0)).unwrap(),
                distance > 0.0
            );
        }
    }

    #[rstest::rstest]
    #[case::sphere(0.0)]
    #[case::oblate(1.0 / 298.257_223_563)]
    #[cfg_attr(miri, ignore = "native geographic topology")]
    fn polar_area_keeps_independent_line_and_point_supply(#[case] flattening: f64) {
        let metric = GeodesicMetric::from_retained(
            "OGC:CRS84",
            crate::geographic::GeographicFrame::crs84(),
            1.0,
            flattening,
            None,
        )
        .unwrap();
        let frame = metric.frame;
        let resolved = ResolvedMetric::Geodesic(metric);
        let space = Space::new(Frame::Crs("OGC:CRS84".into()), GeometryModel::Chart).unwrap();
        let source = crate::io::parse_wkt(
            "GEOMETRYCOLLECTION(\
             POLYGON((-35 75,35 75,0 89,-35 75)),\
             LINESTRING(100 0,101 0),POINT(-100 -40))",
        )
        .unwrap();
        let result = buffer(
            &source,
            &resolved,
            &space,
            GeographicBufferOptions {
                distance: 0.02,
                cap: BufferCapStyle::Flat,
                join: BufferJoinStyle::Round,
                miter_limit: 5.0,
                side: BufferSide::Both,
                tolerance: Some(0.0001),
            },
            &mut ExpansionBudget::new("buffer", "tolerance"),
        )
        .unwrap()
        .expect("selected area and independent sources share one native Chart scene");
        let native = crate::geometry::NativeChartSource::build(&result, frame).unwrap();
        let query = native.query().unwrap();
        assert!(query.covers(Point::new_raw_xy(0.0, 90.0)).unwrap());
        assert!(query.covers(Point::new_raw_xy(100.5, 0.0)).unwrap());
        assert!(query.covers(Point::new_raw_xy(-100.0, -40.0)).unwrap());
        assert!(!query.covers(Point::new_raw_xy(99.5, 0.0)).unwrap());
    }

    #[test]
    #[cfg_attr(miri, ignore = "PROJ metric construction")]
    fn round_chart_diameter_full_needs_no_normal_or_publication_credit() {
        let metric = GeodesicMetric::from_retained(
            "OGC:CRS84",
            crate::geographic::GeographicFrame::crs84(),
            1.0,
            0.0,
            None,
        )
        .unwrap();
        let resolved = ResolvedMetric::Geodesic(metric);
        let space = Space::new(Frame::Crs("OGC:CRS84".into()), GeometryModel::Chart).unwrap();
        let original = crate::io::parse_wkt("LINESTRING(0 -80,0 80)").unwrap();
        let mut budget = ExpansionBudget::new("buffer", "tolerance");
        budget.add(crate::geometry::GENERATED_ITEM_LIMIT).unwrap();
        let result = buffer(
            &original,
            &resolved,
            &space,
            GeographicBufferOptions {
                distance: 4.0,
                cap: BufferCapStyle::Round,
                join: BufferJoinStyle::Round,
                miter_limit: 5.0,
                side: BufferSide::Both,
                tolerance: None,
            },
            &mut budget,
        )
        .unwrap()
        .expect("the whole-surface diameter settles this round neighborhood");
        assert!(matches!(result, Shape::Polygon(polygon) if polygon.is_full()));
        assert_eq!(budget.remaining(), 0);
    }

    #[test]
    #[cfg_attr(miri, ignore = "PROJ metric construction")]
    fn whole_literal_clean_publishes_two_slots_after_shared_footprint_observations() {
        let metric = GeodesicMetric::from_retained(
            "OGC:CRS84",
            crate::geographic::GeographicFrame::crs84(),
            1.0,
            0.0,
            None,
        )
        .unwrap();
        let resolved = ResolvedMetric::Geodesic(metric);
        let space = Space::new(Frame::Crs("OGC:CRS84".into()), GeometryModel::Planar).unwrap();
        let original = crate::io::parse_wkt(
            "GEOMETRYCOLLECTION(LINESTRING ZM EMPTY,LINESTRING ZM(190 0 2 10,210 0 6 20))",
        )
        .unwrap();
        let context = SourceArcContext::new(TopologyDomain::Cartesian, None);
        let mut budget = ExpansionBudget::new("offset_curve", "tolerance");
        budget
            .add(crate::geometry::GENERATED_ITEM_LIMIT.wrapping_sub(2))
            .unwrap();
        let result = super::super::geographic_clean_offset(
            &original,
            &resolved,
            &space,
            super::super::GeographicOffsetOptions {
                distance: 0.01,
                join: crate::geometry::BufferJoinStyle::Round,
                miter_limit: 5.0,
                tolerance: None,
            },
            &context,
            &mut budget,
        )
        .unwrap()
        .unwrap();
        assert_eq!(budget.remaining(), 0);
        let Shape::GeometryCollection(members) = result else {
            panic!("the original member tree survives whole-owner selection");
        };
        let [first, Shape::LineString(line), ..] = members.as_slice() else {
            panic!("the complete visible requested side is a line");
        };
        assert!(first.is_empty());
        assert_eq!(line.len(), 2);
        let first = line.nth_coord(0);
        let last = line.nth_coord(1);
        assert_eq!([first.x, last.x], [190.0, 210.0]);
        assert_eq!([first.z(), last.z()], [Some(2.0), Some(6.0)]);
        assert_eq!([first.m(), last.m()], [Some(10.0), Some(20.0)]);
    }

    fn drawing(rings: &[&[[f64; 2]]]) -> DerivedPlanarDrawing<usize> {
        let mut inputs = Vec::new();
        for (ring, points) in rings.iter().enumerate() {
            for &[[start_x, start_y], [end_x, end_y]] in points.array_windows() {
                inputs.push((
                    Segment {
                        start: XY::new(start_x, start_y),
                        end: XY::new(end_x, end_y),
                    },
                    ring,
                ));
            }
        }
        DerivedPlanarDrawing::build(inputs, "buffer").unwrap()
    }

    #[test]
    fn primitive_cycles_allow_shared_contacts_and_consecutive_coalescence() {
        let first = [
            [0.0, 0.0],
            [2.0, 0.0],
            [2.0, 0.0],
            [2.0, 2.0],
            [0.0, 2.0],
            [0.0, 0.0],
        ];
        let second = [[1.0, 0.0], [3.0, 0.0], [3.0, 2.0], [1.0, 2.0], [1.0, 0.0]];
        let source = drawing(&[&first, &second]);
        assert_eq!(simple_rings(&source, 2, true, |label| Some(*label)), [
            true, true
        ]);
    }

    #[test]
    fn primitive_cycles_keep_area_when_encoding_leaves_cancelled_excursions() {
        let points = [
            [0.0, 0.0],
            [2.0, 0.0],
            [2.0, 2.0],
            [0.0, 2.0],
            [0.0, 3.0],
            [0.0, 2.0],
            [0.0, 0.0],
            [0.0, -1.0],
            [0.0, 0.0],
        ];
        let source = drawing(&[&points]);
        assert_eq!(
            simple_rings(&source, 1, true, |label| Some(*label)),
            [true],
            "cancelled excursions do not change the positive rectangular boundary",
        );
        assert_eq!(
            simple_rings(&source, 1, false, |label| Some(*label)),
            [false],
            "cancellation cannot change the primitive's required orientation",
        );
    }

    #[test]
    fn primitive_cycles_reject_non_simple_or_erased_area() {
        for points in [
            &[[0.0, 0.0], [2.0, 2.0], [0.0, 2.0], [2.0, 0.0], [0.0, 0.0]][..],
            &[
                [0.0, 0.0],
                [2.0, 0.0],
                [1.0, 1.0],
                [2.0, 2.0],
                [0.0, 2.0],
                [1.0, 1.0],
                [0.0, 0.0],
            ][..],
            &[[0.0, 0.0], [1.0, 0.0], [2.0, 0.0], [0.0, 0.0]][..],
            &[
                [0.0, 0.0],
                [1.0, 0.0],
                [0.0, 1.0],
                [0.0, 0.0],
                [2.0, 0.0],
                [3.0, 0.0],
                [2.0, 1.0],
                [2.0, 0.0],
                [0.0, 0.0],
            ][..],
            &[
                [0.0, 0.0],
                [1.0, 0.0],
                [0.0, 1.0],
                [0.0, 0.0],
                [1.0, 0.0],
                [0.0, 1.0],
                [0.0, 0.0],
            ][..],
        ] {
            let source = drawing(&[points]);
            assert_eq!(
                simple_rings(&source, 1, true, |label| Some(*label)),
                [false],
                "the primitive must retain one unit-multiplicity areal cycle: {points:?}",
            );
        }
    }

    #[test]
    fn primitive_orientation_belongs_to_each_positive_supply() {
        let ccw = [[0.0, 0.0], [2.0, 0.0], [0.0, 2.0], [0.0, 0.0]];
        let cw = [[0.5, 0.5], [0.5, 1.5], [1.5, 0.5], [0.5, 0.5]];
        let source = drawing(&[&ccw, &cw]);
        assert_eq!(simple_rings(&source, 2, true, |label| Some(*label)), [
            true, false
        ],);
        assert_eq!(simple_rings(&source, 2, false, |label| Some(*label)), [
            false, true
        ],);
    }

    #[test]
    #[cfg_attr(miri, ignore = "PROJ metric construction")]
    fn source_refinement_crosses_a_temporary_encoded_cap_plateau() {
        use crate::crs::{MetricModel, SelectedSphere, SphereRadius};
        let mut model = crate::crs::metric_model(Some("OGC:CRS84")).unwrap();
        let MetricModel::Geodesic { sphere, .. } = &mut model else {
            unreachable!("a geographic metric");
        };
        *sphere = Some(SelectedSphere::Radius(SphereRadius::new(1.0).unwrap()));
        let metric = GeodesicMetric::from_model(&model).unwrap();
        let frame = metric.frame;
        let longitude = 1.0e17_f64;
        let half_cell = ((longitude.next_up() - longitude) * 0.5).to_radians();
        let cosine = 60.0_f64.to_radians().cos();
        // The circle's longitude extremum is slightly poleward of its east
        // normal. Put the final-coordinate rounding boundary between them.
        let circle = (cosine * half_cell.sin()).asin();
        let east = (cosine * half_cell.tan()).atan();
        let radius = DiskRadius::from_parts(circle.midpoint(east), 0).unwrap();
        let source = Edge::new(
            [
                Point::new_raw_xy(longitude, 0.0),
                Point::new_raw_xy(longitude, 60.0),
            ],
            TopologyDomain::Cartesian,
            frame,
        )
        .unwrap();
        let exclusions = source
            .normal_exclusions(&metric, radius.scaled(1.0))
            .unwrap()
            .unwrap();
        let sources = [source];
        let mut program = CurveProgram::<Planning>::new(
            &sources,
            GeographicTravel::new(&metric, GeometryModel::Planar, "buffer"),
            radius,
            TopologyDomain::Cartesian,
        );
        let patches = prepare_footprints(
            &mut program,
            FootprintSources {
                pole_pairs: &[exclusions.map(|(point, _)| point)],
                tangents: &[[[0.0, 1.0], [0.0, 1.0]]],
                carriers: None,
                paths: std::iter::once(PathFootprint {
                    edges: 0..1,
                    closed: false,
                    cap: BufferCapStyle::Round,
                }),
            },
            &GeographicBufferOptions {
                distance: radius.scaled(1.0),
                cap: BufferCapStyle::Round,
                join: BufferJoinStyle::Round,
                miter_limit: 5.0,
                side: BufferSide::Both,
                tolerance: Some(1.0),
            },
            None,
            false,
            |_, _| Ok(false),
        )
        .unwrap()
        .unwrap();
        // Exercise the real endpoint primitive through the same native rendering
        // owner as the complete buffer. The other strips are independent supplies.
        let cap = &patches[1..2];
        let mut program = program.finish(ProgramUse::Footprint).unwrap();
        let mut budget = ExpansionBudget::new("buffer", "tolerance");
        let mut previous = None;
        for iteration in 0..2 {
            let proposal = program
                .propose(1.0, budget.proposal_capacity(program.minimum_sites()))
                .unwrap();
            let walks = proposal.sampled_walks(std::iter::once(cap[0].boundary.as_slice()));
            let mut extent = [f64::INFINITY, f64::NEG_INFINITY];
            for (point, _) in &walks[0] {
                assert_eq!(point.x, longitude);
                extent[0] = extent[0].min(point.y);
                extent[1] = extent[1].max(point.y);
            }
            if let Some(previous) = previous {
                assert_eq!(
                    extent, previous,
                    "the encoded vertical image has not changed"
                );
            }
            previous = Some(extent);
            let contours = proposal.contours(
                std::iter::once(cap[0].boundary.as_slice()),
                CurveView::Original,
            );
            drop(proposal);
            if iteration == 0 {
                budget
                    .with_reserved(MIN_FINITE_AREAL_COORDINATES, |work| {
                        for (_, span) in contours.arcs {
                            program.refine_geometry(span, work)?;
                        }
                        Ok(())
                    })
                    .unwrap();
            }
        }
        let output = render(
            program,
            cap,
            &mut [],
            radius,
            1.0,
            &[],
            &Publication::Buffer {
                composition: FaceComposition::Footprint,
                minimum_coordinates: MIN_FINITE_AREAL_COORDINATES,
            },
            &mut budget,
        )
        .unwrap();
        let Shape::Polygon(polygon) = output else {
            panic!("the later extremum produces a finite areal cap");
        };
        let shell = polygon
            .shell()
            .expect("a finite areal cap has a shell")
            .coords();
        assert!((0..shell.len()).any(|index| shell.nth_coord(index).x > longitude));
    }
}
