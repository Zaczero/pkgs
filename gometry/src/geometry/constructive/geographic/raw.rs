//! Original normal walks on the selected local measuring surface.
//!
//! The requested side is sampled directly, without buffer visibility or contact
//! noding. Geometry selection and row capacity settle before original field
//! requests; self-intersections retain their original occurrence order.

use std::collections::BTreeMap;
use std::ops::Range;

use super::super::metric_disk::{
    DiskAccuracy, DiskRadius, GeographicTravel, SphericalFocus, SphericalFocusPhase,
};
use super::super::offset::row;
use super::super::winding::region::CapacityRefinement;
use super::contact::InsideContact;
use super::curves::{
    Corner, CurveProgram, CurveStation, CurveUse, NormalSide, Planning, PolarChartAdmission,
    ProgramUse,
};
use super::fields::{OriginalPath, Source};
use super::joins::{inside_contact_missing, inside_trim, missing_contact};
use super::source::{
    Edge, admit_planar_longitude_span, focal_continuation_error, focal_phase_unresolved_error,
    reject_focal_parallel,
};
use super::stroke::GeographicOffsetOptions;
use super::style::{JoinBoundary, LocalCurve, join_boundary};
use crate::crs::{GeodesicMetric, ResolvedMetric};
use crate::error::Result;
use crate::geometry::ordinates::{RequestRowInput, resolve_request_rows};
use crate::geometry::proximity::same_position;
use crate::geometry::space::{GeometryModel, ReinterpretationAdmission, Space};
use crate::geometry::{
    CoordSeq, CoordinateAxes, Coordinates as _, ExactRational, ExpansionBudget, GeometryKind,
    LineSeq, MOrdinate, Orientation, Point, Shape, SharedShapeOwners, SourceArcContext,
    TopologyDomain, ZOrdinate, orientation,
};
use crate::work::Unmetered;

/// Coalesce physical sites while retaining distinct directed native pole ports.
fn same_published_position(domain: TopologyDomain, first: Point, last: Point) -> bool {
    if let TopologyDomain::Chart(frame) = domain
        && crate::geometry::same_topological_coordinate(first.y.abs(), frame.pole())
        && frame.quotient_vertex(first.x, first.y) == frame.quotient_vertex(last.x, last.y)
    {
        let longitude = |point: Point| {
            frame
                .longitude()
                .canonicalize(point.x)
                .expect("a sampled native longitude is admitted")
                .get()
        };
        return crate::geometry::same_topological_coordinate(longitude(first), longitude(last));
    }
    same_position(domain, first, last)
}

/// A wholly collapsed walk has one point regardless of native port spellings.
fn collapsed_walk<T>(domain: TopologyDomain, path: &[(Point, T)]) -> bool {
    let TopologyDomain::Chart(frame) = domain else {
        return false;
    };
    path.first().is_some_and(|(first, _)| {
        if !crate::geometry::same_topological_coordinate(first.y.abs(), frame.pole()) {
            return false;
        }
        path.iter()
            .all(|(point, _)| same_position(domain, *first, *point))
    })
}

/// A monotone original meridian has no inside join or reversal to resolve.
fn monotone_meridian(path: &CoordSeq) -> bool {
    let first = path.nth_coord(0);
    let mut previous = first.y;
    let mut direction = None;
    for index in 1..path.len() {
        let point = path.nth_coord(index);
        if !crate::geometry::same_topological_coordinate(point.x, first.x) {
            return false;
        }
        let Some(order) = point.y.partial_cmp(&previous) else {
            return false;
        };
        if order != std::cmp::Ordering::Equal {
            if direction.is_some_and(|prior| prior != order) {
                return false;
            }
            direction = Some(order);
        }
        previous = point.y;
    }
    true
}

/// Whether a directed turn enters the requested normal side.
fn inside_turn(turn: Orientation, side: NormalSide) -> bool {
    (matches!(turn, Orientation::CounterClockwise) && side == NormalSide::Left)
        || (matches!(turn, Orientation::Clockwise) && side == NormalSide::Right)
}

/// Check original spherical corners and identify walks needing no inside join or reversal.
fn outside_spherical_corners(
    paths: &[&CoordSeq],
    frame: crate::geographic::GeographicFrame,
    metric: &GeodesicMetric,
    radius: DiskRadius,
    side: NormalSide,
) -> Result<bool> {
    let domain = TopologyDomain::Spherical(frame);
    let mut admitted = Vec::with_capacity(paths.len());
    for path in paths {
        let mut edges = Vec::with_capacity(path.len().saturating_sub(1));
        for index in 0..path.len().saturating_sub(1) {
            let edge = Edge::new(
                [path.nth_coord(index), path.nth_coord(index.wrapping_add(1))],
                domain,
                frame,
            )?;
            if !edge.is_point() {
                edges.push(edge);
            }
        }
        let closed = same_position(
            domain,
            path.nth_coord(0),
            path.nth_coord(path.len().wrapping_sub(1)),
        );
        admitted.push((edges, closed));
    }
    let mut outside_only = true;
    for (edges, closed) in admitted {
        let adjacent = edges
            .array_windows::<2>()
            .map(|[incoming, outgoing]| (incoming, outgoing));
        let closing = edges.last().zip(edges.first()).filter(|_| closed);
        for (incoming, outgoing) in adjacent.chain(closing) {
            let center = outgoing.sample_xy(0.0)?;
            let before = incoming
                .tangent_at(metric, &ExactRational::one(), center)?
                .expect("an original directed source has a corner tangent");
            let after = outgoing
                .tangent_at(metric, &ExactRational::zero(), center)?
                .expect("an original directed source has a corner tangent");
            let turn = orientation(
                Point::new_raw_xy(0.0, 0.0),
                Point::new_raw_xy(before[0], before[1]),
                Point::new_raw_xy(after[0], after[1]),
            );
            if inside_turn(turn, side) {
                if inside_contact_missing(before, after, radius)? {
                    return Err(missing_contact());
                }
                outside_only = false;
            } else if matches!(turn, Orientation::Collinear)
                && before[0] * after[0] + before[1] * after[1] < 0.0
            {
                outside_only = false;
            }
        }
    }
    Ok(outside_only)
}

/// Publish joined original Raw walks on their selected metric.
///
/// Outside round/bevel/miter joins and reversal bridges use the
/// same carried primitives as the footprint planner. Inside joins trim actual
/// normals and retain their supported local continuations. Literal images keep
/// their original sheets and admit their complete source/continuation latitude
/// intervals and local travel balls. Chart chords additionally retain actual
/// branch stations and bounded longitude departures. Two-record rows retain the
/// direct owner.
pub(crate) fn geographic_raw_offset(
    original: &Shape,
    resolved: &ResolvedMetric,
    space: &Space,
    options: GeographicOffsetOptions,
    context: &SourceArcContext<'_, '_, GeodesicMetric>,
    budget: &mut ExpansionBudget,
) -> Result<Option<Shape>> {
    if options.distance == 0.0 {
        return Ok(None);
    }
    let ResolvedMetric::Geodesic(metric) = resolved else {
        return Ok(None);
    };
    let mut paths = Vec::new();
    row::collect_paths(
        original,
        &mut paths,
        &mut SharedShapeOwners::for_collections(),
    )?;
    if paths.iter().all(|path| path.len() == 2) {
        // Keep the direct owner's dimensional-collapse and per-member
        // publication path when it admits the complete row. Otherwise the
        // shared requested-walk owner below can retain the original Chart
        // branch for ordinary oblique two-record members.
        if let Some(output) = super::normal::normal_edge_offset(
            original,
            metric,
            options.distance,
            options.tolerance,
            crate::geometry::OffsetMode::Raw,
            context,
            budget,
        )? {
            return Ok(Some(output));
        }
    }
    let frame = metric.frame;
    let domain = match space.model() {
        GeometryModel::Planar => {
            crate::crs::ensure_geographic_domain_in_frame(frame, original)?;
            TopologyDomain::Cartesian
        },
        GeometryModel::Spherical => {
            ReinterpretationAdmission::Spherical(frame).row(original.into())?;
            TopologyDomain::Spherical(frame)
        },
        GeometryModel::Chart => {
            ReinterpretationAdmission::Chart(frame).row(original.into())?;
            TopologyDomain::Chart(frame)
        },
    };
    let radius = DiskRadius::from_parts(options.distance.abs(), 0)?.quotient(metric.geodesic.a)?;
    let working = metric.unit_surface();
    // Retain the same local normal-travel admission as the original two-record
    // owner. Selecting an ellipsoid changes travel, not the source normal arc.
    let normal_limit = if working.spherical_radius().is_some() {
        Some(std::f64::consts::FRAC_PI_2)
    } else {
        crate::crs::normal_radius_lower_bound(&working.geodesic)
    };
    let local = if let Some(limit) = normal_limit {
        radius.compare(DiskRadius::from_parts(limit, 0)?).is_lt()
    } else {
        false
    };
    let spherical_phase = if matches!(domain, TopologyDomain::Spherical(_))
        && working.spherical_radius().is_some()
        && (!local
            || !radius
                .compare(DiskRadius::from_parts(
                    std::f64::consts::FRAC_PI_2 - 64.0 * f64::EPSILON,
                    0,
                )?)
                .is_lt())
    {
        SphericalFocus::classify(options.distance, metric.geodesic.a)?
    } else {
        None
    };
    if !local {
        // A whole-row local decline must not bypass the explicit focal-family
        // exclusion on an original parallel later in that row.
        let spherical_focus = matches!(&spherical_phase, Some(SphericalFocusPhase::Beyond));
        let spherical_unresolved =
            matches!(&spherical_phase, Some(SphericalFocusPhase::Unresolved));
        let mut nonconstant = false;
        for path in &paths {
            for segment in 0..path.len().saturating_sub(1) {
                let edge = Edge::new(
                    [
                        path.nth_coord(segment),
                        path.nth_coord(segment.wrapping_add(1)),
                    ],
                    domain,
                    frame,
                )?;
                if edge.is_point() {
                    continue;
                }
                nonconstant = true;
                if spherical_focus {
                    return Err(focal_continuation_error());
                }
                if spherical_unresolved {
                    return Err(focal_phase_unresolved_error());
                }
                if let Some((_, bounds)) =
                    edge.parallel_pole_bounds(&working, options.distance.signum())?
                {
                    reject_focal_parallel(radius, bounds)?;
                }
            }
        }
        if !nonconstant {
            let mut empty = paths
                .iter()
                .map(|path| Shape::typed_empty(GeometryKind::LineString, path.axes()));
            return row::rebuild(original, &mut empty, &mut BTreeMap::new()).map(Some);
        }
    }
    let focus = match spherical_phase {
        Some(SphericalFocusPhase::Before(selected)) => {
            let monotone = paths.iter().all(|path| monotone_meridian(path));
            let outside = !monotone
                && (!local || matches!(options.join, crate::geometry::BufferJoinStyle::Round))
                && outside_spherical_corners(
                    &paths,
                    frame,
                    &working,
                    radius,
                    if options.distance.is_sign_negative() {
                        NormalSide::Right
                    } else {
                        NormalSide::Left
                    },
                )?;
            if monotone
                || (outside && matches!(options.join, crate::geometry::BufferJoinStyle::Round))
            {
                Some(selected)
            } else if local {
                None
            } else {
                return Ok(None);
            }
        },
        _ if local => None,
        _ => return Ok(None),
    };
    let side = if options.distance.is_sign_negative() {
        NormalSide::Right
    } else {
        NormalSide::Left
    };
    let accuracy = DiskAccuracy::new(options.tolerance, false)?;
    let target = accuracy.native_tolerance(radius, radius, metric.geodesic.a)?;
    let count = paths.iter().fold(0_usize, |count, path| {
        count.saturating_add(path.len().saturating_sub(1))
    });
    let mut sources = Vec::with_capacity(count);
    let mut origins = Vec::with_capacity(count);
    let mut starts = Vec::with_capacity(count);
    let mut ranges = Vec::with_capacity(paths.len());
    for (owner, path) in paths.iter().enumerate() {
        let begin = sources.len();
        for segment in 0..path.len().saturating_sub(1) {
            let points = [
                path.nth_coord(segment),
                path.nth_coord(segment.wrapping_add(1)),
            ];
            let edge = Edge::new(points, domain, frame)?;
            if edge.is_point() {
                continue;
            }
            if let Some((_, bounds)) =
                edge.parallel_pole_bounds(&working, options.distance.signum())?
            {
                reject_focal_parallel(radius, bounds)?;
            }
            if matches!(domain, TopologyDomain::Cartesian) {
                admit_planar_longitude_span([points[0].x, points[1].x], frame)?;
            }
            starts.push(
                edge.tangent_at(&working, &ExactRational::zero(), points[0])?
                    .expect("an original directed source has a tangent"),
            );
            sources.push(edge);
            origins.push(Source { owner, segment });
        }
        ranges.push(begin..sources.len());
    }
    let mut program = CurveProgram::<Planning>::new(
        &sources,
        GeographicTravel::new(&working, space.model(), budget.operation()),
        radius,
        domain,
    );
    if let Some(focus) = focus {
        program.set_spherical_focus(focus);
    }
    let normals: Vec<_> = (0..sources.len())
        .map(|edge| program.requested_normal(edge, side))
        .collect();
    let mut walks = Vec::with_capacity(paths.len());
    for (path, range) in paths.iter().zip(ranges) {
        let closed = same_position(
            domain,
            path.nth_coord(0),
            path.nth_coord(path.len().wrapping_sub(1)),
        );
        let Some(walk) = prepare_walk(
            &mut program,
            &normals,
            |source| {
                #[expect(
                    clippy::indexing_slicing,
                    reason = "the walk range selects the original sources that issued these starting tangents"
                )]
                let tangent = starts[source];
                tangent
            },
            range,
            closed,
            side,
            &options,
            target,
        )?
        else {
            return Ok(None);
        };
        walks.push(walk);
    }
    drop(normals);
    drop(starts);
    program.condition_polar_chart_curves()?;
    if !matches!(domain, TopologyDomain::Spherical(_))
        && !program.admits_affine_raw(PolarChartAdmission::Meridian)?
    {
        let mixed_independent = paths.iter().all(|path| path.len() == 2);
        let mut polar_quadrant_normals =
            matches!(domain, TopologyDomain::Chart(_)) && working.geodesic.f >= 0.0;
        let mut mixed_joined = false;
        if polar_quadrant_normals && !mixed_independent {
            for source in &sources {
                if !source.chart_normal_quadrant(&working, radius)? {
                    mixed_joined = paths.iter().all(|path| {
                        (0..path.len()).all(|index| path.nth_coord(index).y.abs() < frame.pole())
                    });
                    polar_quadrant_normals = mixed_joined;
                    break;
                }
            }
        }
        let polar = if mixed_independent {
            PolarChartAdmission::MixedStrips
        } else if mixed_joined {
            PolarChartAdmission::MixedLocalJoins
        } else {
            PolarChartAdmission::QuadrantLocalJoins
        };
        if !polar_quadrant_normals || !program.admits_affine_raw(polar)? {
            return Ok(None);
        }
    }
    let program = program.finish(ProgramUse::Raw)?;
    let mut refinement = CapacityRefinement::new(program.minimum_sites());
    loop {
        let capacity = budget
            .proposal_capacity(program.minimum_sites())
            .reserve(refinement.held().min(budget.remaining()))?;
        let proposal = program.propose(target, capacity)?;
        let observed = proposal.observed_sites();
        let samples = proposal.sampled_walks(walks.iter().map(Vec::as_slice));
        drop(proposal);
        let count = samples.iter().fold(0_usize, |count, path| {
            let collapsed = collapsed_walk(domain, path);
            count.saturating_add(
                path.chunk_by(|first, last| {
                    if collapsed {
                        same_position(domain, first.0, last.0)
                    } else {
                        same_published_position(domain, first.0, last.0)
                    }
                })
                .count(),
            )
        });
        if count > budget.remaining() && refinement.coarsen(observed, count, budget) {
            continue;
        }
        if matches!(domain, TopologyDomain::Cartesian) {
            for path in &samples {
                if let Some((first, _)) = path.first() {
                    let extent = path
                        .iter()
                        .fold([first.x; 2], |[lower, upper], (point, _)| {
                            [lower.min(point.x), upper.max(point.x)]
                        });
                    admit_planar_longitude_span(extent, frame)?;
                }
            }
        }
        budget.add(count)?;
        let mut results = Vec::with_capacity(paths.len());
        for (path, samples) in paths.iter().zip(samples) {
            let axes = path.axes();
            if samples.is_empty() {
                results.push(Shape::typed_empty(GeometryKind::LineString, axes));
                continue;
            }
            let catalog = OriginalPath { path, domain };
            let collapsed = collapsed_walk(domain, &samples);
            let same = |first: &(Point, CurveStation), last: &(Point, CurveStation)| {
                if collapsed {
                    same_position(domain, first.0, last.0)
                } else {
                    same_published_position(domain, first.0, last.0)
                }
            };
            let count = samples.chunk_by(&same).count();
            let mut points = Vec::with_capacity(count);
            let mut fields = Vec::new();
            if axes != CoordinateAxes::XY {
                fields.reserve(count);
            }
            for group in samples.chunk_by(|first, last| same_position(domain, first.0, last.0)) {
                let start = points.len();
                for ports in group.chunk_by(&same) {
                    points.push(ports.first().expect("publication groups are nonempty").0);
                }
                if axes == CoordinateAxes::XY {
                    continue;
                }
                let mut requests = Vec::new();
                for &(_, span) in group {
                    let station = program
                        .offset_station(span)?
                        .expect("requested Raw primitives retain original correspondence");
                    catalog.append_station(&origins, station, &mut requests)?;
                }
                let count = points.len().wrapping_sub(start);
                for index in 0..count {
                    fields.push(RequestRowInput {
                        axes,
                        requests: if index.wrapping_add(1) == count {
                            std::mem::take(&mut requests)
                        } else {
                            requests.clone()
                        },
                    });
                }
            }
            if axes != CoordinateAxes::XY {
                let fields = resolve_request_rows::<GeodesicMetric, _>(
                    &fields,
                    &catalog,
                    context.metric_access(),
                    &mut Unmetered,
                )?;
                let z = axes.has_z() && fields.iter().all(|field| field.z_value().is_some());
                let m = axes.has_m() && fields.iter().all(|field| field.m_value().is_some());
                for (point, field) in points.iter_mut().zip(fields) {
                    *point = Point::new_raw_axes(
                        point.x,
                        point.y,
                        ZOrdinate(if z { field.z_value() } else { None }),
                        MOrdinate(if m { field.m_value() } else { None }),
                    );
                }
            }
            results.push(if let [point] = points.as_slice() {
                Shape::Point(*point)
            } else {
                Shape::LineString(LineSeq::try_new(CoordSeq::try_from_points(&points)?)?)
            });
        }
        return row::rebuild(original, &mut results.into_iter(), &mut BTreeMap::new()).map(Some);
    }
}

pub(super) fn prepare_walk(
    program: &mut CurveProgram<'_, '_, Planning>,
    normals: &[CurveUse],
    start_tangent: impl Fn(usize) -> [f64; 2],
    range: Range<usize>,
    closed: bool,
    side: NormalSide,
    options: &GeographicOffsetOptions,
    contact_tolerance: f64,
) -> Result<Option<Vec<CurveUse>>> {
    // Ellipsoidal carried styles stay within the existing selected-surface
    // injectivity lower bound; no spherical period is assigned to them.
    let limit = if program.metric().spherical_radius().is_some() {
        std::f64::consts::PI
    } else {
        crate::crs::normal_radius_lower_bound(&program.metric().geodesic)
            .expect("the row admitted the selected local normal domain")
    };
    let limit = DiskRadius::from_parts(limit, 0)?;
    let mut walk = Vec::with_capacity(range.len().saturating_mul(2));
    #[expect(
        clippy::indexing_slicing,
        reason = "the walk and its cyclic successor issue source ordinals in this prepared normal column"
    )]
    let normal = |source: usize| normals[source];
    for incoming in range.clone() {
        let entry_normal = normal(incoming);
        walk.push(entry_normal);
        let outgoing = if incoming.wrapping_add(1) < range.end {
            incoming.wrapping_add(1)
        } else if closed {
            range.start
        } else {
            continue;
        };
        let center = program.source(outgoing).sample_xy(0.0)?;
        let before = program
            .source(incoming)
            .tangent_at(program.metric(), &ExactRational::one(), center)?
            .expect("an original directed source has a corner tangent");
        let after = start_tangent(outgoing);
        let turn = orientation(
            Point::new_raw_xy(0.0, 0.0),
            Point::new_raw_xy(before[0], before[1]),
            Point::new_raw_xy(after[0], after[1]),
        );
        let reversal = matches!(turn, Orientation::Collinear)
            && before[0] * after[0] + before[1] * after[1] < 0.0;
        if matches!(turn, Orientation::Collinear) && !reversal {
            continue;
        }
        let right_turn = matches!(turn, Orientation::Clockwise);
        let exit_normal = normal(outgoing);
        if inside_turn(turn, side) {
            let contact = if program.metric().spherical_radius().is_some()
                && program.source(incoming).normal_curve().is_some()
                && program.source(outgoing).normal_curve().is_some()
            {
                let trim = inside_trim(before, after, program.radius())?;
                InsideContact {
                    trims: [trim; 2],
                    point: program.inside_contact_point(incoming, trim, side)?,
                }
            } else {
                program.ellipsoidal_inside_contact(
                    [incoming, outgoing],
                    side,
                    [before, after],
                    contact_tolerance,
                )?
            };
            let corner = Corner {
                sources: [incoming, outgoing],
                side,
                reversed: false,
            };
            program.join_inside_normals([entry_normal, exit_normal], &contact, corner)?;
            continue;
        }
        let reversed = right_turn && !reversal;
        let (curves, entry, exit) = if reversal {
            let normal = |[east, north]: [f64; 2]| match side {
                NormalSide::Left => Point::new_raw_xy(-north, east),
                NormalSide::Right => Point::new_raw_xy(north, -east),
            };
            (
                vec![LocalCurve::Segment {
                    start: normal(before),
                    end: normal(after),
                }],
                entry_normal,
                exit_normal,
            )
        } else {
            let (first, last, entry, exit) = if reversed {
                (
                    after.map(|value| -value),
                    before.map(|value| -value),
                    exit_normal.reversed(),
                    entry_normal.reversed(),
                )
            } else {
                (before, after, entry_normal, exit_normal)
            };
            let curves = match join_boundary(first, last, options.join, options.miter_limit)? {
                JoinBoundary::Positive(curves) => curves,
                JoinBoundary::Consumed { line, .. } => {
                    walk.push(program.consuming_join(
                        center,
                        line,
                        Corner {
                            sources: [incoming, outgoing],
                            side,
                            reversed,
                        },
                        [entry_normal, exit_normal],
                        options.miter_limit,
                        contact_tolerance,
                    )?);
                    continue;
                },
            };
            (curves, entry, exit)
        };
        for curve in &curves {
            if !curve
                .maximum_travel(program.radius())?
                .compare(limit)
                .is_lt()
            {
                return Ok(None);
            }
        }
        let mut join = program.local_boundary(
            center,
            curves,
            entry,
            exit,
            Some(Corner {
                sources: [incoming, outgoing],
                side,
                reversed,
            }),
        );
        if reversed {
            join.reverse();
            for use_ in &mut join {
                *use_ = use_.reversed();
            }
        }
        walk.extend(join);
    }
    Ok(Some(walk))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::crs::frame::Frame;
    use crate::crs::{MetricModel, SelectedSphere, SphereRadius};
    use crate::geometry::GENERATED_ITEM_LIMIT;

    #[rstest::rstest]
    #[case::left(1.0, std::f64::consts::FRAC_PI_2, 1e-16, 1e-15)]
    #[case::right(-1.0, std::f64::consts::FRAC_PI_2, 1e-16, 1e-15)]
    #[case::previous(1.0, std::f64::consts::FRAC_PI_2.next_down(), 2e-15, 4e-15)]
    #[cfg_attr(miri, ignore = "PROJ metric construction")]
    fn joined_meridian_retains_the_pre_focus_normal_walk(
        #[case] sign: f64,
        #[case] distance: f64,
        #[case] lower: f64,
        #[case] upper: f64,
    ) {
        let frame = crate::geographic::GeographicFrame::crs84();
        let metric = GeodesicMetric::from_retained("OGC:CRS84", frame, 1.0, 0.0, None).unwrap();
        let context = SourceArcContext::new(TopologyDomain::Spherical(frame), None);
        let resolved = ResolvedMetric::Geodesic(metric);
        let space = Space::new(Frame::Crs("OGC:CRS84".into()), GeometryModel::Spherical).unwrap();
        let source = crate::io::parse_wkt("LINESTRING(0 -10,0 0,0 10)").unwrap();
        let result = geographic_raw_offset(
            &source,
            &resolved,
            &space,
            GeographicOffsetOptions {
                distance: sign * distance,
                join: crate::geometry::BufferJoinStyle::Round,
                miter_limit: 5.0,
                tolerance: None,
            },
            &context,
            &mut ExpansionBudget::new("offset_curve", "tolerance"),
        )
        .unwrap()
        .expect("the complete original meridian has a pre-focus normal walk");
        let Shape::LineString(line) = result else {
            panic!("the original walk has distinguishable endpoints");
        };
        assert!(line.nth_coord(0).y < 0.0);
        let last = line.nth_coord(line.len().wrapping_sub(1));
        assert!(last.y > lower && last.y < upper, "{}", last.y);
        assert!(line.iter().any(|point| point.y == 0.0));
    }

    #[rstest::rstest]
    #[case::turn("LINESTRING(0 -10,0 0,10 10)")]
    #[case::reversal("LINESTRING(0 -10,0 0,0 -5)")]
    fn monotone_meridian_excludes_corners_and_reversals(#[case] wkt: &str) {
        let source = crate::io::parse_wkt(wkt).unwrap();
        let Shape::LineString(line) = source else {
            panic!("the input is a line");
        };
        assert!(!monotone_meridian(line.as_coords()));
    }

    #[test]
    #[cfg_attr(miri, ignore = "PROJ metric construction")]
    fn pre_focus_join_rejects_an_absent_original_inside_contact() {
        let frame = crate::geographic::GeographicFrame::crs84();
        let metric = GeodesicMetric::from_retained("OGC:CRS84", frame, 1.0, 0.0, None).unwrap();
        let context = SourceArcContext::new(TopologyDomain::Spherical(frame), None);
        let resolved = ResolvedMetric::Geodesic(metric);
        let space = Space::new(Frame::Crs("OGC:CRS84".into()), GeometryModel::Spherical).unwrap();
        let source = crate::io::parse_wkt("LINESTRING(0 0,10 0,10 10)").unwrap();
        let mut budget = ExpansionBudget::new("offset_curve", "tolerance");
        let remaining = budget.remaining();
        let error = geographic_raw_offset(
            &source,
            &resolved,
            &space,
            GeographicOffsetOptions {
                distance: std::f64::consts::FRAC_PI_2,
                join: crate::geometry::BufferJoinStyle::Round,
                miter_limit: 5.0,
                tolerance: None,
            },
            &context,
            &mut budget,
        )
        .expect_err("the right-angle inside normals do not meet at this distance");
        assert!(
            error
                .to_string()
                .contains("no admissible local inside contact")
        );
        assert_eq!(budget.remaining(), remaining);
        let Shape::LineString(line) = source else {
            panic!("the source is a line");
        };
        let ResolvedMetric::Geodesic(metric) = resolved else {
            panic!("the selected metric is spherical");
        };
        assert!(
            outside_spherical_corners(
                &[line.as_coords()],
                frame,
                &metric.unit_surface(),
                DiskRadius::from_parts(std::f64::consts::FRAC_PI_2, 0).unwrap(),
                NormalSide::Right,
            )
            .expect("the opposite side is outside this corner")
        );
    }

    #[test]
    #[cfg_attr(miri, ignore = "PROJ metric construction")]
    fn pre_focus_round_outside_join_keeps_its_original_normal_walk() {
        let frame = crate::geographic::GeographicFrame::crs84();
        let metric = GeodesicMetric::from_retained("OGC:CRS84", frame, 1.0, 0.0, None).unwrap();
        let context = SourceArcContext::new(TopologyDomain::Spherical(frame), None);
        let resolved = ResolvedMetric::Geodesic(metric);
        let space = Space::new(Frame::Crs("OGC:CRS84".into()), GeometryModel::Spherical).unwrap();
        let source = crate::io::parse_wkt("LINESTRING(0 0,10 0,10 -10)").unwrap();
        let result = geographic_raw_offset(
            &source,
            &resolved,
            &space,
            GeographicOffsetOptions {
                distance: std::f64::consts::FRAC_PI_2,
                join: crate::geometry::BufferJoinStyle::Round,
                miter_limit: 5.0,
                tolerance: None,
            },
            &context,
            &mut ExpansionBudget::new("offset_curve", "tolerance"),
        )
        .unwrap()
        .expect("the outside round join has a local pre-focus walk");
        let Shape::LineString(line) = result else {
            panic!("the outside join has distinct physical endpoints");
        };
        assert_eq!(line.nth_coord(0).y, 90.0);
        let last = line.nth_coord(line.len().wrapping_sub(1));
        assert!((last.x - 100.0).abs() < 1e-10);
        assert!(last.y < 0.0);
    }

    #[rstest::rstest]
    #[case::planar_sphere(GeometryModel::Planar, 0.0)]
    #[case::planar_oblate(GeometryModel::Planar, 1.0 / 298.257_223_563)]
    #[case::chart_sphere(GeometryModel::Chart, 0.0)]
    #[case::chart_oblate(GeometryModel::Chart, 1.0 / 298.257_223_563)]
    #[case::spherical_sphere(GeometryModel::Spherical, 0.0)]
    #[case::spherical_oblate(GeometryModel::Spherical, 1.0 / 298.257_223_563)]
    #[cfg_attr(miri, ignore = "PROJ metric construction")]
    fn wide_raw_constant_paths_keep_their_empty_member_tree(
        #[case] model: GeometryModel,
        #[case] flattening: f64,
    ) {
        let frame = crate::geographic::GeographicFrame::crs84();
        let metric =
            GeodesicMetric::from_retained("OGC:CRS84", frame, 1.0, flattening, None).unwrap();
        let domain = match model {
            GeometryModel::Chart => TopologyDomain::Chart(frame),
            GeometryModel::Spherical => TopologyDomain::Spherical(frame),
            GeometryModel::Planar => TopologyDomain::Cartesian,
        };
        let context = SourceArcContext::new(domain, None);
        let resolved = ResolvedMetric::Geodesic(metric);
        let space = Space::new(Frame::Crs("OGC:CRS84".into()), model).unwrap();
        let source = crate::io::parse_wkt(
            "GEOMETRYCOLLECTION(LINESTRING(0 0,0 0,0 0),LINESTRING EMPTY,\
             LINESTRING(10 20,10 20,10 20))",
        )
        .unwrap();
        let mut budget = ExpansionBudget::new("offset_curve", "tolerance");
        let remaining = budget.remaining();
        let result = geographic_raw_offset(
            &source,
            &resolved,
            &space,
            GeographicOffsetOptions {
                distance: 2.0,
                join: crate::geometry::BufferJoinStyle::Round,
                miter_limit: 5.0,
                tolerance: None,
            },
            &context,
            &mut budget,
        )
        .unwrap()
        .expect("constant original paths need no normal continuation");
        let Shape::GeometryCollection(members) = result else {
            panic!("the original raw member tree is retained");
        };
        assert_eq!(members.len(), 3);
        assert!(members.iter().all(Shape::is_empty));
        assert_eq!(budget.remaining(), remaining);
    }

    #[rstest::rstest]
    #[case::local(0.1)]
    #[case::wide(2.0)]
    #[cfg_attr(miri, ignore = "PROJ metric construction")]
    fn mixed_raw_focal_rejection_precedes_row_publication(#[case] distance: f64) {
        let frame = crate::geographic::GeographicFrame::crs84();
        let metric = GeodesicMetric::from_retained("OGC:CRS84", frame, 1.0, 0.0, None).unwrap();
        let context = SourceArcContext::new(TopologyDomain::Chart(frame), None);
        let resolved = ResolvedMetric::Geodesic(metric);
        let space = Space::new(Frame::Crs("OGC:CRS84".into()), GeometryModel::Chart).unwrap();
        let source = crate::io::parse_wkt(
            "GEOMETRYCOLLECTION(LINESTRING(0 60,1 70,2 60),LINESTRING(0 85,10 85))",
        )
        .unwrap();
        let mut budget = ExpansionBudget::new("offset_curve", "tolerance");
        let remaining = budget.remaining();
        let result = geographic_raw_offset(
            &source,
            &resolved,
            &space,
            GeographicOffsetOptions {
                distance,
                join: crate::geometry::BufferJoinStyle::Round,
                miter_limit: 5.0,
                tolerance: None,
            },
            &context,
            &mut budget,
        );
        let error = result.expect_err("the original parallel exceeds its focal distance");
        assert!(error.to_string().contains("global focal family"));
        assert_eq!(budget.remaining(), remaining);
    }

    #[test]
    fn pole_ports_remain_distinct_without_changing_a_fully_collapsed_walk() {
        let frame = crate::geographic::GeographicFrame::crs84();
        let domain = TopologyDomain::Chart(frame);
        let before = Point::new_raw_xy(10.0, 85.0);
        let incoming = Point::new_raw_xy(100.0, 90.0);
        let outgoing = Point::new_raw_xy(-80.0, 90.0);
        let path = [(before, ()), (incoming, ()), (outgoing, ()), (before, ())];
        assert!(!collapsed_walk(domain, &path));
        assert!(!same_published_position(domain, incoming, outgoing));
        let collapsed = [(incoming, ()), (outgoing, ())];
        assert!(collapsed_walk(domain, &collapsed));
    }

    #[rstest::rstest]
    #[case::sphere(0.0)]
    #[case::oblate(1.0 / 298.257_223_563)]
    #[cfg_attr(miri, ignore = "PROJ metric construction")]
    fn joined_chart_offset_accepts_an_away_facing_polar_corner(#[case] flattening: f64) {
        let metric = GeodesicMetric::from_retained(
            "OGC:CRS84",
            crate::geographic::GeographicFrame::crs84(),
            1.0,
            flattening,
            None,
        )
        .unwrap();
        let frame = metric.frame;
        let context = SourceArcContext::new(TopologyDomain::Chart(frame), None);
        let resolved = ResolvedMetric::Geodesic(metric);
        let space = Space::new(Frame::Crs("OGC:CRS84".into()), GeometryModel::Chart).unwrap();
        let source = crate::io::parse_wkt("LINESTRING(0 89,1 85,2 89)").unwrap();
        let controls = || GeographicOffsetOptions {
            distance: -0.1,
            join: crate::geometry::BufferJoinStyle::Round,
            miter_limit: 5.0,
            tolerance: Some(0.001),
        };
        let result = geographic_raw_offset(
            &source,
            &resolved,
            &space,
            controls(),
            &context,
            &mut ExpansionBudget::new("offset_curve", "tolerance"),
        )
        .unwrap()
        .expect("the genuine away-facing requested join has a native Chart walk");
        assert!(!result.is_empty());
        let clean = super::super::stroke::geographic_clean_offset(
            &source,
            &resolved,
            &space,
            controls(),
            &context,
            &mut ExpansionBudget::new("offset_curve", "tolerance"),
        )
        .unwrap()
        .expect("the requested join shares its native footprint primitive");
        assert!(!clean.is_empty());
    }

    #[rstest::rstest]
    #[case::sphere(0.0)]
    #[case::oblate(1.0 / 298.257_223_563)]
    #[cfg_attr(miri, ignore = "native geographic topology")]
    fn joined_chart_offset_retains_a_pole_enclosing_round_sector(#[case] flattening: f64) {
        let metric = GeodesicMetric::from_retained(
            "OGC:CRS84",
            crate::geographic::GeographicFrame::crs84(),
            1.0,
            flattening,
            None,
        )
        .unwrap();
        let frame = metric.frame;
        let context = SourceArcContext::new(TopologyDomain::Chart(frame), None);
        let resolved = ResolvedMetric::Geodesic(metric);
        let space = Space::new(Frame::Crs("OGC:CRS84".into()), GeometryModel::Chart).unwrap();
        let source = crate::io::parse_wkt("LINESTRING(0 80,1 85,2 80)").unwrap();
        let controls = || GeographicOffsetOptions {
            distance: 0.1,
            join: crate::geometry::BufferJoinStyle::Round,
            miter_limit: 5.0,
            tolerance: Some(0.001),
        };
        let raw = geographic_raw_offset(
            &source,
            &resolved,
            &space,
            controls(),
            &context,
            &mut ExpansionBudget::new("offset_curve", "tolerance"),
        )
        .unwrap()
        .expect("the source-directed pole-enclosing sector has a native Raw walk");
        let clean = super::super::stroke::geographic_clean_offset(
            &source,
            &resolved,
            &space,
            controls(),
            &context,
            &mut ExpansionBudget::new("offset_curve", "tolerance"),
        )
        .unwrap()
        .expect("the same sector is observed by its native Clean footprint");
        assert!(!raw.is_empty() && !clean.is_empty());
    }

    #[rstest::rstest]
    #[case::sphere_left(0.0, 0.1)]
    #[case::sphere_right(0.0, -0.1)]
    #[case::oblate_left(1.0 / 298.257_223_563, 0.1)]
    #[case::oblate_right(1.0 / 298.257_223_563, -0.1)]
    #[cfg_attr(miri, ignore = "native geographic topology")]
    fn joined_raw_walk_shares_polar_and_pole_free_sources(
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
        let context = SourceArcContext::new(TopologyDomain::Chart(frame), None);
        let resolved = ResolvedMetric::Geodesic(metric);
        let space = Space::new(Frame::Crs("OGC:CRS84".into()), GeometryModel::Chart).unwrap();
        let source = crate::io::parse_wkt(if distance > 0.0 {
            "GEOMETRYCOLLECTION(LINESTRING(0 80,1 85,2 80),LINESTRING(0 0,1 0))"
        } else {
            "GEOMETRYCOLLECTION(LINESTRING(0 89,1 85,2 89),LINESTRING(0 0,1 0))"
        })
        .unwrap();
        let options = || GeographicOffsetOptions {
            distance,
            join: crate::geometry::BufferJoinStyle::Round,
            miter_limit: 5.0,
            tolerance: Some(0.001),
        };
        let result = geographic_raw_offset(
            &source,
            &resolved,
            &space,
            options(),
            &context,
            &mut ExpansionBudget::new("offset_curve", "tolerance"),
        )
        .unwrap()
        .expect("the joined and pole-free requested walks have native admission");
        let Shape::GeometryCollection(members) = result else {
            panic!("the original raw member tree is retained");
        };
        let [first, second, ..] = members.as_slice() else {
            panic!("the joined and pole-free walks retain their member slots");
        };
        assert!(!first.is_empty());
        assert!(!second.is_empty());
        assert!(
            super::super::stroke::geographic_clean_offset(
                &source,
                &resolved,
                &space,
                options(),
                &context,
                &mut ExpansionBudget::new("offset_curve", "tolerance"),
            )
            .unwrap()
            .is_some()
        );
    }

    #[test]
    #[cfg_attr(miri, ignore = "PROJ metric construction")]
    fn joined_raw_row_coarsens_optional_samples_before_later_publication() {
        let mut model = crate::crs::metric_model(Some("OGC:CRS84")).unwrap();
        let MetricModel::Geodesic { sphere, .. } = &mut model else {
            unreachable!("the original CRS is geographic");
        };
        *sphere = Some(SelectedSphere::Radius(SphereRadius::new(1.0).unwrap()));
        let metric = GeodesicMetric::from_model(&model).unwrap();
        let context = SourceArcContext::new(TopologyDomain::Spherical(metric.frame), None);
        let resolved = ResolvedMetric::Geodesic(metric);
        let space = Space::new(Frame::Crs("OGC:CRS84".into()), GeometryModel::Spherical).unwrap();
        let source = crate::io::parse_wkt(
            "GEOMETRYCOLLECTION(LINESTRING EMPTY,LINESTRING(-30 0,0 0,0 30),LINESTRING(80 -10,80 10))",
        )
        .unwrap();
        let options = || GeographicOffsetOptions {
            distance: -0.1,
            join: crate::geometry::BufferJoinStyle::Round,
            miter_limit: 5.0,
            tolerance: None,
        };
        let unrestricted = geographic_raw_offset(
            &source,
            &resolved,
            &space,
            options(),
            &context,
            &mut ExpansionBudget::new("offset_curve", "tolerance"),
        )
        .unwrap()
        .unwrap();
        let mut paths = Vec::new();
        row::collect_paths(
            &unrestricted,
            &mut paths,
            &mut SharedShapeOwners::for_collections(),
        )
        .unwrap();
        assert!(paths[0].len() > 4);
        let mut budget = ExpansionBudget::new("offset_curve", "tolerance");
        budget.add(GENERATED_ITEM_LIMIT.wrapping_sub(6)).unwrap();
        let result =
            geographic_raw_offset(&source, &resolved, &space, options(), &context, &mut budget)
                .unwrap()
                .unwrap();
        assert_eq!(budget.remaining(), 0);
        let Shape::GeometryCollection(members) = &result else {
            panic!("the original Raw member tree survives coarsening");
        };
        assert!(members[0].is_empty());
        let mut paths = Vec::new();
        row::collect_paths(
            &result,
            &mut paths,
            &mut SharedShapeOwners::for_collections(),
        )
        .unwrap();
        assert_eq!(paths.len(), 2);
        assert_eq!(paths[0].len(), 4);
        assert_eq!(paths[1].len(), 2);
    }
}
