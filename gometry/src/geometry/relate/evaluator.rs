use std::cell::{Cell, OnceCell};
use std::cmp::Ordering;
use std::ops::ControlFlow;

use crate::collections::{HashSet, HashSetExt as _, collection_hash_state};
use crate::error::{ResourceError, Result};
use crate::geometry::overlay::{
    ExactPointForest, StagedExactSources, StagedRelationItem, StagedSourceComponent,
    homogeneous_midpoint,
};
use crate::geometry::predicate_spec::Predicate;
use crate::geometry::relate::matrix_predicates::{self, CellMask};
use crate::geometry::relate::{De9im, De9imInterval, Loc, OperandShape};
use crate::geometry::segments::contact::TouchLocation;
use crate::geometry::segments::crossing_point_with;
use crate::geometry::source_support::{
    OccupiedToward, PointMembership, SourcePointLocation, cartesian_row_point_location,
    cartesian_row_point_location_and_area, occupied_toward,
};
#[cfg(test)]
use crate::geometry::source_support::{
    cartesian_row_exact_offset_location_and_area, cartesian_row_exact_point_location_and_area,
};
use crate::geometry::storage::{PackedRow, ShapeRow};
use crate::geometry::tessellation::exact::{ExactDyadic, compare_ratios};
use crate::geometry::{
    Bounds, CompiledPattern, Contact, Coordinates as _, Dimension, GeometryErrorKind, HashMap,
    Point, PointKey, PreparedPlan, PreparedPointQueries, RingKind, Segment, Shape, XY, dimension,
    for_each_candidate_pair, ring_winding, same_point, segment_contact_exact,
};

mod atoms;
mod contacts;
mod exhaustive;
mod model;
mod points;
mod query;
mod rectangle;
mod sides;
mod staging;
mod witnesses;

pub(crate) use rectangle::rectangle_intersects_row;

#[cfg(test)]
mod tests;

use model::{
    AtomPoint, Component, ContactEvent, Coverage, EventKind, EventPoint, EventPointKind, ExactAtom,
    ExactCoordinates, Operand, SourceCertificates, StagedGeometry, by_operand, by_operand_mut,
    opposite_operand, staged_operand,
};
#[cfg(test)]
use query::EndOnly;
use query::{LOCATIONS, MatrixQuery, PatternQuery, PredicateQuery, Query};

pub(crate) fn relate(left: &PreparedPlan, right: &PreparedPlan) -> Result<De9im> {
    let operands = [Operand::from_plan(left), Operand::from_plan(right)];
    evaluate(&operands, &MatrixQuery)
}

pub(crate) fn predicate(
    left: &PreparedPlan,
    right: &PreparedPlan,
    predicate: Predicate,
) -> Result<bool> {
    let operands = [Operand::from_plan(left), Operand::from_plan(right)];
    evaluate(&operands, &PredicateQuery(predicate))
}

pub(crate) fn predicate_rows(
    left: ShapeRow<'_>,
    right: ShapeRow<'_>,
    predicate: Predicate,
) -> Result<bool> {
    let operands = [Operand::from_row(left), Operand::from_row(right)];
    evaluate(&operands, &PredicateQuery(predicate))
}

pub(crate) fn predicate_prepared_row(
    plan: &PreparedPlan,
    row: ShapeRow<'_>,
    plan_is_left: bool,
    predicate: Predicate,
) -> Result<bool> {
    let plan = Operand::from_plan(plan);
    let row = Operand::from_row(row);
    let operands = if plan_is_left {
        [plan, row]
    } else {
        [row, plan]
    };
    evaluate(&operands, &PredicateQuery(predicate))
}

pub(crate) fn pattern(
    left: &PreparedPlan,
    right: &PreparedPlan,
    pattern: CompiledPattern,
) -> Result<bool> {
    let operands = [Operand::from_plan(left), Operand::from_plan(right)];
    evaluate(&operands, &PatternQuery(pattern))
}

fn evaluate<Q: Query>(operands: &[Operand<'_>; 2], query: &Q) -> Result<Q::Output> {
    evaluate_mode::<Q, true>(operands, query)
}

fn evaluate_mode<Q: Query, const SATURATE: bool>(
    operands: &[Operand<'_>; 2],
    query: &Q,
) -> Result<Q::Output> {
    use self::contacts::contact_sweep;
    use self::exhaustive::exhaustive_pass;
    use self::points::{
        operand_shape, point_only_phase, row_dimension, settle_disjoint_interiors,
        settle_empty_operands,
    };
    use self::rectangle::rectangle_relation;
    use self::sides::initialize_clean_ring_sides;
    use self::staging::{
        apply_dimension_certificates, apply_staged_dimension_floors, row_certificates,
        stage_components,
    };
    use self::witnesses::representative_probes;

    if SATURATE {
        for point_operand in [
            matrix_predicates::Operand::Left,
            matrix_predicates::Operand::Right,
        ] {
            let Some(point_query) = query.point_membership(point_operand) else {
                continue;
            };
            let [left, right] = operands;
            let (point_operand, target) = match point_operand {
                matrix_predicates::Operand::Left => (left, right),
                matrix_predicates::Operand::Right => (right, left),
            };
            let Some(point) = point_operand.row.point() else {
                continue;
            };
            let matches = target.point_membership(point, point_query.membership)?;
            return Ok(point_query.result(matches));
        }
    }
    // Intersection observes union support, not repeated line-endpoint parity.
    // Flatten shared collection owners before occurrence-aware contact staging.
    if query.intersection_result(true).is_some() {
        let [left, right] = operands;
        let (left_set, right_set) = (left.compact_set()?, right.compact_set()?);
        if left_set.is_some() || right_set.is_some() {
            let left = left_set
                .as_ref()
                .map_or_else(|| left.reborrow(), |shape| Operand::from_row(shape.into()));
            let right = right_set
                .as_ref()
                .map_or_else(|| right.reborrow(), |shape| Operand::from_row(shape.into()));
            return evaluate_mode::<Q, SATURATE>(&[left, right], query);
        }
    }
    if SATURATE
        && operands[0].row.same_stored_geometry(operands[1].row)
        && let Some(answer) = query.same_stored_geometry(&operands[0])?
    {
        return Ok(answer);
    }
    let bounds = [operands[0].bounds(), operands[1].bounds()];
    if SATURATE && let Some(matrix) = rectangle_relation(operands, &bounds) {
        return Ok(query.decided_matrix(matrix));
    }
    if SATURATE && let Some(answer) = query.intersection_result(true) {
        let [left, right] = operands;
        if let [Some(lb), Some(rb)] = bounds
            && let Some(overlap) = bounds_overlap(lb, rb)
        {
            if rectangle::is_rectangle_matrix_operand(left.row, lb)
                && let Some(intersects) = rectangle_intersects_row(lb, right.row)
                && let Some(verdict) = query.intersection_result(intersects)
            {
                return Ok(verdict);
            }
            if rectangle::is_rectangle_matrix_operand(right.row, rb)
                && let Some(intersects) = rectangle_intersects_row(rb, left.row)
                && let Some(verdict) = query.intersection_result(intersects)
            {
                return Ok(verdict);
            }
            for (source, target) in [(left, right), (right, left)] {
                let mut hit: Result<bool> = Ok(false);
                source.candidate_points(overlap, 4, |point| {
                    match target.point_membership(point, PointMembership::BoundaryInclusive) {
                        Ok(true) => {
                            // A stored shell vertex can be cancelled by its own winding or holes.
                            if !source.row.has_area_parts() {
                                hit = Ok(true);
                                return ControlFlow::Break(());
                            }
                            match source.point_membership(point, PointMembership::BoundaryInclusive)
                            {
                                Ok(true) => {
                                    hit = Ok(true);
                                    ControlFlow::Break(())
                                },
                                Ok(false) => ControlFlow::Continue(()),
                                Err(error) => {
                                    hit = Err(error);
                                    ControlFlow::Break(())
                                },
                            }
                        },
                        Ok(false) => ControlFlow::Continue(()),
                        Err(error) => {
                            hit = Err(error);
                            ControlFlow::Break(())
                        },
                    }
                });
                if hit? {
                    return Ok(answer);
                }
            }
            if let Some(intersects) = pre_staging_overlap_edges_decide(left, right, overlap)?
                && let Some(verdict) = query.intersection_result(intersects)
            {
                return Ok(verdict);
            }
        }
    }
    let dimensions = [
        row_dimension(operands[0].row),
        row_dimension(operands[1].row),
    ];
    let shapes = [
        operand_shape(operands[0].row, dimensions[0]),
        operand_shape(operands[1].row, dimensions[1]),
    ];
    let empty = [dimensions[0].is_none(), dimensions[1].is_none()];
    let mut interval = De9imInterval::open(shapes[0], shapes[1]);
    settle_empty_operands(&mut interval, empty);
    if let [Some(left), Some(right)] = bounds
        && !left.intersects(right)
    {
        settle_disjoint_interiors(&mut interval);
    }
    if let Some(answer) = query.verdict(&interval) {
        return Ok(answer);
    }

    let certificates = if query.needs_dimensions() {
        let certificates = [
            row_certificates(operands[0].row)?,
            row_certificates(operands[1].row)?,
        ];
        apply_dimension_certificates(&mut interval, dimensions, certificates);
        certificates
    } else {
        [SourceCertificates::default(); 2]
    };
    if let Some(answer) = query.verdict(&interval) {
        return Ok(answer);
    }

    if let Some(answer) =
        point_only_phase::<Q, SATURATE>(&mut interval, operands, dimensions, certificates, query)?
    {
        return Ok(answer);
    }
    if let Some(answer) = query.verdict(&interval) {
        return Ok(answer);
    }

    let staged_sources =
        StagedExactSources::from_rows_for_relation([operands[0].row, operands[1].row].into_iter())?;
    let rows = [operands[0].row, operands[1].row];
    let mut staged = stage_components(staged_sources, &rows)?;
    apply_staged_dimension_floors(&mut interval, dimensions, &staged, query.needs_dimensions());
    if let Some(answer) = query.verdict(&interval) {
        return Ok(answer);
    }

    if let Some(answer) =
        representative_probes::<Q, SATURATE>(&mut interval, operands, &mut staged, query)?
    {
        return Ok(answer);
    }
    if let Some(answer) = query.verdict(&interval) {
        return Ok(answer);
    }

    let mut events = Vec::new();
    let mut coordinates = ExactCoordinates::default();
    let mut forest = ExactPointForest::with_capacity(staged.sources.segments(), 0);
    let sources = &staged.sources;
    let components = &mut staged.components;
    let segment_component = &staged.segment_component;
    let operand_has_ring = staged.operand_has_ring;
    if let Some(answer) = contact_sweep::<Q, SATURATE>(
        &mut interval,
        operands,
        query,
        sources,
        components,
        segment_component,
        operand_has_ring,
        &mut events,
        &mut coordinates,
    )? {
        return Ok(answer);
    }
    // Adjacent vertices of a clean winding ring have the same own-operand
    // node and edge labels. Inter-operand contacts retain every exceptional
    // node; dirty and collapsed components retain their full incidence.
    events.retain(|event| {
        let [left, right] = event.components.map(|id| {
            components
                .get(id as usize)
                .expect("contact component was admitted")
        });
        left.side != right.side
            || left.dirty
            || right.dirty
            || left.source.ring_kind != Some(RingKind::Winding)
            || right.source.ring_kind != Some(RingKind::Winding)
    });
    initialize_clean_ring_sides(operands, sources, components, &mut coordinates)?;
    if let Some(answer) = exhaustive_pass::<Q, SATURATE>(
        &mut interval,
        operands,
        query,
        &staged,
        &mut events,
        &mut forest,
        &mut coordinates,
    )? {
        return Ok(answer);
    }
    query.finish(&interval)
}

fn bounds_overlap(left: Bounds, right: Bounds) -> Option<Bounds> {
    let minx = left.minx().max(right.minx());
    let maxx = left.maxx().min(right.maxx());
    let miny = left.miny().max(right.miny());
    let maxy = left.maxy().min(right.maxy());
    (minx <= maxx && miny <= maxy).then(|| Bounds::new_raw(minx, miny, maxx, maxy))
}

const OVERLAP_EDGE_CAP: usize = 16;

fn collect_coords_edges_in_overlap(
    coords: &impl crate::geometry::Coordinates,
    overlap: Bounds,
    out: &mut Vec<Segment>,
) -> bool {
    let count = coords.coord_count();
    if count < 2 {
        return true;
    }
    let mut prev = coords.nth_coord(0).xy();
    for index in 1..count {
        let next = coords.nth_coord(index).xy();
        let (minx, maxx) = if prev.x <= next.x {
            (prev.x, next.x)
        } else {
            (next.x, prev.x)
        };
        let (miny, maxy) = if prev.y <= next.y {
            (prev.y, next.y)
        } else {
            (next.y, prev.y)
        };
        if maxx >= overlap.minx()
            && minx <= overlap.maxx()
            && maxy >= overlap.miny()
            && miny <= overlap.maxy()
        {
            if out.len() >= OVERLAP_EDGE_CAP {
                return false;
            }
            out.push(Segment {
                start: prev,
                end: next,
            });
        }
        prev = next;
    }
    true
}

fn segments_have_contact(left: &[Segment], right: &[Segment]) -> bool {
    for &a in left {
        let (ax0, ax1) = if a.start.x <= a.end.x {
            (a.start.x, a.end.x)
        } else {
            (a.end.x, a.start.x)
        };
        let (ay0, ay1) = if a.start.y <= a.end.y {
            (a.start.y, a.end.y)
        } else {
            (a.end.y, a.start.y)
        };
        for &b in right {
            let (bx0, bx1) = if b.start.x <= b.end.x {
                (b.start.x, b.end.x)
            } else {
                (b.end.x, b.start.x)
            };
            if ax1 < bx0 || bx1 < ax0 {
                continue;
            }
            let (by0, by1) = if b.start.y <= b.end.y {
                (b.start.y, b.end.y)
            } else {
                (b.end.y, b.start.y)
            };
            if ay1 < by0 || by1 < ay0 {
                continue;
            }
            if segment_contact_exact(a, b) != Contact::Disjoint {
                return true;
            }
        }
    }
    false
}

/// Lightweight exact intersection check over edges intersecting `overlap`
/// before allocating `StagedExactSources`. Handles line-vs-line pairs directly
/// and settles disjoint/contained hole-free single-ring polygon pairs when
/// neither ring's edges touch the other inside `overlap`.
fn pre_staging_overlap_edges_decide(
    left: &Operand<'_>,
    right: &Operand<'_>,
    overlap: Bounds,
) -> Result<Option<bool>> {
    if let (Some(left_line), Some(right_line)) = (left.row.line_coords(), right.row.line_coords()) {
        let mut left_edges = Vec::new();
        let mut right_edges = Vec::new();
        if collect_coords_edges_in_overlap(&left_line, overlap, &mut left_edges)
            && collect_coords_edges_in_overlap(&right_line, overlap, &mut right_edges)
        {
            return Ok(Some(segments_have_contact(&left_edges, &right_edges)));
        }
        return Ok(None);
    }

    if let (Some(mut left_rings), Some(mut right_rings)) =
        (left.row.polygon_rings(), right.row.polygon_rings())
        && let (Some(left_shell), Some(right_shell)) = (left_rings.next(), right_rings.next())
        && left_rings.next().is_none()
        && right_rings.next().is_none()
        && left_shell.coord_count() >= 4
        && right_shell.coord_count() >= 4
    {
        let mut left_edges = Vec::new();
        let mut right_edges = Vec::new();
        if !collect_coords_edges_in_overlap(&left_shell, overlap, &mut left_edges)
            || !collect_coords_edges_in_overlap(&right_shell, overlap, &mut right_edges)
        {
            return Ok(None);
        }
        if segments_have_contact(&left_edges, &right_edges) {
            return Ok(None);
        }
        // Neither ring touches the other: each connected closed curve lies in a
        // single complementary component of the other's ring.
        let left_seed = left_shell.nth_coord(0);
        if right.point_membership(left_seed, PointMembership::BoundaryInclusive)? {
            return Ok((!ring_winding(&left_shell).is_degenerate()).then_some(true));
        }
        let right_seed = right_shell.nth_coord(0);
        if left.point_membership(right_seed, PointMembership::BoundaryInclusive)? {
            return Ok((!ring_winding(&right_shell).is_degenerate()).then_some(true));
        }
        return Ok(Some(false));
    }
    Ok(None)
}
