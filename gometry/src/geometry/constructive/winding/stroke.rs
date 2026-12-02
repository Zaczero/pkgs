//! Prepared Cartesian style footprints and capacity-admitted stroke rows.

use super::loops::LoopColumns;
use super::*;
use crate::geometry::ProposalCapacity;

/// Immutable style geometry retained through row preflight and publication.
pub(in crate::geometry::constructive) struct PreparedStroke {
    image: StrokeImage,
}

/// Each footprint owns only the geometry and styles applicable to its source.
enum StrokeImage {
    /// A source with no direction contributes the ordinary metric disk.
    Disk { center: Point, radius: f64 },
    /// Caps are meaningful only for an open literal source.
    Open {
        right: WalkPlan<'static>,
        left: WalkPlan<'static>,
        cap: BufferCapStyle,
    },
    /// A closed source has two cyclic sides and no end caps.
    Closed {
        right: WalkPlan<'static>,
        left: WalkPlan<'static>,
    },
    /// An offset followed by the literal source, with flat coincident ends.
    Sided { walk: WalkPlan<'static> },
}

impl PreparedStroke {
    /// A directionless selected source uses the ordinary metric disk.
    pub(in crate::geometry::constructive) const fn disk(center: Point, radius: f64) -> Self {
        Self {
            image: StrokeImage::Disk { center, radius },
        }
    }

    /// Retain a signed raw side and its original return path for a sided strip.
    pub(in crate::geometry::constructive) fn sided(
        chain: &CoordSeq,
        distance: f64,
        rule: WalkJoinRule,
    ) -> Result<Option<Self>> {
        let Some(source) = super::super::offset::offset_source(chain)? else {
            return Ok(None);
        };
        let (mut points, closed) = source.into_geometry();
        if closed {
            points.push(*points.first().expect("a cyclic source has an endpoint"));
        }
        if distance > 0.0 {
            points.reverse();
        }
        let walk = WalkPlan::from_owned(points, false, distance.abs(), rule)?
            .ok_or_else(|| GeometryErrorKind::unrepresentable_output("buffer"))?;
        Ok(Some(Self {
            image: StrokeImage::Sided { walk },
        }))
    }

    /// Prepare one original path once; empty input contributes no footprint.
    pub(in crate::geometry::constructive) fn new(
        chain: &CoordSeq,
        radius: f64,
        cap: BufferCapStyle,
        rule: WalkJoinRule,
    ) -> Result<Option<Self>> {
        let mut points = Vec::with_capacity(chain.len());
        points.extend(chain.iter_coords().map(Point::to_xy));
        dedup_consecutive_points(&mut points);
        match points.as_slice() {
            [] => return Ok(None),
            [point] => return Ok(Some(Self::disk(*point, radius))),
            _ => {},
        }
        if points.len() >= 3
            && let Some(extent) = collinear_extent(&points)
        {
            points.clear();
            points.extend_from_slice(&extent);
        }
        let closed = points
            .first()
            .zip(points.last())
            .is_some_and(|(first, last)| same_point(*first, *last));
        if closed {
            points.pop();
        }
        let mut backward = Vec::with_capacity(points.len());
        if closed {
            backward.push(*points.first().expect("a cyclic path has a source start"));
            backward.extend(points.iter().skip(1).rev().copied());
        } else {
            backward.extend(points.iter().rev().copied());
        }
        let right = WalkPlan::from_owned_stroke(points, closed, radius, rule)?
            .ok_or_else(|| GeometryErrorKind::unrepresentable_output("buffer"))?;
        let left = WalkPlan::from_owned_stroke(backward, closed, radius, rule)?
            .ok_or_else(|| GeometryErrorKind::unrepresentable_output("buffer"))?;
        Ok(Some(Self {
            image: if closed {
                StrokeImage::Closed { right, left }
            } else {
                StrokeImage::Open { right, left, cap }
            },
        }))
    }

    /// Lowest-fidelity open observation, including mandatory cap contact sites.
    pub(in crate::geometry::constructive) fn minimum(
        &self,
        tolerance: Option<f64>,
    ) -> Result<usize> {
        match &self.image {
            // Three distinct native vertices; the common disk proposal needs
            // one temporary closing occurrence, released before the next disk.
            StrokeImage::Disk { .. } => Ok(3),
            StrokeImage::Open { .. } => {
                super::super::walk::minimum_emission(|sink| self.emit_open(tolerance, sink))
            },
            StrokeImage::Closed { right, left } => Ok(right
                .mandatory_observation_count(tolerance)?
                .saturating_add(left.mandatory_observation_count(tolerance)?)),
            StrokeImage::Sided { walk } => Ok(walk
                .mandatory_observation_count(tolerance)?
                .saturating_add(walk.source_len())),
        }
    }

    fn emit_open<S: WalkSink + ?Sized>(
        &self,
        tolerance: Option<f64>,
        sink: &mut S,
    ) -> Result<bool> {
        let StrokeImage::Open { right, left, cap } = &self.image else {
            unreachable!("open emission belongs to an open prepared stroke");
        };
        let (enx, eny) = right.last_normal();
        let (snx, sny) = left.last_normal();
        emit_stroke_loop(
            right,
            left,
            right.last_point(),
            enx,
            eny,
            right.first_point(),
            snx,
            sny,
            right.distance(),
            *cap,
            tolerance,
            sink,
        )
    }

    /// Append a complete read-only image; its accepted region is charged later.
    pub(in crate::geometry::constructive) fn append(
        &self,
        loops: &mut Vec<LoopColumns>,
        tolerance: Option<f64>,
        capacity: ProposalCapacity<'_>,
    ) -> Result<bool> {
        match &self.image {
            StrokeImage::Disk { center, radius } => {
                loops.push(super::loops::circle_loop(
                    *center, *radius, tolerance, capacity,
                )?);
                Ok(true)
            },
            StrokeImage::Open { .. } => {
                let proposal = super::super::walk::propose_emission(
                    |sink| self.emit_open(tolerance, sink),
                    false,
                    capacity,
                    true,
                )?;
                let (columns, clean) =
                    proposal.expect("nonfinite stroke proposals return an error");
                let (xs, ys, _) = columns.into_columns();
                loops.push((xs, ys));
                Ok(clean)
            },
            StrokeImage::Closed { right, left } => {
                let left_minimum = left.mandatory_observation_count(tolerance)?;
                let (right_columns, ()) = super::super::walk::propose_emission(
                    |sink| right.emit_into(tolerance, sink),
                    false,
                    capacity.reserve(left_minimum)?,
                    true,
                )?
                .expect("nonfinite cyclic proposals return an error");
                let (left_columns, ()) = super::super::walk::propose_emission(
                    |sink| left.emit_into(tolerance, sink),
                    false,
                    capacity.reserve(right_columns.len())?,
                    true,
                )?
                .expect("nonfinite cyclic proposals return an error");
                let (xs, ys, _) = right_columns.into_columns();
                loops.push((xs, ys));
                let (xs, ys, _) = left_columns.into_columns();
                loops.push((xs, ys));
                Ok(right
                    .joins
                    .iter()
                    .chain(&left.joins)
                    .all(|join| !matches!(join, WalkJoin::Excursion)))
            },
            StrokeImage::Sided { walk } => {
                let (columns, ()) = super::super::walk::propose_emission(
                    |sink| walk.emit_into(tolerance, sink),
                    false,
                    capacity.reserve(walk.source_len())?,
                    true,
                )?
                .expect("nonfinite sided proposals return an error");
                let (mut xs, mut ys, _) = columns.into_columns();
                xs.reserve(walk.source_len());
                ys.reserve(walk.source_len());
                xs.extend(walk.source_points().iter().rev().map(|point| point.x));
                ys.extend(walk.source_points().iter().rev().map(|point| point.y));
                loops.push((xs, ys));
                Ok(walk
                    .joins
                    .iter()
                    .all(|join| !matches!(join, WalkJoin::Excursion)))
            },
        }
    }
}

/// All immutable style plans and their mandatory input-proportional observations.
pub(in crate::geometry::constructive) struct StrokeRow {
    strokes: Vec<PreparedStroke>,
    minima: Vec<usize>,
}

impl StrokeRow {
    /// Retain geometric plans and their exact mandatory observation census.
    pub(in crate::geometry::constructive) fn new(
        strokes: Vec<PreparedStroke>,
        tolerance: Option<f64>,
    ) -> Result<Self> {
        let minima = strokes
            .iter()
            .map(|stroke| stroke.minimum(tolerance))
            .collect::<Result<Vec<_>>>()?;
        Ok(Self { strokes, minima })
    }

    /// Stored mandatory observation sites, excluding temporary disk closure.
    pub(in crate::geometry::constructive) fn minimum_sites(&self) -> usize {
        self.minima
            .iter()
            .fold(0_usize, |sum, &count| sum.saturating_add(count))
    }

    /// Whether no admitted source contributes a footprint.
    pub(in crate::geometry::constructive) const fn is_empty(&self) -> bool {
        self.strokes.is_empty()
    }

    /// Propose a row within one envelope while preserving later mandatory work.
    pub(in crate::geometry::constructive) fn propose(
        &self,
        tolerance: Option<f64>,
        capacity: ProposalCapacity<'_>,
    ) -> Result<(Vec<LoopColumns>, bool)> {
        capacity.check_additional(self.minimum_sites())?;
        let mut remaining = self
            .minima
            .iter()
            .fold(0_usize, |sum, &count| sum.saturating_add(count));
        let mut occupied = 0_usize;
        let mut loops = Vec::with_capacity(self.strokes.len());
        let mut clean = true;
        for (stroke, &minimum) in self.strokes.iter().zip(&self.minima) {
            remaining = remaining.saturating_sub(minimum);
            let reserve = occupied.saturating_add(remaining);
            let before = loops.len();
            clean &= stroke.append(&mut loops, tolerance, capacity.reserve(reserve)?)?;
            for (xs, _) in loops.iter().skip(before) {
                occupied = occupied.saturating_add(xs.len());
            }
        }
        Ok((loops, clean))
    }
}

/// Stroke lineal input through the winding engine. The requested cap applies
/// at each open source-chain endpoint; interior turns, including reversals,
/// follow `rule`. Overlapping strokes (self-intersections, sharp folds,
/// multi-part overlaps) resolve in the `winding >= 1` selection; zero-length
/// chains are disks (GEOS semantics).
/// `None` means that no usable constructive loop remained; non-finite
/// derived coordinates are returned as typed errors.
pub(in crate::geometry) fn winding_stroke_budgeted(
    chains: impl IntoIterator<Item = impl AsRef<CoordSeq>>,
    distance: f64,
    cap_style: BufferCapStyle,
    rule: WalkJoinRule,
    tolerance: Option<f64>,
    budget: &mut ExpansionBudget,
) -> Result<Option<Shape>> {
    let mut strokes = Vec::new();
    for chain in chains {
        if let Some(stroke) = PreparedStroke::new(chain.as_ref(), distance, cap_style, rule)? {
            strokes.push(stroke);
        }
    }
    let row = StrokeRow::new(strokes, tolerance)?;
    publish_stroke_row(&row, tolerance, budget)
}

/// Publish a complete row, coarsening only optional observations on overflow.
fn publish_stroke_row(
    row: &StrokeRow,
    tolerance: Option<f64>,
    budget: &mut ExpansionBudget,
) -> Result<Option<Shape>> {
    if row.is_empty() {
        return Ok(Some(Shape::empty_polygon()));
    }
    let mut refinement = super::region::CapacityRefinement::new(row.minimum_sites());
    loop {
        let capacity = budget
            .proposal_capacity(row.minimum_sites())
            .reserve(refinement.held().min(budget.remaining()))?;
        let (loops, clean) = row.propose(tolerance, capacity)?;
        let observations = loops
            .iter()
            .fold(0_usize, |sum, (xs, _)| sum.saturating_add(xs.len()));
        // A simple excursion-free sole loop needs no comparison drawing.
        if clean
            && let [(xs, ys)] = loops.as_slice()
            && let Some(polygon) = simple_positive_loop_polygon(xs, ys)?
        {
            let count = polygon
                .shell()
                .expect("a native stroke has a shell")
                .coords()
                .len();
            if count > budget.remaining() && refinement.coarsen(observations, count, budget) {
                continue;
            }
            budget.add(count)?;
            return Ok(Some(Shape::Polygon(polygon)));
        }
        let drawing = super::region::draw_loops(&loops, budget.operation())?;
        drop(loops);
        let faces = super::region::face_windings(&drawing, |()| [1])
            .into_iter()
            .map(|[winding]| winding >= 1)
            .collect();
        let selected = super::region::select(&drawing, faces, budget.operation())?;
        let count = selected.coordinate_count();
        if count == 0 {
            return Ok(None);
        }
        if count > budget.remaining() && refinement.coarsen(observations, count, budget) {
            continue;
        }
        let parts = selected.publish(super::region::Publication::Generated, budget)?;
        return Ok(Some(polygon_parts_to_shape(parts)));
    }
}

/// One positive-winding loop as a directly valid polygon: close the columns
/// into a ring and accept only a simple result; all other cases use the same
/// exact winding selection as overlapping loops.
fn simple_positive_loop_polygon(xs: &[f64], ys: &[f64]) -> Result<Option<Polygon>> {
    if xs.len() < 3 {
        return Ok(None);
    }
    // This remains a read-only candidate until selection and size admission.
    let capacity = xs.len().wrapping_add(1);
    let mut ring_xs = Vec::with_capacity(capacity);
    let mut ring_ys = Vec::with_capacity(capacity);
    ring_xs.extend_from_slice(xs);
    ring_ys.extend_from_slice(ys);
    ring_xs.push(*xs.first().expect("nonempty stroke loop"));
    ring_ys.push(*ys.first().expect("nonempty stroke loop"));
    let ring = CoordSeq::try_from_vecs(ring_xs, ring_ys, None, None)?;
    if ring_winding(&ring).is_ccw()
        && Shape::LineString(LineSeq::from_proven(ring.clone())).is_simple()?
    {
        Ok(Some(Polygon::new(Ring::try_from_closed(ring)?, Vec::new())))
    } else {
        Ok(None)
    }
}

/// One-sided strips share the winding stroke's positive-face selection. Each
/// source contributes one source/offset ring; a simple sole ring needs no
/// arrangement, while overlapping or self-crossing rings are selected together.
pub(in crate::geometry) fn winding_sided_stroke_budgeted(
    chains: &[&CoordSeq],
    distance: f64,
    rule: WalkJoinRule,
    tolerance: Option<f64>,
    budget: &mut ExpansionBudget,
) -> Result<Shape> {
    let mut strokes = Vec::with_capacity(chains.len());
    for chain in chains {
        if let Some(stroke) = PreparedStroke::sided(chain, distance, rule)? {
            strokes.push(stroke);
        }
    }
    let row = StrokeRow::new(strokes, tolerance)?;
    publish_stroke_row(&row, tolerance, budget)?
        .ok_or_else(|| GeometryErrorKind::unrepresentable_output("buffer"))
}

/// Direct bounded test entry to the same production stroke-row owner.
#[cfg(test)]
pub(crate) fn winding_stroke(
    chains: &[&CoordSeq],
    distance: f64,
    cap_style: BufferCapStyle,
    rule: WalkJoinRule,
    tolerance: Option<f64>,
) -> Option<Shape> {
    let mut budget = ExpansionBudget::new("constructive test", "tolerance");
    winding_stroke_budgeted(chains, distance, cap_style, rule, tolerance, &mut budget)
        .expect("bounded constructive test must not exhaust generated-work budget")
}

/// The extent segment `[lo, hi]` of a monotone collinear chain with at least
/// three distinct-adjacent vertices, or `None` when the chain bends or reverses.
/// Only monotone chains can collapse to the extent without changing which
/// source vertices own endpoint caps and interior joins.
pub(super) fn collinear_extent(chain: &[Point]) -> Option<[Point; 2]> {
    let (&anchor, tail) = chain.split_first()?;
    let direction = *tail.iter().find(|point| !same_point(**point, anchor))?;
    if chain
        .iter()
        .any(|&point| orientation(anchor, direction, point) != Orientation::Collinear)
    {
        return None;
    }
    if chain
        .array_windows::<3>()
        .any(|[a, b, c]| middle_outside_segment_bounds(*a, *b, *c))
    {
        return None;
    }
    // One non-constant ordinate orders every point on a collinear chain.
    // Comparing stored coordinates avoids the distance square and dot
    // product, both of which can overflow for finite opposite-sign sources.
    let axis_x = !same_topological_coordinate(direction.x, anchor.x);
    let ordinate = |point: &Point| {
        if axis_x { point.x } else { point.y }
    };
    let lo = *chain
        .iter()
        .min_by(|left, right| ordinate(left).total_cmp(&ordinate(right)))?;
    let hi = *chain
        .iter()
        .max_by(|left, right| ordinate(left).total_cmp(&ordinate(right)))?;
    Some([lo, hi])
}

#[expect(
    clippy::too_many_arguments,
    reason = "the stroke emitter receives one immutable plan per side plus the output sink; bundling them would obscure the two-sided walk"
)]
fn emit_stroke_loop<S: WalkSink + ?Sized>(
    right_plan: &WalkPlan<'_>,
    left_plan: &WalkPlan<'_>,
    end: Point,
    enx: f64,
    eny: f64,
    start: Point,
    snx: f64,
    sny: f64,
    distance: f64,
    cap_style: BufferCapStyle,
    tolerance: Option<f64>,
    sink: &mut S,
) -> Result<bool> {
    // Forward (right) side, end cap, backward (left) side, start cap.
    let right_clean = stroke_side(right_plan, tolerance, sink)?;
    emit_cap_with_peer(
        end,
        enx,
        eny,
        start,
        distance,
        cap_style,
        tolerance,
        right_plan.source_len().wrapping_sub(1) as u32,
        sink,
    )?;
    let left_clean = stroke_side(left_plan, tolerance, sink)?;
    emit_cap_with_peer(
        start, snx, sny, end, distance, cap_style, tolerance, 0, sink,
    )?;
    Ok(right_clean && left_clean)
}

/// One directed side of a stroke: right-offset edges with the polygon
/// join rules. The left-side caller supplies a plan over the reversed walk.
/// Emit one stroke side; `true` when no join fell back to an
/// `Excursion` — a consuming inside `Cross` trims its overlap away, but
/// an excursion lobe cancels ONLY in the winding selection, so its raw
/// loop can never be a directly valid ring.
pub(crate) fn stroke_side<S: WalkSink + ?Sized>(
    plan: &WalkPlan<'_>,
    tolerance: Option<f64>,
    sink: &mut S,
) -> Result<bool> {
    let excursion_free = plan
        .joins
        .iter()
        .all(|join| !matches!(join, WalkJoin::Excursion));
    plan.emit_into(tolerance, sink)?;
    Ok(excursion_free)
}
