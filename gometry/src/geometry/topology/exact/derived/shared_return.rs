//! Boundary projection for a principal-strip shell with a shared hole return.
//!
//! Active cycles are proved on original intervals before they enter grid reconstruction.
//! Surviving clips keep their original field donors; cancelled intervals can donate only
//! at an independently established site.

use super::{ChartGridEvent, chart_grid_cross, strictly_inside};
use crate::error::{ResourceError, Result};
use crate::geographic::GeographicFrame;
use crate::geometry::ordinates::GridCrossingKey;
use crate::geometry::segments::ordering;
use crate::geometry::topology::exact::{
    self, ChartPieceId, ExactChartPiece, ExactChartPoint, ExactGeographicChartInventory,
    ExactRational, ExactSourceRange, SourceEdgeId, source_chart_point,
};
use crate::geometry::{Point, PointKey};
use crate::work::Work;

/// A returned open clip and the continuation proved by its paired endpoint.
struct ReturnFragment {
    clip: Option<(usize, exact::GridReturnClip)>,
    after: usize,
}

/// One roster issues the fragment ordinals used to build and consume cycles.
#[derive(Default)]
struct ReturnFragments(Vec<ReturnFragment>);

impl ReturnFragments {
    const fn len(&self) -> usize {
        self.0.len()
    }

    fn push(&mut self, edge: usize, clip: exact::GridReturnClip) {
        self.0.push(ReturnFragment {
            clip: Some((edge, clip)),
            after: 0,
        });
    }

    /// Unconsumed occurrences in the order that issues endpoint ordinals.
    fn rows(&self) -> impl Iterator<Item = &(usize, exact::GridReturnClip)> {
        self.0.iter().map(|row| {
            row.clip
                .as_ref()
                .expect("endpoints precede cycle consumption")
        })
    }

    /// Link one uniquely paired junction and return its two source edges.
    #[expect(
        clippy::indexing_slicing,
        reason = "the paired endpoint census was enumerated over these rows"
    )]
    fn connect(&mut self, incoming: usize, outgoing: usize) -> [usize; 2] {
        self.0[incoming].after = outgoing;
        [incoming, outgoing].map(|id| self.0[id].clip.as_ref().expect("unconsumed endpoint row").0)
    }

    #[expect(
        clippy::indexing_slicing,
        reason = "a cycle starts at an ordinal in the fragment census"
    )]
    fn consumed(&self, id: usize) -> bool {
        self.0[id].clip.is_none()
    }

    /// Consume one clip. A complete endpoint pairing gives disjoint cycles.
    #[expect(
        clippy::indexing_slicing,
        reason = "the walk follows successors admitted by this roster"
    )]
    fn take(&mut self, id: usize) -> ((usize, exact::GridReturnClip), usize) {
        let row = &mut self.0[id];
        (row.clip.take().expect("degree-one cycle"), row.after)
    }
}

fn return_clip(
    a: Point,
    t: ExactRational,
    b: Point,
    u: ExactRational,
    work: &mut impl Work,
) -> Result<exact::GridReturnClip> {
    let ((a, t), (b, u)) = if t.try_cmp_with_work(&u, work)?.is_gt() {
        ((b, u), (a, t))
    } else {
        ((a, t), (b, u))
    };
    Ok(exact::GridReturnClip {
        endpoints: [a, b].map(|point| Point::new_raw_xy(point.x, point.y)),
        range: ExactSourceRange { start: t, end: u },
    })
}

fn return_covers(
    intervals: &[exact::GridReturnClip],
    clock: &ExactRational,
    work: &mut impl Work,
) -> Result<bool> {
    for interval in intervals {
        work.charge_into_error(1)?;
        if !clock
            .try_cmp_with_work(&interval.range.start, work)?
            .is_lt()
            && !clock.try_cmp_with_work(&interval.range.end, work)?.is_gt()
        {
            return Ok(true);
        }
    }
    Ok(false)
}

/// Maps original edge slots to the first active alias issued for each donor.
struct ReturnDonors(Vec<Option<SourceEdgeId>>);

impl ReturnDonors {
    #[expect(
        clippy::indexing_slicing,
        reason = "bindings retain original edge ordinals"
    )]
    fn retain_first(&mut self, original: usize, active: SourceEdgeId) -> SourceEdgeId {
        *self.0[original].get_or_insert(active)
    }

    #[expect(
        clippy::indexing_slicing,
        reason = "original edges and boundaries share this retained census"
    )]
    fn retained(&self, original: usize) -> Option<SourceEdgeId> {
        self.0[original]
    }
}

impl ExactGeographicChartInventory {
    /// Project the original occupied cycles when a simple shell and its sole
    /// hole share exact original intervals in one principal strip.
    /// The occupied boundary retains original edge clocks; only its winding
    /// direction can oppose a hole edge's authored direction.
    pub(in crate::geometry::topology) fn deactivate_grid_shared_return(
        &mut self,
        axes: crate::geometry::CoordinateAxes,
        work: &mut impl Work,
    ) -> Result<()> {
        let [shell, hole] = self.rings.as_slice() else {
            return Ok(());
        };
        let [polygon] = self.polygons.as_slice() else {
            return Ok(());
        };
        if self.frame != GeographicFrame::crs84()
            || self.pieces.len() != self.edges.len()
            || shell.hole
            || !hole.hole
            || shell.interior.is_some()
            || hole.interior.is_some()
            || shell.source_edges.len() < 3
            || hole.source_edges.len() < 3
        {
            return Ok(());
        }
        let first = shell.source_edges.start;
        let last = hole.source_edges.end;
        let split = (first..hole.source_edges.start).len();
        let len = (first..last).len();
        work.charge_product_into_error(len, 3)?;
        let mut points = Vec::with_capacity(len);
        let mut longitude = [f64::INFINITY, f64::NEG_INFINITY];
        for source in first..last {
            work.charge_into_error(1)?;
            let [a, b] = self.source_edge_points(SourceEdgeId(source as u32));
            if crate::geometry::same_point(a, b)
                || [a, b]
                    .iter()
                    .any(|p| p.x.abs() >= 180.0 || p.y.abs() >= 90.0)
            {
                return Ok(());
            }
            longitude = [
                longitude[0].min(a.x).min(b.x),
                longitude[1].max(a.x).max(b.x),
            ];
            points.push([a, b]);
        }
        if longitude[1] - longitude[0] >= 180.0 {
            return Ok(());
        }
        let original = points
            .iter()
            .map(|edge| edge.map(|point| source_chart_point(self.frame, point)))
            .collect::<Vec<_>>();
        let mut covered = std::iter::repeat_with(Vec::<exact::GridReturnClip>::new)
            .take(len)
            .collect::<Vec<_>>();
        let (shell_exact, hole_exact) = original.split_at(split);
        let (shell_points, hole_points) = points.split_at(split);
        let (shell_clips, hole_clips) = covered.split_at_mut(split);
        let mut isolated = Vec::new();
        let mut any = false;
        let shell_rows = shell_exact.iter().zip(shell_points).zip(shell_clips);
        for (i, (([p, q], &[a, b]), clips)) in shell_rows.enumerate() {
            let hole_rows = hole_exact.iter().zip(hole_points).zip(&mut *hole_clips);
            for (j, (([r, s], &[c, d]), opposite_clips)) in (split..len).zip(hole_rows) {
                work.charge_into_error(1)?;
                if a.x.max(b.x) < c.x.min(d.x)
                    || c.x.max(d.x) < a.x.min(b.x)
                    || a.y.max(b.y) < c.y.min(d.y)
                    || c.y.max(d.y) < a.y.min(b.y)
                {
                    continue;
                }
                let [mut first_hit, mut second_hit] = [None, None];
                let mut unsupported = false;
                exact::exact_segment_contacts([p, q], [r, s], work, |_, t, u, work| {
                    // A collinear overlap endpoint is an original
                    // vertex on at least one carrier. A transverse
                    // interior crossing has no such authored owner.
                    let point = if t.is_zero() {
                        a
                    } else if t.is_one() {
                        b
                    } else if u.is_zero() {
                        c
                    } else if u.is_one() {
                        d
                    } else {
                        unsupported = true;
                        return Ok(());
                    };
                    work.charge_into_error(1)?;
                    if first_hit.is_none() {
                        first_hit = Some((point, t, u));
                    } else if second_hit.is_none() {
                        second_hit = Some((point, t, u));
                    } else {
                        unsupported = true;
                    }
                    Ok(())
                })?;
                if unsupported {
                    return Ok(());
                }
                let Some((a, t, u)) = first_hit else {
                    continue;
                };
                let Some((b, v, w)) = second_hit else {
                    work.charge_into_error(1)?;
                    isolated.push((i, j, a, t, u));
                    continue;
                };
                work.charge_into_error(2)?;
                clips.push(return_clip(a, t, b, v, work)?);
                opposite_clips.push(return_clip(a, u, b, w, work)?);
                any = true;
            }
        }
        if !any {
            return Ok(());
        }
        for (base, ring) in [(first, shell_exact), (hole.source_edges.start, hole_exact)] {
            let mut later = ring.iter().enumerate();
            while let Some((offset, [p, q])) = later.next() {
                let i = base.wrapping_add(offset);
                for (other, [r, s]) in later.clone() {
                    work.charge_into_error(1)?;
                    let j = base.wrapping_add(other);
                    let mut forbidden = false;
                    exact::exact_segment_contacts([p, q], [r, s], work, |_, t, u, _| {
                        forbidden |= !self.grid_ordered_ring_contact(i, j, &t, &u);
                        Ok(())
                    })?;
                    if forbidden {
                        return Ok(());
                    }
                }
            }
        }
        // Merge exact overlap intervals on their original carrier. A cut
        // inside the matched return never becomes an active vertex.
        for intervals in &mut covered {
            ordering::try_sort_by_with_work(intervals, work, |a, b, work| {
                a.range.start.try_cmp_with_work(&b.range.start, work)
            })?;
            let mut merged = Vec::<exact::GridReturnClip>::new();
            for interval in std::mem::take(intervals) {
                work.charge_into_error(1)?;
                if let Some(previous) = merged.last_mut()
                    && !interval
                        .range
                        .start
                        .try_cmp_with_work(&previous.range.end, work)?
                        .is_gt()
                {
                    if interval
                        .range
                        .end
                        .try_cmp_with_work(&previous.range.end, work)?
                        .is_gt()
                    {
                        previous.range.end = interval.range.end;
                        previous.endpoints[1] = interval.endpoints[1];
                    }
                } else {
                    merged.push(interval);
                }
            }
            *intervals = merged;
        }
        let area = |ring: &[[ExactChartPoint; 2]], work: &mut _| {
            ring.iter().try_fold(ExactRational::zero(), |area, [a, b]| {
                area.try_add_with_work(&chart_grid_cross(a, b, work)?, work)
            })
        };
        let shell_side = area(shell_exact, work)?.sign();
        let hole_side = area(hole_exact, work)?.sign();
        if shell_side == exact::ExactSign::Zero || hole_side == exact::ExactSign::Zero {
            return Ok(());
        }
        let reverse_hole = shell_side == hole_side;
        let reversed = |edge| edge >= split && reverse_hole;
        let mut fragments = ReturnFragments::default();
        let one = ExactRational::one();
        for (i, (removed, &[start_point, end_point])) in covered.iter().zip(&points).enumerate() {
            let mut start = ExactRational::zero();
            let mut point = start_point;
            for (end, next, resume) in removed
                .iter()
                .map(|clip| (&clip.range.start, clip.endpoints[0], Some(clip)))
                .chain(std::iter::once((&one, end_point, None)))
            {
                work.charge_into_error(1)?;
                if start.try_cmp_with_work(end, work)?.is_lt() {
                    let clip =
                        return_clip(point, start, next, end.try_clone_with_work(work)?, work)?;
                    if i >= split {
                        let [p, q] = clip.endpoints.map(|p| source_chart_point(self.frame, p));
                        let midpoint = exact::interpolate_exact_segment_with_work(
                            &p,
                            &q,
                            &ExactRational::from_f64(0.5),
                            work,
                        )?;
                        // Every unshared open hole fragment is strictly inside:
                        // exact contact collection excludes a crossing in it.
                        if !strictly_inside(&midpoint, shell_exact, work)? {
                            return Ok(());
                        }
                    }
                    fragments.push(i, clip);
                }
                let Some(resume) = resume else { break };
                start = resume.range.end.try_clone_with_work(work)?;
                point = resume.endpoints[1];
            }
        }
        // The simple hole lies in the closed shell, so their normalized
        // occupied boundaries cancel on every matched interval. Match the
        // directed remainder by exact authored-site identity, before any
        // snapping. Non-manifold junctions do not certify this projection.
        work.charge_product_into_error(fragments.len(), 5)?;
        let mut ends = Vec::new();
        for (i, (edge, clip)) in fragments.rows().enumerate() {
            let [a, b] = clip.endpoints.map(PointKey::new);
            let (start, end) = if reversed(*edge) { (b, a) } else { (a, b) };
            ends.extend([(start, false, i), (end, true, i)]);
        }
        ordering::try_sort_by_with_work(&mut ends, work, |a, b, _| Ok(a.cmp(b)))?;
        let mut joins = Vec::new();
        for group in ends.chunk_by(|a, b| a.0 == b.0) {
            work.charge_product_into_error(group.len(), 1)?;
            let &[(key, false, outgoing), (_, true, incoming)] = group else {
                return Ok(());
            };
            let [before, after] = fragments.connect(incoming, outgoing);
            if (before < split) != (after < split) {
                joins.push(key);
            }
        }
        #[expect(
            clippy::indexing_slicing,
            reason = "isolated contact ordinals come from the paired coverage rows"
        )]
        let intervals = |edge: usize| covered[edge].as_slice();
        for (i, j, point, t, u) in isolated {
            work.charge_into_error(u64::from(joins.len().checked_ilog2().unwrap_or(0)) + 2)?;
            if joins.binary_search(&PointKey::new(point)).is_err()
                && (!return_covers(intervals(i), &t, work)?
                    || !return_covers(intervals(j), &u, work)?)
            {
                return Ok(());
            }
        }
        // Degree one in each direction and the original contact checks
        // give disjoint simple cycles. The shell-minus-hole winding is 0
        // or the shell sign, so cycles of that sign cannot nest. Require
        // this sign per cycle before treating it as one occupied component.
        let mut cycles = Vec::new();
        for start in 0..fragments.len() {
            work.charge_into_error(1)?;
            if fragments.consumed(start) {
                continue;
            }
            let mut index = start;
            let mut cycle = Vec::new();
            let mut signed_area = ExactRational::zero();
            loop {
                work.charge_into_error(1)?;
                let ((edge, clip), after) = fragments.take(index);
                let [a, b] = clip.endpoints.map(|p| source_chart_point(self.frame, p));
                let flip = reversed(edge);
                let term = if flip {
                    chart_grid_cross(&b, &a, work)?
                } else {
                    chart_grid_cross(&a, &b, work)?
                };
                signed_area = signed_area.try_add_with_work(&term, work)?;
                cycle.push((edge, clip, flip));
                index = after;
                if index == start {
                    break;
                }
            }
            if cycle.len() < 3 || signed_area.sign() != shell_side {
                return Ok(());
            }
            cycles.push(cycle);
        }
        if cycles.is_empty() {
            return Ok(());
        }
        work.charge_product_into_error(self.pieces.len(), 1)?;
        if self
            .pieces
            .iter()
            .enumerate()
            .any(|(index, piece)| piece.source_edge.0 as usize != index || piece.lift != 0)
        {
            return Ok(());
        }
        work.charge_product_into_error(self.edges.len(), 5)?;
        let untouched = |original| exact::GridReturnEdge {
            original,
            donor: SourceEdgeId(0),
            reversed: false,
            clip: None,
        };
        let mut binding = (0..first).map(untouched).collect::<Vec<_>>();
        let mut rings = Vec::new();
        let mut regions = Vec::new();
        for cycle in cycles {
            work.charge_into_error(2)?;
            let start = binding.len();
            for (source, clip, reversed) in cycle {
                work.charge_into_error(1)?;
                binding.push(exact::GridReturnEdge {
                    original: first.wrapping_add(source),
                    donor: SourceEdgeId(0),
                    reversed,
                    clip: (!(clip.range.start.is_zero() && clip.range.end.is_one()))
                        .then_some(clip),
                });
            }
            let i = rings.len();
            let id = u32::try_from(i).map_err(|_| ResourceError::SizeOverflow)?;
            rings.push(exact::ExactSourceRing {
                id: exact::SourceRingId(id),
                polygon: exact::SourcePolygonId(id),
                source_edges: start..binding.len(),
                ..shell.clone()
            });
            // Each cycle needs independent survival and face certification.
            // It is still support of the same original polygon and row.
            regions.push(exact::ExactSourcePolygon {
                row: polygon.row,
                axes: polygon.axes,
                rings: i..rings.len(),
            });
        }
        let end = binding.len();
        let original_edge_count = self.edges.len();
        binding.extend((last..original_edge_count).map(untouched));
        u32::try_from(binding.len()).map_err(|_| ResourceError::SizeOverflow)?;
        let mut donors = ReturnDonors(vec![None; original_edge_count]);
        let mut pieces = Vec::with_capacity(binding.len());
        work.charge_product_into_error(binding.len(), 3)?;
        let mut edges = Vec::with_capacity(binding.len());
        let mut ring_iter = rings.iter().peekable();
        for (active, binding) in binding.iter_mut().enumerate() {
            let old = binding.original;
            work.charge_into_error(1)?;
            let id = SourceEdgeId(active as u32);
            binding.donor = donors.retain_first(old, id);
            let old = SourceEdgeId(old as u32);
            let mut edge = *self.active_edge(old);
            edge.id = id;
            if ring_iter
                .peek()
                .is_some_and(|ring| ring.source_edges.end == active)
            {
                ring_iter.next();
            }
            if let Some(ring) = ring_iter
                .peek()
                .filter(|ring| ring.source_edges.contains(&active))
            {
                edge.kind = exact::SourceEdgeKind::Ring {
                    polygon: ring.polygon,
                    ring: ring.id,
                    hole: false,
                    kind: ring.kind,
                };
            }
            edges.push(edge);
            let [start, end] = binding
                .clip
                .as_ref()
                .map_or_else(|| self.source_edge_points(old), |clip| clip.endpoints)
                .map(|point| source_chart_point(self.frame, point));
            pieces.push(ExactChartPiece {
                id: ChartPieceId(active as u32),
                source_edge: id,
                start,
                end,
                source_range: ExactSourceRange {
                    start: ExactRational::zero(),
                    end: ExactRational::one(),
                },
                lift: 0,
            });
        }
        work.charge_product_into_error(self.lines.len(), 1)?;
        work.charge_product_into_error(self.line_boundaries.len(), 1)?;
        let mut cancelled = Vec::new();
        if axes != crate::geometry::CoordinateAxes::XY {
            let passive_begin = binding
                .len()
                .checked_add(self.source_catalog.points.len())
                .ok_or(ResourceError::SizeOverflow)?;
            for (original, intervals) in (first..last).zip(covered) {
                work.charge_into_error(1)?;
                if intervals.is_empty() {
                    continue;
                }
                let root = if let Some(active) = donors.retained(original) {
                    active
                } else {
                    SourceEdgeId(
                        u32::try_from(
                            passive_begin
                                .checked_add(original)
                                .ok_or(ResourceError::SizeOverflow)?,
                        )
                        .map_err(|_| ResourceError::SizeOverflow)?,
                    )
                };
                cancelled.push(exact::GridReturnFieldEdge { root, intervals });
            }
        }
        // Publish only after all charged work can succeed. Every old edge
        // outside the projected ring pair keeps exactly one slot.
        let shift = |i: usize| {
            if i >= last {
                i.wrapping_sub(last).wrapping_add(end)
            } else {
                i
            }
        };
        for line in &mut self.lines {
            line.source_edges = shift(line.source_edges.start)..shift(line.source_edges.end);
        }
        for boundary in &mut self.line_boundaries {
            boundary.edge = donors
                .retained(boundary.edge.0 as usize)
                .expect("line edge survives ring projection");
        }
        self.edges = edges;
        self.pieces = pieces;
        self.rings = rings;
        self.polygons = regions;
        self.grid_return_projection = Some(exact::GridReturnProjection {
            original_edge_count,
            edges: binding.into_boxed_slice(),
            cancelled: cancelled.into_boxed_slice(),
        });
        Ok(())
    }

    /// Compare cancelled and active clocks for one already established site.
    /// A cancelled interval gains no mark, span, or vote in the drawing.
    pub(super) fn bind_cancelled_return_fields(
        &self,
        cancelled: &[exact::GridReturnFieldEdge],
        site: Point,
        events: &[ChartGridEvent],
        choices: &mut Vec<(PointKey, SourceEdgeId, ExactRational)>,
        work: &mut impl Work,
    ) -> Result<()> {
        let literal = source_chart_point(self.frame, site);
        for edge in cancelled {
            work.charge_into_error(1)?;
            let mut clocks = Vec::new();
            for interval in &edge.intervals {
                work.charge_into_error(1)?;
                let [start, end] = interval
                    .endpoints
                    .map(|p| source_chart_point(self.frame, p));
                for event in events {
                    work.charge_into_error(1)?;
                    if exact::point_on_exact_segment_with_work(&event.original, &start, &end, work)?
                    {
                        let local = exact::parameter_on_exact_segment_with_work(
                            &event.original,
                            &start,
                            &end,
                            work,
                        )?;
                        let clock = interval
                            .range
                            .compose_with_work(&local, &local, work)?
                            .start;
                        clocks.push((&event.original, clock));
                    }
                }
            }
            if clocks.is_empty() {
                continue;
            }
            // Coalesced active and cancelled stations of the same source
            // compete once. An original endpoint still outranks a sample.
            for event in events {
                work.charge_into_error(1)?;
                if let Some((source, clock)) = &event.line {
                    let active = SourceEdgeId(
                        u32::try_from(*source).map_err(|_| ResourceError::SizeOverflow)?,
                    );
                    if self.grid_donor_edge(active) == edge.root {
                        let range = ExactSourceRange {
                            start: clock.try_clone_with_work(work)?,
                            end: clock.try_clone_with_work(work)?,
                        };
                        clocks.push((
                            &event.original,
                            self.original_grid_range(active, &range, work)?.start,
                        ));
                    }
                }
            }
            work.charge_product_into_error(choices.len(), 1)?;
            choices.retain(|&(_, root, _)| root != edge.root);
            let [mut first, mut last] = [false; 2];
            let mut ranked: Option<(GridCrossingKey, ExactRational)> = None;
            for (point, clock) in clocks {
                work.charge_into_error(1)?;
                if clock.is_zero() {
                    first = true;
                } else if clock.is_one() {
                    last = true;
                } else {
                    let key =
                        GridCrossingKey::new([&point.x, &point.y], [&literal.x, &literal.y], work)?;
                    if match &ranked {
                        Some((prior, _)) => key.compare(prior, work)?.is_lt(),
                        None => true,
                    } {
                        ranked = Some((key, clock));
                    }
                }
            }
            let site = PointKey::new(site);
            match [first, last] {
                [false, false] => {
                    let (_, clock) = ranked.expect("certified original return event");
                    choices.push((site, edge.root, clock));
                },
                [first, last] => {
                    if first {
                        choices.push((site, edge.root, ExactRational::zero()));
                    }
                    if last {
                        choices.push((site, edge.root, ExactRational::one()));
                    }
                },
            }
        }
        Ok(())
    }
}
