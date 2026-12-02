//! Qualify and retire Chart rims before choosing a grid route.
//!
//! Original carrier clocks establish the allowable contact and the surviving
//! polygon side. Only admitted whole-rim losses reach the active ID rewrite;
//! the original catalog and its field owners remain unchanged.

use std::ops::Range;

use super::super::{
    ChartPieceId, ExactChartPoint, ExactGeographicChartInventory, ExactRational, ExactSign,
    ExactSourcePolygon, ExactSourceRing, SourceEdgeId, SourceEdgeKind, SourcePolygonId,
    chart_left_surface_side, exact_segment_contacts, interpolate_exact_segment_with_work,
    source_chart_point,
};
use super::{chart_grid_cross, strictly_inside};
use crate::error::Result;
use crate::geographic::GeographicFrame;
use crate::geometry::constructive::{self, PlanarGrid};
use crate::geometry::{Point, same_topological_coordinate};
use crate::work::Work;

/// Original edges of one member, with its active ordinal range held beside them.
struct OriginalRimWord {
    range: Range<usize>,
    endpoints: Vec<[ExactChartPoint; 2]>,
}

impl OriginalRimWord {
    /// Read a nondegenerate member in one narrow principal CRS84 chart bank.
    /// Only the complete word can lend ring views or ordinal-bearing edges.
    fn read(
        source: &ExactGeographicChartInventory,
        range: Range<usize>,
        work: &mut impl Work,
    ) -> Result<Option<Self>> {
        let mut west = f64::INFINITY;
        let mut east = f64::NEG_INFINITY;
        work.charge_product_into_error(range.len(), 1)?;
        let mut endpoints = Vec::with_capacity(range.len());
        for edge in range.clone() {
            work.charge_into_error(1)?;
            let [start, end] = source.source_edge_points(SourceEdgeId(edge as u32));
            if crate::geometry::same_point(start, end) {
                return Ok(None);
            }
            for point in [start, end] {
                if point.x.abs() >= 180.0 || point.y.abs() >= 90.0 {
                    return Ok(None);
                }
                west = west.min(point.x);
                east = east.max(point.x);
            }
            endpoints.push([start, end].map(|point| source_chart_point(source.frame, point)));
        }
        if east - west >= 180.0 {
            return Ok(None);
        }
        Ok(Some(Self { range, endpoints }))
    }

    /// A cloneable cursor over authored edges and their source identities.
    fn edges(&self) -> impl Iterator<Item = (usize, &[ExactChartPoint; 2])> + Clone {
        self.range.clone().zip(&self.endpoints)
    }

    /// One shell or hole of this same member, in admitted traversal order.
    #[expect(
        clippy::indexing_slicing,
        reason = "the member word includes the complete authored edge range of every ring in the polygon"
    )]
    fn ring(&self, ring: &ExactSourceRing) -> &[[ExactChartPoint; 2]] {
        &self.endpoints[ring.source_edges.start.wrapping_sub(self.range.start)
            ..ring.source_edges.end.wrapping_sub(self.range.start)]
    }
}

const fn ring_start(ring: &[[ExactChartPoint; 2]]) -> &ExactChartPoint {
    let [first, _] = ring
        .first()
        .expect("every admitted rim has three or more edges");
    first
}

/// Single source endpoint touch; the borrowed edge retains its interpolation clock.
struct RimTouch<'a> {
    ring: usize,
    edge: usize,
    ends: [&'a ExactChartPoint; 2],
    clock: ExactRational,
}

/// Confined original hole crossing the same shell edge at two distinct clocks.
struct RimBite {
    ring: usize,
    edge: usize,
    clock: ExactRational,
    paired: bool,
}

impl ExactGeographicChartInventory {
    /// Retire confined holes and one-cell directed shells. The
    /// original catalog retains its ancestry, but active IDs exclude its
    /// edges before any marks, endpoint ports or field requests are built.
    pub(in crate::geometry::topology) fn deactivate_forced_grid_rings(
        &mut self,
        size: (f64, f64),
        origin: (f64, f64),
        work: &mut impl Work,
    ) -> Result<()> {
        if self.grid_return_projection.is_some()
            || self.frame != GeographicFrame::crs84()
            || self.edges.len() != self.pieces.len()
        {
            return Ok(());
        }
        let mut collapsed = Vec::new();
        let mut directed_exclusions = false;
        for ring in &self.rings {
            work.charge_into_error(1)?;
            directed_exclusions |= ring.hole && ring.interior.is_some();
            let eligible = ring.hole || ring.interior.is_some();
            if !eligible || ring.source_edges.len() < 3 {
                continue;
            }
            let mut site: Option<Point> = None;
            let mut constant = [true; 2];
            for edge in ring.source_edges.clone() {
                work.charge_into_error(1)?;
                let [point, _] = self.source_edge_points(SourceEdgeId(edge as u32));
                let next = constructive::snap_point_to_grid_with_work(point, size, origin, work)?;
                if next.x.abs() >= 180.0 || next.y.abs() >= 90.0 {
                    constant = [false; 2];
                    break;
                }
                if let Some(prior) = site {
                    let [x, y] = &mut constant;
                    *x &= same_topological_coordinate(prior.x, next.x);
                    *y &= same_topological_coordinate(prior.y, next.y);
                    if !*x && !*y {
                        break;
                    }
                } else {
                    site = Some(next);
                }
            }
            // All affine edges stay in the common cell in the constant
            // ordinate. No sequence of optional visits can enclose area.
            let [x, y] = constant;
            let confined = if ring.hole && ring.interior.is_none() {
                x || y
            } else {
                x && y
            };
            if confined {
                collapsed.push(ring.id.0 as usize);
            }
        }
        if collapsed.is_empty() && !directed_exclusions {
            return Ok(());
        }
        let grid = PlanarGrid::new(size, origin);
        let mut qualified = Vec::new();
        let mut empty_members = Vec::new();
        let mut promoted = Vec::new();
        let mut pending = collapsed.as_slice();
        let mut neutral = Vec::new();
        for (id, polygon) in self.polygons.iter().enumerate() {
            work.charge_into_error(1)?;
            let count = pending
                .iter()
                .take_while(|&&ring| ring < polygon.rings.end)
                .count();
            let (group, rest) = pending.split_at(count);
            pending = rest;
            let Some(shell) = self.polygon_rings(polygon).first() else {
                continue;
            };
            let directed = shell.interior.is_some();
            if group.is_empty() && !(directed && polygon.rings.len() > 1) {
                continue;
            }
            let shell_collapses = group.first() == Some(&polygon.rings.start);
            let mut bounded_shell = false;
            if directed {
                let left = chart_left_surface_side(self.frame);
                let mut bounded_secondary = false;
                let mut invalid = false;
                for (index, ring) in self.polygon_rings(polygon).iter().enumerate() {
                    let mut area = ExactRational::zero();
                    for i in ring.source_edges.clone() {
                        work.charge_into_error(1)?;
                        let [a, b] = self
                            .source_edge_points(SourceEdgeId(i as u32))
                            .map(|p| source_chart_point(self.frame, p));
                        area = area.try_add_with_work(&chart_grid_cross(&a, &b, work)?, work)?;
                    }
                    invalid |= area.is_zero();
                    let bounded =
                        (ring.interior == Some(left)) == (area.sign() == ExactSign::Positive);
                    if index == 0 {
                        bounded_shell = bounded;
                    } else {
                        bounded_secondary |= bounded;
                    }
                }
                // A compact occupied shell can disappear only with the entire member.
                // A surviving shell can independently lose confined exclusions.
                if invalid
                    || bounded_secondary
                    || (bounded_shell && shell_collapses && group.len() != polygon.rings.len())
                {
                    continue;
                }
            }
            neutral.clear();
            if (group.is_empty() && bounded_shell)
                || !self.can_retire_grid_boundaries(
                    polygon,
                    group,
                    bounded_shell,
                    grid,
                    &mut neutral,
                    work,
                )?
            {
                continue;
            }
            if neutral.is_empty() && !shell_collapses {
                work.charge_product_into_error(group.len(), 1)?;
                qualified.extend_from_slice(group);
                continue;
            }
            let mut collapsed = group.iter().copied().peekable();
            let mut inactive = neutral.iter().copied().peekable();
            let mut first_kept = None;
            for ring in polygon.rings.clone() {
                work.charge_into_error(1)?;
                let collapses = collapsed.next_if_eq(&ring).is_some();
                let neutral = inactive.next_if_eq(&ring).is_some();
                if collapses || neutral {
                    qualified.push(ring);
                } else if first_kept.is_none() {
                    first_kept = Some(ring);
                }
            }
            if directed && shell_collapses {
                if bounded_shell {
                    empty_members.push(id);
                } else if let Some(ring) = first_kept {
                    promoted.push(ring);
                }
            }
        }
        if qualified.is_empty() {
            return Ok(());
        }
        work.charge_product_into_error(self.edges.len(), 4)?;
        work.charge_product_into_error(self.rings.len(), 2)?;
        work.charge_product_into_error(self.polygons.len(), 1)?;
        work.charge_product_into_error(self.lines.len(), 1)?;
        work.charge_product_into_error(self.line_boundaries.len(), 1)?;
        // The sentinel follows all elements of each admitted non-ZST table.
        let mut ring_offsets = Vec::with_capacity(self.rings.len().wrapping_add(1));
        let mut edge_offsets = Vec::with_capacity(self.edges.len().wrapping_add(1));
        let mut retained = Vec::with_capacity(self.edges.len());
        let mut dead = vec![false; self.edges.len()];
        let mut removed = qualified.into_iter().peekable();
        work.charge_product_into_error(promoted.len(), 1)?;
        let mut promotions = promoted.into_iter().peekable();
        let mut active = 0_usize;
        for (i, ring) in self.rings.iter().enumerate() {
            ring_offsets.push((active, promotions.next_if_eq(&i).is_some()));
            if removed.next_if_eq(&i).is_some() {
                #[expect(
                    clippy::indexing_slicing,
                    reason = "each original ring owns a contiguous run in this edge retirement census"
                )]
                let retired = &mut dead[ring.source_edges.clone()];
                retired.fill(true);
            } else {
                active = active.wrapping_add(1);
            }
        }
        ring_offsets.push((active, false));
        for (id, &dead) in dead.iter().enumerate() {
            edge_offsets.push(retained.len());
            if !dead {
                retained.push(id);
            }
        }
        edge_offsets.push(retained.len());
        #[expect(
            clippy::indexing_slicing,
            reason = "edge ownership and range endpoints name this census, including its final sentinel"
        )]
        let edge_index = |edge: usize| edge_offsets[edge];
        #[expect(
            clippy::indexing_slicing,
            reason = "ring ownership and range endpoints name this census, including its final sentinel"
        )]
        let ring_entry = |ring: usize| ring_offsets[ring];
        let ring_index = |ring: usize| ring_entry(ring).0;
        #[expect(
            clippy::indexing_slicing,
            reason = "edges and pieces retain original edge IDs until retirement remaps them"
        )]
        let is_live = |edge: SourceEdgeId| !dead[edge.0 as usize];
        let active_edge = |edge: SourceEdgeId| SourceEdgeId(edge_index(edge.0 as usize) as u32);
        let member_offsets = if empty_members.is_empty() {
            None
        } else {
            work.charge_product_into_error(self.polygons.len(), 1)?;
            let mut offsets = Vec::with_capacity(self.polygons.len());
            let mut empty = empty_members.into_iter().peekable();
            let mut member_count = 0_usize;
            for i in 0..self.polygons.len() {
                let keep = empty.next_if_eq(&i).is_none();
                offsets.push(keep.then_some(member_count));
                member_count = member_count.wrapping_add(usize::from(keep));
            }
            Some(offsets)
        };
        let active_polygon = |id: SourcePolygonId| {
            member_offsets.as_ref().map_or(id, |offsets| {
                #[expect(
                    clippy::indexing_slicing,
                    reason = "a surviving ring still names its original polygon before remapping"
                )]
                let member = offsets[id.0 as usize].expect("surviving ring member");
                SourcePolygonId(member as u32)
            })
        };
        self.edges.retain(|edge| is_live(edge.id));
        for edge in &mut self.edges {
            edge.id = active_edge(edge.id);
            if let SourceEdgeKind::Ring {
                ring,
                polygon,
                hole,
                ..
            } = &mut edge.kind
            {
                let (index, promoted) = ring_entry(ring.0 as usize);
                *hole &= !promoted;
                ring.0 = index as u32;
                *polygon = active_polygon(*polygon);
            }
        }
        self.pieces.retain(|piece| is_live(piece.source_edge));
        for (index, piece) in self.pieces.iter_mut().enumerate() {
            piece.id = ChartPieceId(index as u32);
            piece.source_edge = active_edge(piece.source_edge);
        }
        self.rings.retain(|ring| {
            let at = ring.id.0 as usize;
            ring_index(at) != ring_index(at.wrapping_add(1))
        });
        for ring in &mut self.rings {
            let (index, promoted) = ring_entry(ring.id.0 as usize);
            ring.hole &= !promoted;
            ring.polygon = active_polygon(ring.polygon);
            ring.id.0 = index as u32;
            ring.source_edges =
                edge_index(ring.source_edges.start)..edge_index(ring.source_edges.end);
        }
        if let Some(offsets) = member_offsets {
            let mut keep = offsets.into_iter();
            self.polygons
                .retain(|_| keep.next().expect("original member offset").is_some());
        }
        for polygon in &mut self.polygons {
            polygon.rings = ring_index(polygon.rings.start)..ring_index(polygon.rings.end);
        }
        for line in &mut self.lines {
            line.source_edges =
                edge_index(line.source_edges.start)..edge_index(line.source_edges.end);
        }
        for boundary in &mut self.line_boundaries {
            boundary.edge = active_edge(boundary.edge);
        }
        // Original point roots follow the entire original edge catalog.
        self.retained_grid_edges = Some(retained);
        Ok(())
    }

    fn can_retire_grid_boundaries(
        &self,
        polygon: &ExactSourcePolygon,
        confined: &[usize],
        bounded_shell: bool,
        grid: PlanarGrid,
        neutral: &mut Vec<usize>,
        work: &mut impl Work,
    ) -> Result<bool> {
        let rings = self.polygon_rings(polygon);
        let Some((shell, holes)) = rings.split_first() else {
            return Ok(false);
        };
        work.charge_product_into_error(rings.len(), 1)?;
        let directed = shell.interior.is_some();
        if rings.iter().enumerate().any(|(i, ring)| {
            ring.hole != (i != 0)
                || (directed != ring.interior.is_some())
                || ring.source_edges.len() < 3
        }) {
            return Ok(false);
        }
        let range =
            shell.source_edges.start..rings.last().expect("nonempty region").source_edges.end;
        let Some(original) = OriginalRimWord::read(self, range, work)? else {
            return Ok(false);
        };
        // A single confined bite may cross one straight shell edge twice.
        // Keep the two original clocks until both contacts are proved to
        // contract onto an already mandatory shell endpoint.
        let mut bite: Option<RimBite> = None;
        let mut touch: Option<RimTouch<'_>> = None;
        #[expect(
            clippy::indexing_slicing,
            reason = "the original rim word enumerates edges from this inventory's member range"
        )]
        let edge_kind = |edge: usize| self.edges[edge].kind;
        let mut later = original.edges();
        while let Some((left, [a, b])) = later.next() {
            for (right, [c, d]) in later.clone() {
                work.charge_into_error(1)?;
                let mut forbidden = false;
                exact_segment_contacts([a, b], [c, d], work, |_, t, u, work| {
                    if self.grid_ordered_ring_contact(left, right, &t, &u) {
                        return Ok(());
                    }
                    if !directed
                        && shell.source_edges.contains(&left)
                        && !t.is_zero()
                        && !t.is_one()
                        && (u.is_zero() || u.is_one())
                        && let SourceEdgeKind::Ring { ring, .. } = edge_kind(right)
                    {
                        let id = ring.0 as usize;
                        work.charge_into_error(u64::from(confined.len().ilog2()) + 1)?;
                        if confined.binary_search(&id).is_ok() {
                            // Both incident hole edges can report the same touch.
                            if let Some(touch) = &touch {
                                forbidden |= touch.ring != id
                                    || touch.edge != left
                                    || !touch.clock.try_eq_with_work(&t, work)?;
                            } else {
                                touch = Some(RimTouch {
                                    ring: id,
                                    edge: left,
                                    ends: [a, b],
                                    clock: t,
                                });
                            }
                            return Ok(());
                        }
                    }
                    if (!directed || bounded_shell)
                        && shell.source_edges.contains(&left)
                        && !t.is_zero()
                        && !t.is_one()
                        && !u.is_zero()
                        && !u.is_one()
                        && let SourceEdgeKind::Ring { ring, .. } = edge_kind(right)
                    {
                        let id = ring.0 as usize;
                        work.charge_into_error(u64::from(confined.len().ilog2()) + 1)?;
                        if confined.binary_search(&id).is_ok() {
                            let dx = b.x.try_subtract_with_work(&a.x, work)?;
                            let dy = b.y.try_subtract_with_work(&a.y, work)?;
                            let ux = d.x.try_subtract_with_work(&c.x, work)?;
                            let uy = d.y.try_subtract_with_work(&c.y, work)?;
                            if dx
                                .try_product_with_work(&uy, work)?
                                .try_eq_with_work(&dy.try_product_with_work(&ux, work)?, work)?
                            {
                                forbidden = true;
                                return Ok(());
                            }
                            let literal =
                                |p: &ExactChartPoint, work: &mut _| -> Result<(f64, f64)> {
                                    Ok((
                                        grid.axis_literal_with_work(0, &p.x, work)?,
                                        grid.axis_literal_with_work(1, &p.y, work)?,
                                    ))
                                };
                            let contact = interpolate_exact_segment_with_work(a, b, &t, work)?;
                            let site = literal(&contact, work)?;
                            if site == literal(a, work)? || site == literal(b, work)? {
                                let mut one_cell = true;
                                #[expect(
                                    clippy::indexing_slicing,
                                    reason = "the matching edge belongs to a confined original ring in this inventory"
                                )]
                                let ring = &self.rings[id];
                                for [p, q] in original.ring(ring) {
                                    work.charge_into_error(1)?;
                                    one_cell &=
                                        literal(p, work)? == site && literal(q, work)? == site;
                                }
                                if one_cell {
                                    if let Some(bite) = &mut bite {
                                        if bite.ring == id
                                            && bite.edge == left
                                            && !bite.paired
                                            && !bite.clock.try_eq_with_work(&t, work)?
                                        {
                                            bite.paired = true;
                                            return Ok(());
                                        }
                                    } else {
                                        bite = Some(RimBite {
                                            ring: id,
                                            edge: left,
                                            clock: t,
                                            paired: false,
                                        });
                                        return Ok(());
                                    }
                                }
                            }
                        }
                    }
                    forbidden = true;
                    Ok(())
                })?;
                if forbidden {
                    return Ok(false);
                }
            }
        }
        if bite
            .as_ref()
            .is_some_and(|bite| !bite.paired || touch.is_some())
        {
            return Ok(false);
        }
        let touch = touch
            .map(|touch| {
                let [a, b] = touch.ends;
                Ok::<_, crate::error::Error>((
                    touch.ring,
                    interpolate_exact_segment_with_work(a, b, &touch.clock, work)?,
                ))
            })
            .transpose()?;
        let exterior_shell = directed && !bounded_shell;
        // Simple cycles with no crossings, no nested holes, and at
        // most one shell–hole touch leave the occupied interior connected.
        let shell_word = original.ring(shell);
        let shell_first = ring_start(shell_word);
        for (index, inner) in holes.iter().enumerate() {
            let inner_word = original.ring(inner);
            let mut witness = None;
            for [point, _] in inner_word {
                work.charge_into_error(1)?;
                if let Some((id, at)) = &touch
                    && inner.id.0 as usize == *id
                    && point.try_eq_with_work(at, work)?
                {
                    continue;
                }
                if bite
                    .as_ref()
                    .is_none_or(|bite| bite.ring != inner.id.0 as usize)
                    && !exterior_shell
                    && !strictly_inside(point, shell_word, work)?
                {
                    return Ok(false);
                }
                witness = Some(point);
                if touch
                    .as_ref()
                    .is_none_or(|(id, _)| inner.id.0 as usize != *id)
                {
                    break;
                }
            }
            let Some(point) = witness else {
                return Ok(false);
            };
            // Directed secondary rings here select their exterior. With
            // disjoint simple rims, containment in the primary void proves
            // the secondary exclusion is already absent on both sides.
            if exterior_shell && strictly_inside(point, shell_word, work)? {
                neutral.push(inner.id.0 as usize);
                continue;
            }
            if exterior_shell && strictly_inside(shell_first, inner_word, work)? {
                return Ok(false);
            }
            for other in holes.iter().take(index) {
                if neutral
                    .last()
                    .is_some_and(|&last| other.id.0 as usize <= last)
                {
                    work.charge_into_error(u64::from(neutral.len().ilog2()) + 1)?;
                    if neutral.binary_search(&(other.id.0 as usize)).is_ok() {
                        continue;
                    }
                }
                let other_word = original.ring(other);
                if strictly_inside(point, other_word, work)?
                    || strictly_inside(ring_start(other_word), inner_word, work)?
                {
                    return Ok(false);
                }
            }
        }
        Ok(true)
    }
}
