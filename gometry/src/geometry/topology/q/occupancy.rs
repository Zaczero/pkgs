//! Occupied row support derived from a global face traversal.
//!
//! Face membership, residual lower-dimensional support, seam-side receipts and
//! their lookup index are produced and retained together. The quotient graph
//! and its original source records have independent ownership.

use super::{
    BTreeSet, ExactGeographicChartInventory, FaceArc, FaceOccupancyState, FaceWalkStep,
    GeographicFrame, GeometryErrorKind, GlobalFaceId, GlobalFaceTopology, GlobalNodeRowSupport,
    GlobalSpanRowSupport, HeapSize, QSpanOwner, QSpatialIndex, QuotientFaces, ResourceError,
    Result, SeamBoundaryOwner, SeamOwnerSide, SourceEdgeKind, SourceRowId,
    append_explicit_node_point_support, collapsed_point_candidates,
    collect_collapsed_shell_candidates, ring_face_rules, source_ring_domains,
    span_has_collapsed_shell, span_has_ring_transition, trim_collapsed_points_on_face,
    try_sort_by_with_work,
};
use crate::collections::csr::CsrRows;
use crate::geometry::CoordinateAxes;
use crate::geometry::graph::FaceDual;
use crate::work::Work;

#[derive(Debug)]
/// A row occupies half-open intervals in the dual walk's face preorder.
/// Crossing and rollback record only changed rows, so nesting does not copy
/// enclosing memberships into every descendant face.
pub(in crate::geometry::topology) struct GlobalFaceRowOccupancy {
    pub(in crate::geometry::topology::q) face_order: Box<[usize]>,
    pub(in crate::geometry::topology::q) face_counts: Box<[usize]>,
    /// Half-open preorder intervals, grouped by original row, including empty rows.
    intervals: CsrRows<[usize; 2]>,
}

#[derive(Clone, Copy)]
pub(in crate::geometry::topology::q) struct FaceRowIntervalEvent {
    pub(in crate::geometry::topology::q) order: usize,
    pub(in crate::geometry::topology::q) row: usize,
    pub(in crate::geometry::topology::q) starts: bool,
}

/// Occupancy-dependent products of one global face traversal.
///
/// The spatial index includes isolated points after area absorption, so it
/// belongs to this result rather than to the raw quotient incidence graph.
#[derive(Debug)]
pub(in crate::geometry::topology) struct GlobalFaceRowProducts {
    pub(in crate::geometry::topology::q) locations: GlobalFaceRowLocations,
    /// Admitted original-region interpretation, reused after site encoding.
    pub(in crate::geometry::topology::q) ring_rules: Box<[super::RingFaceRule]>,
    pub(in crate::geometry::topology::q) spatial_index: QSpatialIndex,
}

/// Same-sweep row locations; rejected scopes are lent only through a row guard.
#[derive(Debug)]
pub(in crate::geometry::topology) struct GlobalFaceRowLocations {
    pub(in crate::geometry::topology) face_rows: GlobalFaceRowOccupancy,
    /// Original polygon fields of each open face: all rows, then row zero.
    pub(super) face_fields: Box<[[CoordinateAxes; 2]]>,
    pub(in crate::geometry::topology::q) span_collapsed_rows: GlobalSpanRowSupport,
    pub(in crate::geometry::topology::q) node_point_rows: GlobalNodeRowSupport,
}

impl std::ops::Deref for GlobalFaceRowProducts {
    type Target = GlobalFaceRowLocations;

    fn deref(&self) -> &Self::Target {
        &self.locations
    }
}

impl HeapSize for GlobalFaceRowProducts {
    #[expect(
        clippy::arithmetic_side_effects,
        reason = "HeapSize sums the already-owned support buffers as an estimate"
    )]
    fn heap_bytes(&self) -> usize {
        self.locations.heap_bytes()
            + self.ring_rules.len() * std::mem::size_of::<super::RingFaceRule>()
            + self.spatial_index.heap_bytes()
    }
}

impl HeapSize for GlobalFaceRowLocations {
    fn heap_bytes(&self) -> usize {
        self.face_rows
            .heap_bytes()
            .saturating_add(std::mem::size_of_val(&*self.face_fields))
            .saturating_add(self.span_collapsed_rows.heap_bytes())
            .saturating_add(self.node_point_rows.heap_bytes())
    }
}

pub(in crate::geometry::topology::q) fn seam_boundary_owner(
    sources: &ExactGeographicChartInventory,
    frame: GeographicFrame,
    owner: &QSpanOwner,
) -> Result<Option<SeamBoundaryOwner>> {
    if owner.ring_transition.is_none() {
        return Ok(None);
    }
    let edge = sources
        .edges
        .get(owner.source_edge.0 as usize)
        .ok_or_else(|| {
            GeometryErrorKind::Invalid("Q seam span has an unknown source edge".into())
        })?;
    let SourceEdgeKind::Ring {
        polygon,
        ring,
        hole,
        ..
    } = edge.kind
    else {
        return Ok(None);
    };
    let [start, end] = sources.source_edge_points(edge.id);
    if start.x.to_bits() != end.x.to_bits() || start.y.to_bits() == end.y.to_bits() {
        return Ok(None);
    }
    let axis = frame.longitude();
    let start_longitude = axis
        .canonicalize(start.x)
        .map_err(|error| GeometryErrorKind::Invalid(error.to_string().into()))?;
    let end_longitude = axis
        .canonicalize(end.x)
        .map_err(|error| GeometryErrorKind::Invalid(error.to_string().into()))?;
    if start_longitude.identity(axis) != crate::geographic::SeamIdentity::Seam
        || end_longitude.identity(axis) != crate::geographic::SeamIdentity::Seam
    {
        return Ok(None);
    }
    Ok(Some(SeamBoundaryOwner {
        edge: owner.source_edge,
        polygon,
        ring,
        hole,
    }))
}

impl GlobalFaceRowOccupancy {
    /// The faces of an admitted ringless graph have no area occupants.
    /// Keep the tiny candidate set in the native exact-refinement stream.
    pub(in crate::geometry::topology::q) fn ringless_grid_support(
        sources: &ExactGeographicChartInventory,
        topology: &QuotientFaces,
        faces: usize,
        work: &mut impl crate::work::Work,
    ) -> Result<super::AreaState> {
        debug_assert!(sources.rings.is_empty() && sources.polygons.is_empty());
        let row_offsets = sources
            .row_count
            .checked_add(1)
            .ok_or(ResourceError::SizeOverflow)?;
        work.charge_product_into_error(row_offsets, 2)?;
        work.charge_product_into_error(faces, 2)?;
        Self::grid_support(
            sources,
            topology,
            Self {
                face_order: (0..faces).collect(),
                face_counts: vec![0; faces].into_boxed_slice(),
                intervals: CsrRows::empty(sources.row_count),
            },
            Box::new([]),
            work,
        )
    }

    /// The certified disjoint simple cycles of one polygon must give a
    /// dual star: the shell links the occupied face to the exterior, and
    /// each hole links the occupied face to its own bounded empty face.
    /// Contract only spans that do not bound this polygon. Other operands
    /// still partition the actual selected cells.
    fn grid_region_faces(
        sources: &ExactGeographicChartInventory,
        topology: &QuotientFaces,
        global: &GlobalFaceTopology,
        outside: GlobalFaceId,
        polygon: &super::super::exact::ExactSourcePolygon,
        work: &mut impl Work,
    ) -> Result<Option<Vec<usize>>> {
        let rings = polygon.rings.len();
        if polygon.is_full() {
            // Full is source row support on every native face; there is no
            // boundary to route, certify, or use as a field donor.
            work.charge_product_into_error(global.count, 1)?;
            return Ok(Some((0..global.count).collect()));
        }
        let ring_of = |owner: &QSpanOwner| {
            owner
                .ring_transition
                .filter(|transition| polygon.rings.contains(&(transition.ring.0 as usize)))
        };
        let face_roots = if sources.polygons.len() == 1 && sources.lines.is_empty() {
            None
        } else {
            work.charge_product_into_error(global.count, 3)?;
            let mut joined = super::UnionFind::new(global.count);
            for (span, pair) in topology.spans.iter().zip(&global.span_global_faces) {
                work.charge_into_error(1)?;
                if let Some([left, right]) = *pair
                    && left != right
                {
                    work.charge_product_into_error(span.owners.len(), 1)?;
                    if span.owners.iter().all(|owner| ring_of(owner).is_none()) {
                        joined.union_with_work(left.0 as usize, right.0 as usize, work)?;
                    }
                }
            }
            Some(
                (0..global.count)
                    .map(|face| joined.find_with_work(face, work))
                    .collect::<Result<Vec<_>>>()?,
            )
        };
        #[expect(
            clippy::indexing_slicing,
            reason = "the optional contraction retains one root for every admitted global face"
        )]
        let root_ordinal = |face: usize| face_roots.as_ref().map_or(face, |roots| roots[face]);
        let root = |face: GlobalFaceId| root_ordinal(face.0 as usize);
        let outside = root(outside);
        let classes = if let Some(roots) = &face_roots {
            work.charge_product_into_error(roots.len(), 1)?;
            roots
                .iter()
                .enumerate()
                .filter(|(id, root)| *id == **root)
                .count()
        } else {
            global.count
        };
        if rings.checked_add(1) != Some(classes) {
            return Ok(None);
        }
        work.charge_product_into_error(rings, 3)?;
        let mut pairs = vec![None; rings];
        for (span, pair) in topology.spans.iter().zip(&global.span_global_faces) {
            work.charge_into_error(1)?;
            let mut transitions = span.owners.iter().filter_map(ring_of);
            work.charge_product_into_error(span.owners.len(), 1)?;
            let Some(transition) = transitions.next() else {
                continue;
            };
            let Some([left, right]) = *pair else {
                return Ok(None);
            };
            let (left, right) = (root(left), root(right));
            if left == right || transitions.next().is_some() || !matches!(transition.delta, -1 | 1)
            {
                return Ok(None);
            }
            // A forward boundary decreases winding from Chart left
            // to right. Restore the authored [left, right] face order.
            let directed = if transition.delta == -1 {
                [left, right]
            } else {
                [right, left]
            };
            // ring_of admitted this transition into this polygon's range.
            let local = (transition.ring.0 as usize).wrapping_sub(polygon.rings.start);
            #[expect(
                clippy::indexing_slicing,
                reason = "this member's local ring ordinal indexes its paired-face roster"
            )]
            let slot = &mut pairs[local];
            if slot.is_some_and(|old| old != directed) {
                return Ok(None);
            }
            *slot = Some(directed);
        }
        let [Some(shell), ..] = pairs.as_slice() else {
            return Ok(None);
        };
        let shell = *shell;
        let across = |[left, right]: [usize; 2], face| {
            if left == face {
                Some(right)
            } else if right == face {
                Some(left)
            } else {
                None
            }
        };
        // Pair order follows the authored boundary in native chart axes.
        // The declared Surface side is physical and can reverse that basis.
        let chart_left = super::super::exact::chart_left_surface_side(sources.frame);
        let declared_face = |ring: &super::super::exact::ExactSourceRing,
                             [left, right]: [usize; 2]| {
            ring.interior
                .map(|side| if side == chart_left { left } else { right })
        };
        #[expect(
            clippy::indexing_slicing,
            reason = "an admitted nonempty polygon owns this range of original ring records"
        )]
        let records = &sources.rings[polygon.rings.clone()];
        let [shell_record, ..] = records else {
            unreachable!("an admitted member with a shell pair has a shell record");
        };
        let directed = declared_face(shell_record, shell);
        let Some(occupied) = directed.or_else(|| across(shell, outside)) else {
            return Ok(None);
        };
        work.charge_product_into_error(global.count, 3)?;
        let mut seen = vec![false; global.count];
        #[expect(
            clippy::indexing_slicing,
            reason = "the star's centre and across faces are admitted global face roots"
        )]
        let mut already_seen = |face: usize| std::mem::replace(&mut seen[face], true);
        already_seen(occupied);
        for (ring, pair) in records.iter().zip(pairs) {
            work.charge_into_error(1)?;
            let Some(pair) = pair else { return Ok(None) };
            if directed.is_some() && declared_face(ring, pair) != Some(occupied) {
                return Ok(None);
            }
            let Some(unselected) = across(pair, occupied) else {
                return Ok(None);
            };
            if already_seen(unselected) {
                return Ok(None);
            }
        }
        let mut occupied_faces = Vec::new();
        for face in 0..global.count {
            work.charge_into_error(1)?;
            if root_ordinal(face) == occupied {
                work.charge_into_error(1)?;
                occupied_faces.push(face);
            }
        }
        Ok(Some(occupied_faces))
    }

    /// Original north and south exterior winding levels of an admitted ring.
    fn ring_pole_seeds(ring: &super::super::exact::ExactSourceRing) -> [i64; 2] {
        let north = super::global_faces::north_pole_ring_seed(ring);
        // Winding changes by the authored turn. Its i8 displacements sum
        // over a u32 edge census, so either exterior level fits in i64.
        [north, north.wrapping_sub(ring.summary.chart_turn)]
    }

    /// Certify each original polygon or projected occupied component, then
    /// publish on the native cells used by Boolean selection. Storage is linear in the native
    /// dual plus the occupied row intervals, not a face-by-ring matrix.
    pub(super) fn grid_member_area_support(
        sources: &ExactGeographicChartInventory,
        topology: &QuotientFaces,
        global: &GlobalFaceTopology,
        work: &mut impl Work,
    ) -> Result<Option<super::AreaState>> {
        // Nonpolar bounded disks and north caps exclude the southern
        // cut germ; a south cap excludes the northern germ. Explicit
        // Surface sides are selected by the directed member proof.
        let (Some(&south), Some(&north)) = (
            global.cut_interval_faces.first(),
            global.cut_interval_faces.last(),
        ) else {
            return Ok(None);
        };
        work.charge_product_into_error(global.count, 3)?;
        let mut counts = vec![0_usize; global.count];
        let mut last_row = vec![None; global.count];
        let mut intervals = Vec::new();
        // The inventory visits whole rows in order. Certify every member
        // independently; union its support into its original row before
        // selection, rather than counting members as separate operands.
        let separated_components = sources.has_projected_grid_components();
        let mut previous_row = None;
        let mut multiple_members = false;
        for polygon in &sources.polygons {
            work.charge_into_error(1)?;
            multiple_members |= previous_row.replace(polygon.row) == Some(polygon.row);
            let outside = sources
                .rings
                .get(polygon.rings.start)
                .filter(|_| !polygon.is_full())
                .filter(|ring| {
                    ring.summary.bounded_pole() == Some(crate::geographic::ChartPole::South)
                })
                .map_or(south, |_| north);
            let Some(faces) =
                Self::grid_region_faces(sources, topology, global, outside, polygon, work)?
            else {
                return Ok(None);
            };
            for face in faces {
                work.charge_into_error(1)?;
                #[expect(
                    clippy::indexing_slicing,
                    reason = "the member proof returns face ordinals in the supplied quotient"
                )]
                let last = &mut last_row[face];
                if last.replace(polygon.row) == Some(polygon.row) {
                    // A projected occupied cycle must keep distinct area.
                    // Overlap between independent authored members of a row
                    // has normal set-union semantics instead.
                    if separated_components {
                        return Ok(None);
                    }
                    continue;
                }
                work.charge_into_error(3)?;
                #[expect(
                    clippy::indexing_slicing,
                    reason = "member support uses the same face census as row counts"
                )]
                let count = &mut counts[face];
                // Every face contributes at most once per admitted row.
                *count = count.wrapping_add(1);
                intervals.push((polygon.row, [face, face.wrapping_add(1)]));
            }
        }
        if multiple_members {
            try_sort_by_with_work(&mut intervals, work, |a, b, _| Ok(a.cmp(b)))?;
        }
        let rings = sources.rings.len();
        let row_boundaries = sources
            .row_count
            .checked_add(1)
            .ok_or(ResourceError::SizeOverflow)?;
        work.charge_product_into_error(row_boundaries, 4)?;
        work.charge_product_into_error(rings, 1)?;
        let rows = Self::from_intervals(
            (0..global.count).collect(),
            counts,
            sources.row_count,
            intervals,
        );
        let chart_left = super::super::exact::chart_left_surface_side(sources.frame);
        let rules = sources
            .rings
            .iter()
            .map(|ring| {
                if let Some(side) = ring.interior
                    && ring.summary.chart_turn != 0
                {
                    let [north, south] = Self::ring_pole_seeds(ring);
                    super::RingFaceRule::Level {
                        value: north.max(south),
                        invert: ring.hole ^ (side != chart_left),
                    }
                } else {
                    super::RingFaceRule::Planar
                }
            })
            .collect::<Vec<_>>();
        Self::grid_support(sources, topology, rows, rules.into_boxed_slice(), work).map(Some)
    }

    /// Assign original ring winding independently across each certified
    /// periodic boundary; only then combine rings in their original rows.
    pub(super) fn periodic_grid_support(
        sources: &ExactGeographicChartInventory,
        topology: &QuotientFaces,
        faces: &GlobalFaceTopology,
        work: &mut impl Work,
    ) -> Result<Option<super::AreaState>> {
        let chart_left = super::super::exact::chart_left_surface_side(sources.frame);
        let (Some(&north), Some(&south)) = (
            faces.cut_interval_faces.last(),
            faces.cut_interval_faces.first(),
        ) else {
            return Ok(None);
        };
        work.charge_product_into_error(sources.rings.len(), 6)?;
        let mut north_seed = Vec::with_capacity(sources.rings.len());
        let mut south_seed = Vec::with_capacity(sources.rings.len());
        let mut rules = Vec::with_capacity(sources.rings.len());
        for ring in &sources.rings {
            let [north, south] = Self::ring_pole_seeds(ring);
            north_seed.push(north);
            south_seed.push(south);
            rules.push(ring.interior.map_or(super::RingFaceRule::Planar, |side| {
                super::RingFaceRule::Level {
                    value: north.max(south),
                    invert: ring.hole ^ (side != chart_left),
                }
            }));
        }
        for (span, sides) in topology.spans.iter().zip(&faces.span_global_faces) {
            work.charge_into_error(1)?;
            let Some([left, right]) = *sides else {
                return Ok(None);
            };
            work.charge_product_into_error(span.owners.len(), 1)?;
            match &span.owners[..] {
                [first, rest @ ..]
                    if first.ring_transition.is_none()
                        && matches!(
                            sources.active_edge(first.source_edge).kind,
                            SourceEdgeKind::Line { .. }
                        )
                        && rest.iter().all(|owner| {
                            owner.ring_transition.is_none()
                                && sources.active_edge(owner.source_edge).kind
                                    == sources.active_edge(first.source_edge).kind
                        }) => {},
                owners
                    if left != right
                        && !owners.is_empty()
                        && owners.iter().all(|owner| owner.ring_transition.is_some()) => {},
                _ => return Ok(None),
            }
        }
        // Exact occurrence-labelled ring transitions on a closed embedded
        // arrangement are a winding coboundary. Track only changed rings
        // and row intervals under the shared reversible face walk.
        work.charge_product_into_error(topology.spans.len(), 12)?;
        work.charge_product_into_error(faces.count, 8)?;
        work.charge_product_into_error(sources.row_count, 9)?;
        work.charge_product_into_error(sources.polygons.len(), 9)?;
        let arcs = FaceDual::from_span_faces(faces.count, topology.spans.len(), |span| {
            #[expect(
                clippy::indexing_slicing,
                reason = "dual spans share the certified global face-side roster"
            )]
            let sides = faces.span_global_faces[span];
            sides.expect("certified span faces").map(|face| face.0)
        });
        #[expect(
            clippy::indexing_slicing,
            reason = "transition ring IDs index both original winding seed columns"
        )]
        let seed_level =
            |ring: usize, value| value == north_seed[ring] || value == south_seed[ring];
        let mut state =
            FaceOccupancyState::new(sources, &north_seed, super::RegionRules::admitted(rules))?;
        let mut order = vec![0; faces.count];
        let mut counts = vec![0; faces.count];
        state.append_face(north, sources, &mut order, &mut counts);
        let log_rows = u64::from(sources.polygons.len().max(1).ilog2()) + 1;
        let mut walk = arcs.walk(north.0);
        for step in &mut walk {
            work.charge_into_error(1)?;
            let (span, multiplier, destination, restore) = match step {
                FaceWalkStep::Cross { arc, enters_face } => (
                    arc.span,
                    if arc.forward { 1 } else { -1 },
                    enters_face.then_some(GlobalFaceId(arc.to)),
                    !enters_face,
                ),
                FaceWalkStep::Return { span, multiplier } => (span, multiplier, None, false),
            };
            let owners = &topology.span_at(span).owners;
            work.charge_product_into_error(owners.len(), 1)?;
            let mut valid = true;
            super::for_each_span_ring_transition(owners, &mut |transition| {
                work.charge_into_error(log_rows)?;
                state.apply_transition(transition, multiplier, sources)?;
                let ring = transition.ring.0 as usize;
                let value = state.ring_winding(ring);
                valid &= seed_level(ring, value);
                if restore {
                    work.charge_into_error(log_rows)?;
                    // Only the cross arm restores immediately; its multiplier is ±1.
                    state.apply_transition(transition, multiplier.wrapping_neg(), sources)?;
                }
                Ok(())
            })?;
            if !valid {
                return Ok(None);
            }
            if let Some(face) = destination {
                if face == south {
                    work.charge_product_into_error(south_seed.len(), 1)?;
                    if state.windings() != south_seed.as_slice() {
                        return Ok(None);
                    }
                }
                state.append_face(face, sources, &mut order, &mut counts);
            }
        }
        if !walk.is_complete() || north == south {
            return Ok(None);
        }
        let (rules, intervals) = state.finish();
        work.charge_product_into_error(intervals.len(), 6)?;
        let rows = Self::from_intervals(order, counts, sources.row_count, intervals);
        // The strict-order fast path still owns the two-boundary belt
        // and its original same-row exterior-tail restriction.
        for polygon in &sources.polygons {
            work.charge_into_error(1)?;
            if polygon.rings.len() == 2 {
                let [south, middle, north] = faces.cut_interval_faces.as_slice() else {
                    return Ok(None);
                };
                if rows.contains(*south, polygon.row)
                    || !rows.contains(*middle, polygon.row)
                    || rows.contains(*north, polygon.row)
                {
                    return Ok(None);
                }
            }
        }
        for (span, sides) in topology.spans.iter().zip(&faces.span_global_faces) {
            work.charge_into_error(1)?;
            let [owner, ..] = span.owners.as_ref() else {
                unreachable!("periodic admission requires at least one span owner");
            };
            if owner.ring_transition.is_none() {
                let row = sources.active_edge(owner.source_edge).row;
                let [left, right] = sides.expect("certified span faces");
                if rows.contains(left, row) || rows.contains(right, row) {
                    return Ok(None);
                }
            }
        }
        Self::grid_support(
            sources,
            topology,
            rows,
            rules
                .into_admitted()
                .expect("periodic rules were admitted")
                .into_boxed_slice(),
            work,
        )
        .map(Some)
    }

    fn grid_support(
        sources: &ExactGeographicChartInventory,
        topology: &QuotientFaces,
        face_rows: Self,
        rules: Box<[super::RingFaceRule]>,
        work: &mut impl Work,
    ) -> Result<super::AreaState> {
        let mut memberships = Vec::new();
        let mut candidates = Vec::new();
        for span in 0..topology.spans.len() {
            work.charge_into_error(1)?;
            candidates.push(super::QSpatialItem::Span(span));
        }
        for (root, &port) in sources
            .source_catalog
            .points
            .iter()
            .zip(&topology.source_point_ports)
        {
            work.charge_into_error(2)?;
            let node = topology.port(port).node;
            memberships.push((
                node.0 as usize,
                super::SourceRowId(
                    u32::try_from(root.row).map_err(|_| ResourceError::SizeOverflow)?,
                ),
            ));
            candidates.push(super::QSpatialItem::Point(port));
        }
        let node_point_rows =
            GlobalNodeRowSupport::build_with_work(topology.nodes.len(), &mut memberships, work)?;
        let span_collapsed_rows =
            GlobalSpanRowSupport::build_with_work(topology.spans.len(), &mut Vec::new(), work)?;
        work.charge_product_into_error(sources.row_count, 1)?;
        work.charge_product_into_error(sources.polygons.len(), 3)?;
        Ok(super::AreaState::Admitted {
            support: GlobalFaceRowProducts {
                locations: GlobalFaceRowLocations {
                    face_rows,
                    // Private grid selection is lenient. Boundary emission resolves
                    // original donor fields without strict face-axis requirements.
                    face_fields: Box::new([]),
                    span_collapsed_rows,
                    node_point_rows,
                },
                ring_rules: rules,
                spatial_index: QSpatialIndex {
                    index: super::SegmentIndex::build_from_iter(
                        std::iter::empty::<super::Segment>(),
                    ),
                    indexed_items: Box::new([]),
                    unindexed_items: candidates.into_boxed_slice(),
                    #[cfg(test)]
                    candidate_visits: std::sync::atomic::AtomicUsize::new(0),
                },
            },
            validity: super::AreaValidity::new(sources, &[]),
        })
    }

    /// Freeze ordered sweep intervals into one compact per-row lookup.
    pub(in crate::geometry::topology::q) fn from_intervals(
        face_order: Vec<usize>,
        face_counts: Vec<usize>,
        row_count: usize,
        source_intervals: Vec<(SourceRowId, [usize; 2])>,
    ) -> Self {
        let mut intervals = CsrRows::group_admitted(
            row_count,
            source_intervals
                .iter()
                .map(|&(row, interval)| (row.0 as usize, interval)),
            [0; 2],
        );
        drop(source_intervals);
        // Several source changes at one Euler position can close and reopen a row.
        intervals.coalesce_adjacent(|[start, stop], [next_start, next_stop]| {
            (stop == next_start).then_some([start, next_stop])
        });
        Self {
            face_order: face_order.into_boxed_slice(),
            face_counts: face_counts.into_boxed_slice(),
            intervals,
        }
    }

    #[expect(
        clippy::indexing_slicing,
        clippy::arithmetic_side_effects,
        reason = "GlobalFaceId arcs and CSR offsets are built from the checked global face count"
    )]
    pub(in crate::geometry::topology::q) fn build(
        face_count: usize,
        sources: &ExactGeographicChartInventory,
        topology: &QuotientFaces,
        global: &GlobalFaceTopology,
    ) -> Result<super::AreaState> {
        let domains =
            source_ring_domains(sources, &topology.ports, &topology.nodes, &topology.spans)?;
        // End winding, dual-walk and contact scratch before the lookup index
        // acquires its storage.
        let (face_rows, face_fields, span_collapsed_rows, node_point_rows, ring_rules, validity) = 'rows: {
            let Some(seed_face) = global.seed_face else {
                if global.seed_winding.iter().any(|&winding| winding != 0) {
                    return Err(GeometryErrorKind::Invalid(
                        "Q has seed winding without a global seed face".into(),
                    )
                    .into());
                }
                let rules = super::RegionRules::new(
                    sources,
                    ring_face_rules(
                        sources,
                        &domains,
                        &vec![0; sources.rings.len()],
                        &topology.spans,
                        None,
                    )?,
                );
                let rules = rules.into_admitted();
                let (collapsed_points, _) =
                    collapsed_point_candidates(sources, &domains, topology, global, face_count)?;
                let mut node_point_memberships =
                    Vec::with_capacity(sources.source_catalog.points.len());
                append_explicit_node_point_support(sources, topology, &mut node_point_memberships)?;
                let mut shell_candidates = Vec::new();
                let mut hole_candidates = Vec::new();
                let mut collapsed_shells = Vec::new();
                let mut span_collapsed_memberships = Vec::new();
                for (span_index, span) in topology.spans.iter().enumerate() {
                    collect_collapsed_shell_candidates(
                        span,
                        sources,
                        &domains,
                        None,
                        &mut shell_candidates,
                        &mut hole_candidates,
                        &mut collapsed_shells,
                    )?;
                    span_collapsed_memberships.extend(
                        collapsed_shells
                            .iter()
                            .map(|candidate| (span_index, candidate.row)),
                    );
                }
                node_point_memberships.extend(
                    collapsed_points
                        .iter()
                        .filter(|candidate| !candidate.trimmed)
                        .map(|candidate| (candidate.node.0 as usize, candidate.row)),
                );
                let node_point_rows =
                    GlobalNodeRowSupport::build(topology.nodes.len(), &mut node_point_memberships)?;
                break 'rows (
                    Self {
                        face_order: vec![0; face_count].into_boxed_slice(),
                        face_counts: vec![0; face_count].into_boxed_slice(),
                        intervals: CsrRows::empty(sources.row_count),
                    },
                    Box::new([]) as Box<[[CoordinateAxes; 2]]>,
                    GlobalSpanRowSupport::build(
                        topology.spans.len(),
                        &mut span_collapsed_memberships,
                    )?,
                    node_point_rows,
                    rules,
                    super::AreaValidity::new(sources, &domains),
                );
            };
            if global.seed_winding.len() != sources.rings.len() {
                return Err(GeometryErrorKind::Invalid(
                    "Q seed winding does not cover every source ring".into(),
                )
                .into());
            }
            let seed_index = seed_face.0 as usize;
            if seed_index >= face_count {
                return Err(
                    GeometryErrorKind::Invalid("Q seed has an unknown global face".into()).into(),
                );
            }

            let mut arc_count = 0_usize;
            for (span_index, faces) in global.span_global_faces.iter().enumerate() {
                let Some([left, right]) = faces else {
                    continue;
                };
                let additional = if left == right {
                    let span = topology.spans.get(span_index).ok_or_else(|| {
                        GeometryErrorKind::Invalid("Q face table has an unknown span".into())
                    })?;
                    usize::from(span_has_collapsed_shell(span, sources, &domains)?)
                } else {
                    2
                };
                arc_count = arc_count
                    .checked_add(additional)
                    .ok_or(ResourceError::SizeOverflow)?;
            }
            let mut arcs = Vec::with_capacity(arc_count);
            for (span_index, faces) in global.span_global_faces.iter().enumerate() {
                let Some([left, right]) = faces else {
                    continue;
                };
                let span = topology.spans.get(span_index).ok_or_else(|| {
                    GeometryErrorKind::Invalid("Q face table has an unknown span".into())
                })?;
                if left == right {
                    if span_has_ring_transition(span)? {
                        return Err(GeometryErrorKind::Invalid(
                        format!(
                            "Q span {:?} nodes {:?}, ports {:?}, local faces {:?}, owners {:?}, has ring transitions {:?} on the same global face {left:?}",
                            span.id,
                            span.nodes,
                            span.ports,
                            topology.span_local_faces.get(span_index),
                            span.owners
                                .iter()
                                .filter_map(|owner| sources
                                    .edges
                                    .get(owner.source_edge.0 as usize)
                                    .map(|edge| (
                                        owner.source_edge,
                                        sources.source_edge_points(edge.id),
                                        owner.reversed,
                                        &owner.source_range,
                                    )))
                                .collect::<Vec<_>>(),
                            span.owners
                                .iter()
                                .filter_map(|owner| owner.ring_transition)
                                .collect::<Vec<_>>()
                        )
                        .into(),
                    )
                    .into());
                    }
                    if span_has_collapsed_shell(span, sources, &domains)? {
                        arcs.push(FaceArc {
                            from: *left,
                            to: *right,
                            span: span_index,
                            forward: true,
                        });
                    }
                    continue;
                }
                arcs.push(FaceArc {
                    from: *left,
                    to: *right,
                    span: span_index,
                    forward: true,
                });
                arcs.push(FaceArc {
                    from: *right,
                    to: *left,
                    span: span_index,
                    forward: false,
                });
            }
            if arcs.len() != arc_count {
                return Err(GeometryErrorKind::Invalid(
                    "global face dual arc count changed during construction".into(),
                )
                .into());
            }
            let dual = FaceDual::try_from_directed(face_count, topology.spans.len(), &arcs)?;
            drop(arcs);

            let rules = super::RegionRules::new(
                sources,
                ring_face_rules(
                    sources,
                    &domains,
                    &global.seed_winding,
                    &topology.spans,
                    Some(dual.walk(seed_face)),
                )?,
            );
            let (mut collapsed_points, collapsed_point_faces) =
                collapsed_point_candidates(sources, &domains, topology, global, face_count)?;
            let mut node_point_memberships =
                Vec::with_capacity(sources.source_catalog.points.len());
            append_explicit_node_point_support(sources, topology, &mut node_point_memberships)?;
            let mut state = FaceOccupancyState::new(sources, &global.seed_winding, rules)?;
            state.validity = Some(super::ValiditySweep::new(
                sources,
                &domains,
                &state.active_polygons,
            ));
            trim_collapsed_points_on_face(
                seed_face,
                &collapsed_point_faces,
                &mut collapsed_points,
                &state,
            )?;
            let mut face_order = vec![0; face_count];
            let mut face_counts = vec![0; face_count];
            let mut face_fields = if sources
                .polygons
                .iter()
                .any(|p| p.axes != CoordinateAxes::XY)
            {
                vec![[CoordinateAxes::XY; 2]; face_count]
            } else {
                Vec::new()
            };
            let mut span_collapsed_memberships = Vec::<(usize, SourceRowId)>::new();
            let mut seam_owner_sides = Vec::new();
            let mut shell_candidates = Vec::new();
            let mut hole_candidates = Vec::new();
            let mut collapsed_shells = Vec::new();
            state.append_face(seed_face, sources, &mut face_order, &mut face_counts);
            if let Some(fields) = face_fields.get_mut(seed_face.0 as usize) {
                *fields = state.field_axes();
            }
            let mut walk = dual.walk(seed_face);
            for step in walk.by_ref() {
                match step {
                    FaceWalkStep::Cross { arc, enters_face } => {
                        // A non-tree crossing probes the opposite side and
                        // restores it without advancing the actual face walk.
                        let suspended_validity = if enters_face {
                            None
                        } else {
                            state.validity.take()
                        };
                        let span = topology.spans.get(arc.span).ok_or_else(|| {
                            GeometryErrorKind::Invalid("Q dual arc has an unknown span".into())
                        })?;
                        let multiplier = if arc.forward { 1 } else { -1 };
                        {
                            let mut seam_owners = Vec::new();
                            for owner in &span.owners {
                                if let Some(owner) =
                                    seam_boundary_owner(sources, sources.frame, owner)?
                                    && state.rules.row_is_admitted(
                                        sources.polygons[owner.polygon.0 as usize].row,
                                    )
                                {
                                    seam_owners.push(owner);
                                }
                            }
                            let seam_before = seam_owners
                                .iter()
                                .map(|&owner| state.seam_owner_interior(owner))
                                .collect::<Result<Vec<_>>>()?;
                            collect_collapsed_shell_candidates(
                                span,
                                sources,
                                &domains,
                                Some(&state),
                                &mut shell_candidates,
                                &mut hole_candidates,
                                &mut collapsed_shells,
                            )?;
                            state.apply(&span.owners, multiplier, sources)?;
                            for (&owner, &before) in seam_owners.iter().zip(&seam_before) {
                                let after = state.seam_owner_interior(owner)?;
                                let (left_interior, right_interior) = if arc.forward {
                                    (before, after)
                                } else {
                                    (after, before)
                                };
                                let [first, second] = span.nodes;
                                seam_owner_sides.push(SeamOwnerSide {
                                    nodes: if first <= second {
                                        [first, second]
                                    } else {
                                        [second, first]
                                    },
                                    edge: owner.edge,
                                    polygon: owner.polygon,
                                    left_interior,
                                    right_interior,
                                });
                            }
                            for candidate in &collapsed_shells {
                                let holes_after = state
                                    .checked_polygon_holes(candidate.polygon)
                                    .ok_or_else(|| {
                                        GeometryErrorKind::Invalid(
                                            "collapsed shell has an unknown polygon occupancy"
                                                .into(),
                                        )
                                    })?;
                                if candidate.holes_before == 0 && holes_after == 0 {
                                    span_collapsed_memberships.push((arc.span, candidate.row));
                                }
                            }
                            if !enters_face {
                                state.apply(&span.owners, -multiplier, sources)?;
                                state.validity = suspended_validity;
                                continue;
                            }
                        }
                        state.append_face(arc.to, sources, &mut face_order, &mut face_counts);
                        if let Some(fields) = face_fields.get_mut(arc.to.0 as usize) {
                            *fields = state.field_axes();
                        }
                        trim_collapsed_points_on_face(
                            arc.to,
                            &collapsed_point_faces,
                            &mut collapsed_points,
                            &state,
                        )?;
                    },
                    FaceWalkStep::Return { span, multiplier } => {
                        let span = topology.spans.get(span).ok_or_else(|| {
                            GeometryErrorKind::Invalid("Q face rollback has an unknown span".into())
                        })?;
                        state.apply(&span.owners, multiplier, sources)?;
                    },
                }
            }
            if !walk.is_complete() {
                return Err(GeometryErrorKind::Invalid(
                    "the global Q face dual is disconnected".into(),
                )
                .into());
            }
            node_point_memberships.extend(
                collapsed_points
                    .iter()
                    .filter(|candidate| !candidate.trimmed)
                    .map(|candidate| (candidate.node.0 as usize, candidate.row)),
            );

            let mut validity = state.finish_validity(&face_order, sources, topology, global);
            validity.seam_owner_sides = seam_owner_sides.into_boxed_slice();
            let (ring_rules, intervals) = state.finish();
            let span_collapsed_rows =
                GlobalSpanRowSupport::build(topology.spans.len(), &mut span_collapsed_memberships)?;
            let node_point_rows =
                GlobalNodeRowSupport::build(topology.nodes.len(), &mut node_point_memberships)?;
            (
                Self::from_intervals(face_order, face_counts, sources.row_count, intervals),
                face_fields.into_boxed_slice(),
                span_collapsed_rows,
                node_point_rows,
                ring_rules.into_admitted(),
                validity,
            )
        };
        let locations = GlobalFaceRowLocations {
            face_rows,
            face_fields,
            span_collapsed_rows,
            node_point_rows,
        };
        let ring_rules = match ring_rules {
            Ok(rules) => rules.into_boxed_slice(),
            Err(rejected) => {
                return Ok(super::AreaState::Rejected {
                    rejected,
                    known: locations,
                    validity,
                });
            },
        };
        let spatial_index = QSpatialIndex::build(topology, &locations.node_point_rows)?;
        Ok(super::AreaState::Admitted {
            support: GlobalFaceRowProducts {
                locations,
                ring_rules,
                spatial_index,
            },
            validity,
        })
    }

    /// Size of the retained original-row directory, including empty rows.
    pub(in crate::geometry::topology::q) const fn row_count(&self) -> usize {
        self.intervals.row_count()
    }

    /// Half-open preorder intervals per original row, in native source order.
    pub(in crate::geometry::topology::q) fn row_intervals(
        &self,
    ) -> impl ExactSizeIterator<Item = &[[usize; 2]]> + '_ {
        self.intervals.rows()
    }

    /// Number of exact intervals searched by a row-membership lookup.
    pub(in crate::geometry::topology::q) fn row_interval_counts(
        &self,
    ) -> impl ExactSizeIterator<Item = usize> + '_ {
        self.intervals.row_lengths()
    }

    #[cfg(test)]
    pub(in crate::geometry::topology::q) const fn interval_count(&self) -> usize {
        self.intervals.values().len()
    }

    #[expect(
        clippy::indexing_slicing,
        reason = "the queried face belongs to the admitted topology"
    )]
    pub(in crate::geometry::topology) fn contains(
        &self,
        face: GlobalFaceId,
        row: SourceRowId,
    ) -> bool {
        let face = face.0 as usize;
        let row = row.0 as usize;
        if row >= self.row_count() {
            return false;
        }
        let count = self.face_counts[face];
        if count == 0 {
            return false;
        }
        if count == self.row_count() {
            return true;
        }
        let order = self.face_order[face];
        let intervals = self.intervals.row(row);
        let end = intervals.partition_point(|&[start, _]| start <= order);
        intervals
            .split_at(end)
            .0
            .last()
            .is_some_and(|&[_, stop]| order < stop)
    }

    /// Number of original rows occupying an admitted global face.
    #[expect(
        clippy::indexing_slicing,
        reason = "global face IDs belong to the admitted topology"
    )]
    pub(in crate::geometry::topology) fn count(&self, face: GlobalFaceId) -> usize {
        self.face_counts[face.0 as usize]
    }

    /// Visit each global face once with its sparse active source-row set.
    ///
    /// Row occupancy is stored as preorder intervals by row. This sweep
    /// inverts those intervals without constructing a face-by-row bitmap.
    pub(in crate::geometry::topology) fn for_each_face_occupants<W: Work>(
        &self,
        work: &mut W,
        mut visit: impl FnMut(GlobalFaceId, &[SourceRowId], &mut W) -> Result<()>,
    ) -> Result<()> {
        let face_count = self.face_order.len();
        let row_count = self.row_count();
        let event_count = self
            .intervals
            .values()
            .len()
            .checked_mul(2)
            .ok_or(ResourceError::SizeOverflow)?;
        work.charge_into_error(
            u64::try_from(
                face_count
                    .checked_add(event_count)
                    .and_then(|count| count.checked_add(row_count))
                    .ok_or(ResourceError::SizeOverflow)?,
            )
            .map_err(|_| ResourceError::SizeOverflow)?,
        )?;

        let mut face_at_order = vec![None; face_count];
        for (face_index, &order) in self.face_order.iter().enumerate() {
            let face =
                GlobalFaceId(u32::try_from(face_index).map_err(|_| ResourceError::SizeOverflow)?);
            let slot = face_at_order.get_mut(order).ok_or_else(|| {
                GeometryErrorKind::Invalid("Q face preorder is out of range".into())
            })?;
            if slot.replace(face).is_some() {
                return Err(GeometryErrorKind::Invalid(
                    "Q face preorder contains a duplicate order".into(),
                )
                .into());
            }
        }

        let mut events = Vec::with_capacity(event_count);
        for (row, intervals) in self.row_intervals().enumerate() {
            for &[low, high] in intervals {
                work.charge_into_error(1)?;
                if low > high || high > face_count {
                    return Err(GeometryErrorKind::Invalid(
                        "Q face row interval is outside the preorder".into(),
                    )
                    .into());
                }
                events.push(FaceRowIntervalEvent {
                    order: low,
                    row,
                    starts: true,
                });
                events.push(FaceRowIntervalEvent {
                    order: high,
                    row,
                    starts: false,
                });
            }
        }
        try_sort_by_with_work(&mut events, work, |left, right, work| {
            work.charge_into_error(1)?;
            Ok(left
                .order
                .cmp(&right.order)
                .then(left.starts.cmp(&right.starts))
                .then(left.row.cmp(&right.row)))
        })?;

        let mut active_counts = vec![0_usize; row_count];
        let mut active_set = BTreeSet::new();
        let mut active_rows = Vec::new();
        let mut event_cursor = 0_usize;
        for order in 0..face_count {
            while events
                .get(event_cursor)
                .is_some_and(|event| event.order <= order)
            {
                apply_face_row_interval_event(
                    *events
                        .get(event_cursor)
                        .expect("event cursor was checked against the event slice"),
                    &mut active_counts,
                    &mut active_set,
                    work,
                )?;
                event_cursor = event_cursor
                    .checked_add(1)
                    .ok_or(ResourceError::SizeOverflow)?;
            }
            let face = face_at_order.get(order).copied().flatten().ok_or_else(|| {
                GeometryErrorKind::Invalid("Q face preorder has a missing face".into())
            })?;
            work.charge_into_error(
                u64::try_from(
                    active_set
                        .len()
                        .checked_add(1)
                        .ok_or(ResourceError::SizeOverflow)?,
                )
                .map_err(|_| ResourceError::SizeOverflow)?,
            )?;
            active_rows.clear();
            active_rows.extend(active_set.iter().copied());
            visit(face, &active_rows, work)?;
        }
        while let Some(&event) = events.get(event_cursor) {
            apply_face_row_interval_event(event, &mut active_counts, &mut active_set, work)?;
            event_cursor = event_cursor
                .checked_add(1)
                .ok_or(ResourceError::SizeOverflow)?;
        }
        if !active_set.is_empty() || active_counts.iter().any(|&count| count != 0) {
            return Err(GeometryErrorKind::Invalid(
                "Q face row interval sweep ended with active owners".into(),
            )
            .into());
        }
        Ok(())
    }

    #[cfg(test)]
    pub(in crate::geometry::topology::q) fn rows_for(
        &self,
        face: GlobalFaceId,
    ) -> Vec<SourceRowId> {
        (0..self.row_count())
            .map(|row| SourceRowId(u32::try_from(row).unwrap()))
            .filter(|&row| self.contains(face, row))
            .collect()
    }
}

pub(in crate::geometry::topology::q) fn apply_face_row_interval_event(
    event: FaceRowIntervalEvent,
    active_counts: &mut [usize],
    active_rows: &mut BTreeSet<SourceRowId>,
    work: &mut impl Work,
) -> Result<()> {
    let tree_steps = active_rows
        .len()
        .max(1)
        .ilog2()
        .checked_mul(2)
        .and_then(|steps| steps.checked_add(1))
        .ok_or(ResourceError::SizeOverflow)?;
    work.charge_into_error(u64::from(tree_steps) + 1)?;
    let count = active_counts.get_mut(event.row).ok_or_else(|| {
        GeometryErrorKind::Invalid("Q face interval references an unknown row".into())
    })?;
    let row = SourceRowId(u32::try_from(event.row).map_err(|_| ResourceError::SizeOverflow)?);
    if event.starts {
        let was_inactive = *count == 0;
        *count = (*count).checked_add(1).ok_or(ResourceError::SizeOverflow)?;
        if was_inactive && !active_rows.insert(row) {
            return Err(GeometryErrorKind::Invalid(
                "Q active face row was inserted more than once".into(),
            )
            .into());
        }
    } else {
        if *count == 0 {
            return Err(GeometryErrorKind::Invalid(
                "Q face interval ended before it started".into(),
            )
            .into());
        }
        *count = (*count).checked_sub(1).ok_or(ResourceError::SizeOverflow)?;
        if *count == 0 && !active_rows.remove(&row) {
            return Err(GeometryErrorKind::Invalid(
                "Q active face row is missing from its set".into(),
            )
            .into());
        }
    }
    Ok(())
}

impl HeapSize for GlobalFaceRowOccupancy {
    #[expect(
        clippy::arithmetic_side_effects,
        reason = "HeapSize sums the already-published face order and row interval buffers as an estimate"
    )]
    fn heap_bytes(&self) -> usize {
        (self.face_order.len() + self.face_counts.len()) * std::mem::size_of::<usize>()
            + self.intervals.buffer_bytes()
    }
}
