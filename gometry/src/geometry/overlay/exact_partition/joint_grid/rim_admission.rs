//! Admit original Cartesian grid rim roles before trial route search.
//!
//! Quantized source traces nominate candidates for withdrawal. Only evidence
//! against the original occupied pieces can retire a rim or keep it as an
//! unpublished separator; later route trials cannot reclassify these roles.

use std::collections::{BTreeMap, BTreeSet};

use super::super::RingKind;
use super::current::RimCurrents;
use super::{
    ExactPartition, ExactRational, ExactSourceInventory, PlanarGrid, SourcePiece, fixed_link,
    grid_collinear,
};
use crate::error::Result;
use crate::geometry::sources::SourcePathKind;
use crate::geometry::{PointKey, Segment, XY};

/// Evidence that a whole hole's quantized directed boundary is fixed and zero.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum FixedRim {
    Chord([PointKey; 2]),
    Retrace,
}

/// Proof role of a fixed nonaxial hole after inspecting original pieces.
#[derive(Clone, Copy, Eq, PartialEq)]
pub(super) enum FixedHole {
    /// Still participates in ordinary source admission.
    Retained,
    /// No selected piece needs the vanished rim.
    Cancelled,
    /// Separates original pieces only; does not publish native geometry.
    Separator,
}

/// Source-ordered rim evidence before it is checked against occupied pieces.
pub(super) struct InitialRings {
    pub(super) active: Vec<bool>,
    axes: Vec<[bool; 2]>,
    pub(super) fixed_holes: Vec<Option<FixedRim>>,
    /// Rims needing exact raw and per-piece current checks.
    pub(super) fixed_currents: Vec<(usize, Vec<Segment>)>,
}

/// Frozen ring roles for normal source admission, in original ring order.
pub(super) struct ResolvedRings {
    /// Rings that still contribute ordinary native support.
    pub(super) active_rings: Vec<bool>,
    /// Exact initial evidence; candidate readmission does not revise it.
    pub(super) evidence: RimEvidence,
    /// A live shell still needs its original carrier roster to prove closure.
    pub(super) keep_shell_roster: bool,
}

/// Immutable evidence admitted before trial routing, in original ring order.
/// A later withdrawal can change active rings, but cannot establish a rim's
/// coordinate confinement or grant its removed boundary a proof-only role.
pub(super) struct RimEvidence {
    axes: Vec<[bool; 2]>,
    holes: Vec<FixedHole>,
}

impl RimEvidence {
    /// Coordinate axes constant throughout this original ring's grid image.
    #[expect(
        clippy::indexing_slicing,
        reason = "original ring IDs index the issuing inventory's admission evidence"
    )]
    pub(super) fn axes(&self, ring: usize) -> [bool; 2] {
        self.axes[ring]
    }

    /// Whether this rim was proved confined to one literal in both axes.
    pub(super) fn confined(&self, ring: usize) -> bool {
        self.axes(ring) == [true; 2]
    }

    /// Duty of this original rim after any pre-admission loss of native support.
    #[expect(
        clippy::indexing_slicing,
        reason = "original ring IDs index the issuing inventory's admission evidence"
    )]
    pub(super) fn hole(&self, ring: usize) -> FixedHole {
        self.holes[ring]
    }

    /// Whether an initially confined rim is omitted by the current native word.
    pub(super) fn has_inactive_confined_rim(&self, active: &[bool]) -> bool {
        debug_assert_eq!(active.len(), self.axes.len());
        active
            .iter()
            .zip(&self.axes)
            .any(|(&live, &axes)| !live && axes == [true; 2])
    }

    /// Fixture admission that deliberately withholds any initial rim proof.
    #[cfg(test)]
    pub(super) fn without_proof(rings: usize) -> Self {
        Self {
            axes: vec![[false; 2]; rings],
            holes: vec![FixedHole::Retained; rings],
        }
    }
}

/// Test every ordered original chord against intervening grid publications.
pub(super) fn ring_links_are_fixed(grid: PlanarGrid, edges: &[Segment]) -> Result<bool> {
    let lo = ExactRational::zero();
    let hi = ExactRational::one();
    for &edge in edges {
        let sites = [grid.stored_site(edge.start)?, grid.stored_site(edge.end)?];
        if !grid.synchronizes_axes(edge) && !fixed_link(grid, edge, [&lo, &hi], sites)? {
            return Ok(false);
        }
    }
    Ok(true)
}

/// Reduce the stored-site chain before asking whether every link is fixed.
/// On a common line [a,b]+[b,c]=[a,c] as directed currents, even for
/// reversing or unequal subdivisions. One remaining site proves zero chain.
fn retraced_ring_is_fixed(grid: PlanarGrid, edges: &[Segment], first: XY) -> Result<bool> {
    let mut chain = vec![first];
    for edge in edges {
        let site = grid.stored_site(edge.end)?;
        while let [.., a, b] = chain.as_slice()
            && grid_collinear(*a, *b, site)
        {
            chain.pop();
        }
        if chain.last() != Some(&site) {
            chain.push(site);
        }
    }
    Ok(chain.len() == 1 && ring_links_are_fixed(grid, edges)?)
}

impl InitialRings {
    /// Quantize original ring carriers and collect only source-backed candidates.
    pub(super) fn inspect(source: &ExactSourceInventory, grid: PlanarGrid) -> Result<Self> {
        use crate::geometry::Coordinates as _;
        use crate::geometry::area::{CycleSignFilter, open_xy_cycle_winding};

        let mut active = source
            .ring_kinds
            .iter()
            .map(|kind| *kind == RingKind::Winding)
            .collect::<Vec<_>>();
        let mut axes = vec![[false; 2]; active.len()];
        let mut fixed_holes = vec![None; active.len()];
        let mut fixed_currents = Vec::new();
        for path in &source.source_catalog.paths {
            let SourcePathKind::Ring { hole: is_hole, .. } = path.kind else {
                continue;
            };
            let Some(ring) = source.source_rings.get(path.edges.start).copied().flatten() else {
                continue;
            };
            let ring = ring as usize;
            #[expect(
                clippy::indexing_slicing,
                reason = "the original ring publishes a row in each of these admission columns"
            )]
            let (ring_active, ring_axes, fixed_hole) =
                (&mut active[ring], &mut axes[ring], &mut fixed_holes[ring]);
            let mut points = path.coordinates.iter_coords();
            let Some(first) = points.next() else {
                continue;
            };
            let first = grid.stored_site(first.xy())?;
            let (mut same_x, mut same_y) = (true, true);
            let mut collinear = true;
            let mut second = None;
            let [mut left, mut right] = [first, first];
            let mut sign = (*ring_active)
                .then(|| CycleSignFilter::new(first, path.edges.len()))
                .flatten();
            let mut preceding = [first, first];
            let mut has_retrace = false;
            for point in points {
                let site = grid.stored_site(point.xy())?;
                if let Some(sign) = &mut sign {
                    sign.push(site);
                }
                same_x &= crate::geometry::same_topological_coordinate(site.x, first.x);
                same_y &= crate::geometry::same_topological_coordinate(site.y, first.y);
                if collinear && site != first {
                    let line = second.get_or_insert(site);
                    collinear = grid_collinear(first, *line, site);
                    // A vertical ring is already covered by the axial proof.
                    if site.x < left.x {
                        left = site;
                    }
                    if site.x > right.x {
                        right = site;
                    }
                }
                let [a, b] = preceding;
                if !has_retrace && site != b {
                    let reverses = |a, b, c| (a < b && c < b) || (a > b && c > b);
                    has_retrace = (reverses(a.x, b.x, site.x) || reverses(a.y, b.y, site.y))
                        && grid_collinear(a, b, site);
                    preceding = [b, site];
                }
            }
            // Monotone component maps confine the whole original ring to
            // the axis, not just its stored vertices.
            *ring_axes = [same_x, same_y];
            *ring_active &= !same_x && !same_y;
            #[expect(
                clippy::indexing_slicing,
                reason = "the source path owns an occurrence range in its own original segment census"
            )]
            let edges = &source.source_segments[path.edges.clone()];
            if *ring_active && collinear && ring_links_are_fixed(grid, edges)? {
                if is_hole {
                    *fixed_hole = Some(FixedRim::Chord([left, right].map(PointKey::new)));
                } else {
                    *ring_active = false;
                }
            } else if *ring_active
                && !collinear
                && has_retrace
                && retraced_ring_is_fixed(grid, edges, first)?
            {
                if is_hole {
                    *fixed_hole = Some(FixedRim::Retrace);
                } else {
                    *ring_active = false;
                }
            } else if *ring_active && !collinear && sign.and_then(CycleSignFilter::finish).is_none()
            {
                // Replay only an inconclusive filter. Signed area is merely
                // necessary; both raw and selected chains still need proof.
                let sites = path
                    .coordinates
                    .iter_coords()
                    .map(|point| grid.stored_site(point.xy()))
                    .collect::<Result<Vec<_>>>()?;
                if !open_xy_cycle_winding(&sites).is_degenerate()
                    || !ring_links_are_fixed(grid, edges)?
                {
                    continue;
                }
                fixed_currents.push((
                    ring,
                    sites
                        .array_windows()
                        .filter_map(|&[start, end]| {
                            (start != end).then_some(Segment { start, end })
                        })
                        .collect(),
                ));
            }
        }
        for rings in &source.polygon_ring_ranges {
            if let [false, holes @ ..] = super::member_ring_roles_mut(&mut active, rings) {
                holes.fill(false);
            }
        }
        Ok(Self {
            active,
            axes,
            fixed_holes,
            fixed_currents,
        })
    }

    /// Settle candidate losses against the exact original occupied pieces.
    /// Preserve their cells only if a live shell still owes a dormant-rim proof.
    pub(super) fn resolve(
        self,
        source: &ExactSourceInventory,
        grid: PlanarGrid,
        full: Option<&ExactPartition<'_>>,
        pieces: &[SourcePiece],
    ) -> Result<ResolvedRings> {
        let Self {
            active: mut active_rings,
            axes: dead_axes,
            fixed_holes,
            fixed_currents,
        } = self;
        let mut fixed_holes = if let Some(full) = full
            && fixed_holes.iter().any(Option::is_some)
        {
            classify_fixed_holes(source, full, pieces, fixed_holes)
        } else {
            vec![FixedHole::Retained; active_rings.len()]
        };
        if let Some(full) = full {
            withdraw_exact_zero_shells(source, full, pieces, &mut active_rings);
            withdraw_fixed_currents(
                source,
                full,
                pieces,
                grid,
                fixed_currents,
                &mut active_rings,
                &mut fixed_holes,
            )?;
        }
        for (active, &role) in active_rings.iter_mut().zip(&fixed_holes) {
            *active &= role == FixedHole::Retained;
        }
        // Carry original cells only for a live shell with a confined dormant
        // rim. Ordinary and whole-shell-only admissions release them as before.
        let keep_shell_roster = source.polygon_ring_ranges.iter().any(|rings| {
            let [true, live @ ..] = super::member_ring_roles(&active_rings, rings) else {
                return false;
            };
            #[expect(
                clippy::indexing_slicing,
                reason = "source member ranges address both ordered admission columns"
            )]
            let axes = &dead_axes[rings.clone()];
            live.iter()
                .zip(axes.iter().skip(1))
                .any(|(&live, &axes)| !live && axes == [true; 2])
        });
        Ok(ResolvedRings {
            active_rings,
            evidence: RimEvidence {
                axes: dead_axes,
                holes: fixed_holes,
            },
            keep_shell_roster,
        })
    }
}

/// Every projected source atom is on its fixed carrier chord. Exact noding
/// splits unequal subdivisions before testing directed multiplicity, and the
/// separate selected-piece labels prohibit borrowing an opposite winding.
fn withdraw_fixed_currents(
    source: &ExactSourceInventory,
    original: &ExactPartition<'_>,
    pieces: &[SourcePiece],
    grid: PlanarGrid,
    candidates: Vec<(usize, Vec<Segment>)>,
    active: &mut [bool],
    holes: &mut [FixedHole],
) -> Result<()> {
    if candidates.is_empty() {
        return Ok(());
    }
    let mut by_polygon = std::collections::BTreeMap::<_, Vec<_>>::new();
    for piece in pieces {
        by_polygon.entry(piece.polygon).or_default().push(piece);
    }
    let mut fixed_roots = std::collections::BTreeMap::new();
    'rim: for (ring, strokes) in candidates {
        let polygon = source.polygon_for_ring(ring) as usize;
        let rings = source.polygon_rings_at(polygon);
        let is_hole = ring != rings.start;
        if !matches!(super::member_ring_roles(active, rings), [true, ..]) {
            continue;
        }
        let mut currents = RimCurrents::new(strokes);
        for (index, piece) in by_polygon.get(&polygon).into_iter().flatten().enumerate() {
            for &(atom, reversed) in &piece.boundary {
                if is_hole {
                    let mut owners = source.member_ring_uses(original.owners(atom), polygon);
                    let Some((first_owner, _)) = owners.next() else {
                        continue;
                    };
                    // The selected occupied side, not a raw ring vote, owns
                    // this stroke. Mixed or repeated uses stay on the old path.
                    if first_owner != ring {
                        if owners.any(|(owner, _)| owner == ring) {
                            continue 'rim;
                        }
                        continue;
                    }
                    if owners.next().is_some() {
                        continue 'rim;
                    }
                } else if rings.len() > 1 {
                    // A whole-member proof includes every selected boundary,
                    // including holes that actually bound occupied source
                    // pieces. Rings with no selected side add no proof stroke.
                    for &(root, _) in original.owners(atom) {
                        let owner = root as usize;
                        let Some(owner_ring) = source.source_ring_at(owner).map(|id| id as usize)
                        else {
                            continue;
                        };
                        if owner_ring == ring || !rings.contains(&owner_ring) {
                            continue;
                        }
                        let fixed = match fixed_roots.entry(root) {
                            std::collections::btree_map::Entry::Occupied(entry) => *entry.get(),
                            std::collections::btree_map::Entry::Vacant(entry) => {
                                *entry.insert(ring_links_are_fixed(
                                    grid,
                                    std::slice::from_ref(source.source_segment_at(owner)),
                                )?)
                            },
                        };
                        if !fixed {
                            continue 'rim;
                        }
                    }
                }
                let span = original.span_at(atom);
                let site = |node| -> Result<XY> {
                    let [x, y] = original.rational_xy(node)?;
                    Ok(grid.exact_site([&x, &y])?.0)
                };
                let (mut start, mut end) = (site(span.start)?, site(span.end)?);
                if start != end {
                    if reversed {
                        std::mem::swap(&mut start, &mut end);
                    }
                    currents.push_occupied(index, Segment { start, end });
                }
            }
        }
        if currents.all_cancel()? {
            if is_hole {
                #[expect(
                    clippy::indexing_slicing,
                    reason = "fixed current candidates name their original ring role slots"
                )]
                let hole = &mut holes[ring];
                *hole = FixedHole::Cancelled;
            } else {
                // No native marks or fields survive a withdrawn member,
                // including from unselected, otherwise-live dependent holes.
                super::member_ring_roles_mut(active, rings).fill(false);
            }
        }
    }
    Ok(())
}

/// Clear a label-free shell when its raw original current is identically
/// zero. All uses of a physical source span follow one route, even when no
/// particular word for that span is forced. Exact opposite multiplicities
/// survive removal of foreign subdivisions, so no candidate can give the
/// shell area or leave its dependent holes, marks, or fields live.
fn withdraw_exact_zero_shells(
    source: &ExactSourceInventory,
    full: &ExactPartition<'_>,
    pieces: &[SourcePiece],
    active: &mut [bool],
) {
    let mut occupied = pieces.iter().map(|piece| piece.polygon).peekable();
    let mut zero = None;
    for (polygon, rings) in source.polygon_ring_ranges.iter().enumerate() {
        let has_label = occupied.next_if_eq(&polygon).is_some();
        while occupied.next_if_eq(&polygon).is_some() {}
        if matches!(super::member_ring_roles(active, rings), [true, ..]) && !has_label {
            let marks = zero.get_or_insert_with(|| vec![false; active.len()]);
            let [shell, ..] = super::member_ring_roles_mut(marks, rings) else {
                unreachable!("an active member supplied a shell record");
            };
            *shell = true;
        }
    }
    let Some(mut zero) = zero else {
        return;
    };
    let mut current = std::collections::BTreeMap::<usize, i64>::new();
    for owners in full.provenance.iter() {
        current.clear();
        for &(root, reverse) in owners {
            let Some(ring) = source.source_ring_at(root as usize).map(|r| r as usize) else {
                continue;
            };
            #[expect(
                clippy::indexing_slicing,
                reason = "original carrier provenance supplies ring ordinals in this candidate mask"
            )]
            let candidate = zero[ring];
            if candidate {
                // At most one unit per use in this u32-offset provenance row.
                let jump = current.entry(ring).or_default();
                *jump = jump.wrapping_add(if reverse { -1 } else { 1 });
            }
        }
        for (&ring, &jump) in &current {
            if jump != 0 {
                #[expect(
                    clippy::indexing_slicing,
                    reason = "the sparse current contains only enrolled original ring IDs"
                )]
                let candidate = &mut zero[ring];
                *candidate = false;
            }
        }
    }
    for rings in &source.polygon_ring_ranges {
        if matches!(super::member_ring_roles(&zero, rings), [true, ..]) {
            super::member_ring_roles_mut(active, rings).fill(false);
        }
    }
}

/// Rim group with its proof family; only chord groups can have multiple rims.
/// An admitted group of fixed rims, separate from the original ring ordinal.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
struct RimGroupId(usize);

#[derive(Clone, Copy, PartialEq, Eq)]
enum RimGroup {
    Chord(RimGroupId),
    Retrace(RimGroupId),
}

impl RimGroup {
    const fn id(self) -> RimGroupId {
        match self {
            Self::Chord(id) | Self::Retrace(id) => id,
        }
    }
}

/// Candidate roles start as cancelled and retain only source-backed obligations.
struct FixedGroupRoles(Vec<FixedHole>);

impl FixedGroupRoles {
    fn enroll(&mut self) -> RimGroupId {
        let id = RimGroupId(self.0.len());
        self.0.push(FixedHole::Cancelled);
        id
    }

    #[expect(
        clippy::indexing_slicing,
        reason = "group IDs index roles as enrolled in this table"
    )]
    fn role(&self, id: RimGroupId) -> FixedHole {
        self.0[id.0]
    }

    #[expect(
        clippy::indexing_slicing,
        reason = "the source group was enrolled in this role table"
    )]
    fn set(&mut self, id: RimGroupId, role: FixedHole) {
        self.0[id.0] = role;
    }
}

/// Group same-member fixed holes on the same evidenced chord. A selected
/// boundary atom contributes once, not once per ring occurrence. Retain
/// a group with other same-member ownership on any selected atom; only
/// otherwise may its fixed image close or separate per original piece.
/// Retraces additionally need exact directed coverage of the whole rim.
fn classify_fixed_holes(
    source: &ExactSourceInventory,
    original: &ExactPartition<'_>,
    pieces: &[SourcePiece],
    candidates: Vec<Option<FixedRim>>,
) -> Vec<FixedHole> {
    let mut groups = BTreeMap::new();
    let mut roles = FixedGroupRoles(Vec::new());
    let mut has_retrace = false;
    let by_ring = candidates
        .into_iter()
        .enumerate()
        .map(|(ring, rim)| {
            rim.map(|rim| match rim {
                FixedRim::Chord(chord) => RimGroup::Chord(
                    *groups
                        .entry((source.polygon_for_ring(ring), chord))
                        .or_insert_with(|| roles.enroll()),
                ),
                FixedRim::Retrace => {
                    has_retrace = true;
                    RimGroup::Retrace(roles.enroll())
                },
            })
        })
        .collect::<Vec<_>>();
    #[expect(
        clippy::indexing_slicing,
        reason = "source ring IDs index the admitted group roster"
    )]
    let group_at = |ring: usize| by_ring[ring];
    // A noncollinear rim has no common line on which closure suffices.
    // Compare its selected exact subchain with the whole authored ring,
    // up to orientation. Only the whole ring has the fixed zero proof.
    let mut full_retrace = BTreeMap::<usize, usize>::new();
    if has_retrace {
        for owners in original.provenance.iter() {
            for &(root, _) in owners {
                if let Some(ring) = source.source_ring_at(root as usize)
                    && matches!(group_at(ring as usize), Some(RimGroup::Retrace(_)))
                {
                    let count = full_retrace.entry(ring as usize).or_default();
                    *count = count.wrapping_add(1);
                }
            }
        }
    }
    #[expect(
        clippy::indexing_slicing,
        reason = "selected retraces belong to rims already counted in the original full trace"
    )]
    let authored_count = |ring: usize| full_retrace[&ring];
    let mut combined_retrace = BTreeMap::<usize, [usize; 2]>::new();
    let mut partial_retrace = BTreeSet::new();
    for piece in pieces {
        let mut balance = BTreeMap::<(RimGroupId, u32), i64>::new();
        let mut selected_retrace = BTreeMap::<usize, [usize; 2]>::new();
        for &(atom, reversed) in &piece.boundary {
            let mut owners = source.member_ring_uses(original.owners(atom), piece.polygon);
            let Some((ring, root_reversed)) = owners.next() else {
                continue;
            };
            let group = group_at(ring);
            let retrace = matches!(group, Some(RimGroup::Retrace(_)));
            let mut exclusive = true;
            for (other_ring, _) in owners {
                let other = group_at(other_ring);
                // A chord group counts selected atoms; a retrace must
                // match exactly one directed occurrence on each atom.
                if !retrace && other == group {
                    continue;
                }
                exclusive = false;
                if let Some(other) = other {
                    roles.set(other.id(), FixedHole::Retained);
                }
            }
            let Some(group) = group.map(RimGroup::id) else {
                continue;
            };
            if !exclusive {
                roles.set(group, FixedHole::Retained);
            } else if roles.role(group) == FixedHole::Cancelled {
                if retrace {
                    let [forward, reverse] = selected_retrace.entry(ring).or_default();
                    let count = if reversed ^ root_reversed {
                        reverse
                    } else {
                        forward
                    };
                    *count = count.wrapping_add(1);
                    continue;
                }
                let span = original.span_at(atom);
                let sign = if reversed { -1 } else { 1 };
                // Each selected atom is counted once for its group in this piece.
                let start = balance.entry((group, span.start.0)).or_default();
                *start = start.wrapping_add(sign);
                let end = balance.entry((group, span.end.0)).or_default();
                *end = end.wrapping_sub(sign);
            }
        }
        for (ring, selected) in selected_retrace {
            let combined = combined_retrace.entry(ring).or_default();
            for (total, count) in combined.iter_mut().zip(selected) {
                *total = total.wrapping_add(count);
            }
            let full = authored_count(ring);
            if selected != [full, 0] && selected != [0, full] {
                partial_retrace.insert(ring);
            }
        }
        for ((group, _), winding) in balance {
            if winding != 0 && roles.role(group) == FixedHole::Cancelled {
                roles.set(group, FixedHole::Separator);
            }
        }
    }
    // Exact source layout visits each boundary atom once per member:
    // only its occupied side is emitted, without re-noding the atom.
    // Exclusive single ownership makes the counts a subset of the
    // authored occurrences, so repeats cannot mask missing coverage.
    for (ring, selected) in combined_retrace {
        let group = group_at(ring).expect("retraced rim group").id();
        if roles.role(group) != FixedHole::Cancelled {
            continue;
        }
        let full = authored_count(ring);
        if selected != [full, 0] && selected != [0, full] {
            roles.set(group, FixedHole::Retained);
        } else if partial_retrace.contains(&ring) {
            // The whole member's retrace is zero, but the selected
            // pieces still need their actual, opposed sides for proof.
            roles.set(group, FixedHole::Separator);
        }
    }
    by_ring
        .into_iter()
        .map(|group| group.map_or(FixedHole::Retained, |group| roles.role(group.id())))
        .collect()
}
