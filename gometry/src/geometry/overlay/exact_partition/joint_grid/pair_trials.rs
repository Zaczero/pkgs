//! Reciprocal fixed-current loss and exact-mask readmission.
//!
//! Candidate pairs carry actual original piece labels. Connected original
//! owners determine the maximal trial masks; only the native exact-mask
//! writer can accept a nominated mask and publish its geometry.

use std::collections::{BTreeMap, BTreeSet};

use super::{
    Atom, KnotSource, OriginalAdmission, Plan, ReadmissionObligations, RetainedDrawing, SourcePiece,
};
use crate::error::Result;
use crate::geometry::graph::CellTopology as _;
use crate::geometry::graph::support::OriginalSupport;
use crate::geometry::overlay::exact_partition::{ExactSourceInventory, NodeId};
use crate::geometry::segments::ordering;
use crate::geometry::{CoordinateAxes, OverlayOp, PointKey, Shape};

/// A loss candidate with its original label, exact rank and fixed routes.
/// The proof uses the candidate's actual piece, not a parallel piece-ID lookup.
struct ReciprocalCandidate<'a> {
    /// Occupied piece ordinal in the original admission.
    original: usize,
    piece: &'a SourcePiece,
    /// First boundary node by exact original coordinate, not drawing order.
    minimum: NodeId,
    sites: BTreeSet<PointKey>,
    /// Fixed routes scanned once for dependencies on other candidates’ marks.
    footprint: Vec<&'a Atom>,
}

/// Reciprocal fixed-current proofs over complete original owner rosters.
#[derive(Debug)]
pub(super) struct PairTrials {
    components: Vec<ReciprocalComponent>,
    fixed_absent: Vec<usize>,
}

#[derive(Debug)]
struct ReciprocalComponent {
    members: Vec<usize>,
    /// Alternating along an exact-source-ordered spanning tree ensures a
    /// maximal mask immediately, whether or not all proof edges can cross.
    preferred: Vec<bool>,
    edges: Vec<[ReciprocalLabel; 2]>,
}

/// A position in a single connected component’s member roster, not an
/// original polygon or occupied-piece ordinal.
#[derive(Clone, Copy, Debug)]
struct MemberSlot(usize);

/// One end of a proof edge: whole-member state and original label evidence.
#[derive(Debug)]
struct ReciprocalLabel {
    member_slot: MemberSlot,
    original: usize,
}

/// Only nominates inclusion-maximal potential masks. Readmission must
/// witness the entire mask; an unwritable nomination proves nothing.
struct ReciprocalProfiles<'component> {
    component: &'component ReciprocalComponent,
    flips: Vec<bool>,
    pinned: Vec<bool>,
}

impl<'component> ReciprocalProfiles<'component> {
    fn new(component: &'component ReciprocalComponent) -> Self {
        Self {
            component,
            flips: vec![false; component.members.len()],
            pinned: vec![false; component.members.len()],
        }
    }

    /// Bit zero reflects the component; remaining bits flip individual
    /// non-seed owners. This is a bijection with the live assignments.
    #[expect(
        clippy::indexing_slicing,
        reason = "each trial starts with a seed member; every slot and mask is issued by its exact component roster"
    )]
    fn live(&self, MemberSlot(slot): MemberSlot) -> bool {
        self.component.preferred[slot] ^ self.flips[0] ^ (slot != 0 && self.flips[slot])
    }

    fn nominate(&self, omitted: &mut Vec<usize>, absent: &mut Vec<usize>) {
        for (slot, &member) in self.component.members.iter().enumerate() {
            if !self.live(MemberSlot(slot)) {
                omitted.push(member);
            }
        }
        for [a, b] in &self.component.edges {
            let (left, right) = (self.live(a.member_slot), self.live(b.member_slot));
            if !left || right {
                absent.push(a.original);
            }
            if !right || left {
                absent.push(b.original);
            }
        }
    }

    /// Advance the local mask, resetting on carry. The seed bit reflects
    /// the whole assignment first, preserving the initial two choices of
    /// the former alternating trial without requiring a bipartite graph.
    fn advance(&mut self) -> bool {
        loop {
            let Some(slot) = self.flips.iter().position(|&flipped| !flipped) else {
                self.flips.fill(false);
                return false;
            };
            let (carry, [next, ..]) = self.flips.split_at_mut(slot) else {
                unreachable!("the carry target belongs to this trial mask");
            };
            carry.fill(false);
            *next = true;
            self.pinned.fill(false);
            let component = self.component;
            for [a, b] in &component.edges {
                if self.live(a.member_slot) != self.live(b.member_slot) {
                    self.pin(a.member_slot);
                    self.pin(b.member_slot);
                }
            }
            // Every retained label pins its live owner and its absent
            // opponent. If a member is free, flipping it preserves all
            // retained labels and adds one from an incident proof edge.
            if self.pinned.iter().all(|&pinned| pinned) {
                return true;
            }
        }
    }

    #[expect(
        clippy::indexing_slicing,
        reason = "proof edges name slots in this trial's component and its equally sized pin mask"
    )]
    fn pin(&mut self, MemberSlot(slot): MemberSlot) {
        self.pinned[slot] = true;
    }
}

impl Plan<'_> {
    /// Match reciprocal fixed-current exclusions at label scope, then solve
    /// the maximal-mask trials at original member scope. Fixed partial absences
    /// do not nominate withdrawals.
    pub(super) fn paired_loss_profiles(
        &self,
        source: &ExactSourceInventory,
        original: &OriginalAdmission<'_>,
        drawing: &RetainedDrawing,
        support: &OriginalSupport,
        missing: &[usize],
        fixed: &[usize],
        cleaned: bool,
    ) -> Result<Option<PairTrials>> {
        if missing.is_empty() {
            return Ok(None);
        }
        let full = &original.full;
        let mut pieces = self.piece_groups();
        for (polygon, rings) in source.polygon_ring_ranges.iter().enumerate() {
            let (mut ids, _) = pieces.take(polygon);
            let roles = super::member_ring_roles(&self.active_rings, rings);
            if !ids.is_empty()
                && ids.clone().all(|id| fixed.binary_search(&id).is_ok())
                && roles.iter().all(|&active| !active)
            {
                continue;
            }
            if ids.is_empty() || !matches!(roles, [true, ..]) {
                return Ok(None);
            }
            if ids.clone().any(|id| missing.binary_search(&id).is_ok()) {
                if ids.clone().any(|id| missing.binary_search(&id).is_err())
                    || roles.iter().any(|&live| !live)
                {
                    return Ok(None);
                }
            } else if ids.all(|id| fixed.binary_search(&id).is_ok())
                || (!cleaned && roles.iter().any(|&live| !live))
            {
                return Ok(None);
            }
        }
        debug_assert!(pieces.remaining.is_empty());

        let ports = std::collections::BTreeSet::new();
        let mut candidates = Vec::new();
        let mut owners = BTreeMap::<_, Vec<usize>>::new();
        let mut fixed_in_contest = Vec::new();
        let mut conditional_owners = BTreeSet::new();
        for &id in missing {
            let piece = self.piece(id);
            let sites = self.authored_mark_sites(source, piece.polygon)?;
            if original.excludes_label(source, self.grid, id, piece, &sites)? {
                fixed_in_contest.push(id);
                continue;
            }
            let mut atoms = Vec::new();
            for &(atom, _) in &piece.boundary {
                let route = if cleaned {
                    if !self
                        .cleaned_ancestry()
                        .is_some_and(|ancestry| ancestry.has_pinned_live_boundary(id))
                        || !self.piece_owns_span_ends(source, full, piece, atom)
                    {
                        return Ok(None);
                    }
                    let Some(route) =
                        self.live_retirement_atom(source, full, piece, atom, Some(&ports))?
                    else {
                        return Ok(None);
                    };
                    route
                } else {
                    self.atom(atom)
                };
                if !self.atom_chain_is_fixed(route)? {
                    return Ok(None);
                }
                atoms.push(route);
            }
            let occupied = support.polygons.support(
                &support.rows,
                piece.polygon,
                source.polygon_operand_at(piece.polygon) as usize,
            );
            if (0..drawing.cells.face_count()).any(|face| occupied.face(face as u32)) {
                return Ok(None);
            }
            conditional_owners.insert(piece.polygon);
            let mut minimum = None;
            for &(atom, _) in &piece.boundary {
                let span = *full.span_at(atom);
                for node in [span.start, span.end] {
                    if let Some(before) = minimum
                        && !full.compare_nodes(node, before)?.is_lt()
                    {
                        continue;
                    }
                    minimum = Some(node);
                }
            }
            let Some(minimum) = minimum else {
                return Ok(None);
            };
            for &site in &sites {
                owners.entry(site).or_default().push(candidates.len());
            }
            candidates.push(ReciprocalCandidate {
                original: id,
                piece,
                minimum,
                sites,
                footprint: atoms,
            });
        }
        // Leave wholly independently lost members to the existing whole-
        // member withdrawal owner. A fixed lobe does not nominate removal.
        if candidates.is_empty()
            || candidates.len() % 2 != 0
            || fixed_in_contest
                .iter()
                .any(|&id| !conditional_owners.contains(&self.piece(id).polygon))
        {
            return Ok(None);
        }
        let dependencies: Vec<BTreeSet<usize>> = candidates
            .iter_mut()
            .map(|candidate| {
                std::mem::take(&mut candidate.footprint)
                    .into_iter()
                    .flat_map(|atom| &atom.knots)
                    .filter(|knot| {
                        matches!(knot.source, KnotSource::ForeignMark)
                            && !self.points.contains(&knot.site)
                    })
                    .map(|knot| PointKey::new(knot.site))
                    .filter(|site| !candidate.sites.contains(site))
                    .filter_map(|site| owners.get(&site))
                    .flatten()
                    .copied()
                    .collect()
            })
            .collect();
        drop(owners);
        let mut paired = vec![false; candidates.len()];
        let mut pairs = Vec::new();
        for (left, (a, others)) in candidates.iter().zip(&dependencies).enumerate() {
            for &right in
                others.range((std::ops::Bound::Excluded(left), std::ops::Bound::Unbounded))
            {
                #[expect(
                    clippy::indexing_slicing,
                    reason = "the reciprocity edges directly name candidates in these aligned rows"
                )]
                let (b, reciprocal) = (&candidates[right], &dependencies[right]);
                if a.piece.polygon == b.piece.polygon || !reciprocal.contains(&left) {
                    continue;
                }
                let shared = a.sites.union(&b.sites).copied().collect();
                // Exact original brackets are independently authored by each
                // piece's own member. The two live members preserve the
                // supporting foreign knots. Dropping another member can only
                // remove intervening marks, which the fixed chord already
                // makes neutral. No host permission is inferred here.
                let mut stable = true;
                for candidate in [a, b] {
                    stable &= self.piece_chain_stable_on_points(
                        source,
                        full,
                        candidate.piece,
                        cleaned,
                        &ports,
                        Some(&shared),
                    )?;
                }
                if !stable {
                    continue;
                }
                let (before_right, from_right) = paired.split_at_mut(right);
                #[expect(
                    clippy::indexing_slicing,
                    reason = "the ordered pair has two distinct admitted candidate indices, left < right"
                )]
                let (left_mark, right_mark) = (&mut before_right[left], &mut from_right[0]);
                if *left_mark || *right_mark {
                    return Ok(None);
                }
                let order = full.compare_nodes(a.minimum, b.minimum)?;
                if order.is_eq() {
                    return Ok(None);
                }
                *left_mark = true;
                *right_mark = true;
                pairs.push(if order.is_lt() { [a, b] } else { [b, a] });
            }
        }
        if paired.contains(&false) {
            return Ok(None);
        }
        drop(dependencies);
        drop(paired);
        // Rank pairs and their alternatives by exact original source, not
        // original IDs (which identify obligations but reflect input order).
        ordering::try_sort_by(&mut pairs, |[first_a, last_a], [first_b, last_b]| {
            let order = full.compare_nodes(first_a.minimum, first_b.minimum)?;
            if !order.is_eq() {
                return Ok(order);
            }
            full.compare_nodes(last_a.minimum, last_b.minimum)
        })?;
        for [[first_a, last_a], [first_b, last_b]] in pairs.array_windows() {
            if full
                .compare_nodes(first_a.minimum, first_b.minimum)?
                .is_eq()
                && full.compare_nodes(last_a.minimum, last_b.minimum)?.is_eq()
            {
                return Ok(None);
            }
        }
        // Keeping one label keeps all of its owner's marks. Form components
        // from exactly these proof edges; do not enroll unrelated survivors.
        let mut adjacent = BTreeMap::<usize, Vec<usize>>::new();
        for &[left, right] in &pairs {
            let (left, right) = (left.piece.polygon, right.piece.polygon);
            adjacent.entry(left).or_default().push(right);
            adjacent.entry(right).or_default().push(left);
        }
        let mut components = Vec::new();
        let mut locations = BTreeMap::new();
        for &[first, _] in &pairs {
            let seed = first.piece.polygon;
            if locations.contains_key(&seed) {
                continue;
            }
            let mut component = ReciprocalComponent {
                members: vec![seed],
                preferred: vec![true],
                edges: Vec::new(),
            };
            let index = components.len();
            locations.insert(seed, (index, MemberSlot(0)));
            let mut slot = 0_usize;
            while let Some((&member, &preferred)) = component
                .members
                .get(slot)
                .zip(component.preferred.get(slot))
            {
                #[expect(
                    clippy::indexing_slicing,
                    reason = "the component traversal enrolls only source members from this reciprocal adjacency"
                )]
                let neighbors = &adjacent[&member];
                for &neighbor in neighbors {
                    if let std::collections::btree_map::Entry::Vacant(entry) =
                        locations.entry(neighbor)
                    {
                        entry.insert((index, MemberSlot(component.members.len())));
                        component.members.push(neighbor);
                        component.preferred.push(!preferred);
                    }
                }
                slot = slot.wrapping_add(1);
            }
            components.push(component);
        }
        #[expect(
            clippy::indexing_slicing,
            reason = "the completed reciprocal walk issued component slots for both endpoints of every pair"
        )]
        let location = |member: usize| locations[&member];
        for [first, last] in pairs {
            let (component, first_slot) = location(first.piece.polygon);
            let (other_component, last_slot) = location(last.piece.polygon);
            debug_assert_eq!(component, other_component);
            #[expect(
                clippy::indexing_slicing,
                reason = "component IDs are issued in this component roster's append order"
            )]
            let owner = &mut components[component];
            owner.edges.push([
                ReciprocalLabel {
                    member_slot: first_slot,
                    original: first.original,
                },
                ReciprocalLabel {
                    member_slot: last_slot,
                    original: last.original,
                },
            ]);
        }
        fixed_in_contest.extend_from_slice(fixed);
        Ok(Some(PairTrials {
            components,
            fixed_absent: fixed_in_contest,
        }))
    }

    /// The original plan owns the alternatives. Each generated candidate
    /// ends at the exact-mask writer and cannot nominate another profile.
    pub(super) fn readmit_pair_trials(
        &self,
        source: &ExactSourceInventory,
        operation: OverlayOp,
        axes: CoordinateAxes,
        seed: &[usize],
        trials: &PairTrials,
    ) -> Result<Option<Shape>> {
        let mut profiles = trials
            .components
            .iter()
            .map(ReciprocalProfiles::new)
            .collect::<Vec<_>>();
        loop {
            let mut members = seed.to_vec();
            let mut absent = trials.fixed_absent.clone();
            for profile in &profiles {
                profile.nominate(&mut members, &mut absent);
            }
            absent.sort_unstable();
            if let Ok(shape) = self.readmit(
                source,
                operation,
                axes,
                &members,
                ReadmissionObligations::ExactMaskTrial {
                    absent,
                    seed: seed.to_vec(),
                },
            )? {
                return Ok(Some(shape));
            }
            if !profiles.iter_mut().rev().any(ReciprocalProfiles::advance) {
                return Ok(None);
            }
        }
    }
}
