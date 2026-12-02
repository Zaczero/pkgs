//! Source-labelled 2-chain certificate on the native or exact proof partition.
//!
//! Positive credit is per original occupied component, never per drawn face.
//! Ambiguous reference overlap or orientation is unknown, not collapsed support.

use std::collections::{BTreeMap, BTreeSet};

use super::{AreaLoss, Atom, Result};
use crate::geometry::graph::{CellTopology, CellWalk, FaceDual, RingWindings};
use crate::geometry::segments::ordering::try_sort_by;

type MemberSides = Vec<(usize, bool)>;

/// At least two contributing members must select opposite authored sides.
fn has_opposed_sides(sides: &[(usize, bool)]) -> bool {
    let [(_, first), rest @ ..] = sides else {
        return false;
    };
    rest.iter().any(|&(_, side)| side != *first)
}

struct SharedInterval {
    clocks: [super::ExactRational; 2],
    sides: MemberSides,
}

/// Selected original sides on authored common open intervals, indexed by
/// corresponding live route atom. Other consumers retain their occurrence
/// multiplicity; this certificate only needs each member's selected side.
#[derive(Default)]
pub(super) struct OpposedSides(BTreeMap<usize, MemberSides>);

/// Native review of the authored common interval before proof refinement.
pub(super) enum OpposedSideReview {
    /// This receipt identifies no contradiction; other checks still apply.
    Clear,
    /// Two exhaustively bound opposed source sides open onto the same native side.
    Excluded,
    /// A possible conflict exceeds the direct two-side roster.
    Unsupported,
}

impl OpposedSides {
    pub(super) fn admit(
        source: &super::ExactSourceInventory,
        full: &super::ExactPartition<'_>,
        pieces: &[super::SourcePiece],
        words: &[super::LineWord],
        filtered_atoms: Option<&[super::Atom]>,
    ) -> Result<Self> {
        let mut sides = BTreeMap::<usize, MemberSides>::new();
        for piece in pieces {
            for &(atom, reverse) in &piece.boundary {
                sides
                    .entry(atom)
                    .or_default()
                    .push((piece.polygon, reverse));
            }
        }
        sides.retain(|_, sides| has_opposed_sides(sides));
        let Some(atoms) = filtered_atoms else {
            return Ok(Self(sides));
        };
        let mut runs = BTreeMap::<usize, Vec<SharedInterval>>::new();
        'source_atom: for (id, mut sides) in sides {
            let mut matched = None;
            let mut owners = BTreeSet::new();
            let span = full.span_at(id);
            for &(root, _) in full.owners(id) {
                let root = root as usize;
                let Some(ring) = source.source_ring_at(root) else {
                    continue;
                };
                let super::LineWord::Spans(uses) = super::LineWord::at(words, root) else {
                    continue;
                };
                let polygon = source.polygon_for_ring(ring as usize) as usize;
                if !sides.iter().any(|&(id, _)| id == polygon) {
                    continue;
                }
                let carrier = *source.source_segment_at(root);
                let interval = [
                    super::along(carrier, full, span.start)?,
                    super::along(carrier, full, span.end)?,
                ];
                let [lo, hi] = super::ordered(&interval)?;
                for use_ in uses {
                    let [start, end] = use_.root_limits();
                    if lo.try_cmp(start)?.is_lt() || hi.try_cmp(end)?.is_gt() {
                        continue;
                    }
                    if matched.is_some_and(|previous| previous != use_.atom) {
                        continue 'source_atom;
                    }
                    matched = Some(use_.atom);
                    owners.insert(polygon);
                    break;
                }
            }
            let Some(target) = matched else {
                continue;
            };
            sides.retain(|&(member, _)| owners.contains(&member));
            if !has_opposed_sides(&sides) {
                continue;
            }
            let carrier = Atom::at(atoms, target).carrier;
            let mut clocks = [
                super::along(carrier, full, span.start)?,
                super::along(carrier, full, span.end)?,
            ];
            if clocks[0].try_cmp(&clocks[1])?.is_gt() {
                clocks.swap(0, 1);
                for (_, side) in &mut sides {
                    *side = !*side;
                }
            }
            sides.sort_unstable();
            runs.entry(target)
                .or_default()
                .push(SharedInterval { clocks, sides });
        }
        let mut common = BTreeMap::new();
        for (target, mut intervals) in runs {
            try_sort_by(&mut intervals, |a, b| a.clocks[0].try_cmp(&b.clocks[0]))?;
            let [start, end] = super::ordered(&Atom::at(atoms, target).interval)?;
            if let Some(sides) = compose_sides(start, end, intervals) {
                common.insert(target, sides);
            }
        }
        Ok(Self(common))
    }

    pub(super) fn review(
        &self,
        source: &super::ExactSourceInventory,
        drawing: &super::RetainedDrawing,
        support: &super::OriginalSupport,
        partition: &super::ExactPartition<'_>,
        uses: &[Vec<(usize, bool)>],
    ) -> OpposedSideReview {
        if self.0.is_empty() {
            return OpposedSideReview::Clear;
        }
        let cells = &drawing.cells;
        for span in 0..cells.span_count() {
            let mut carriers = super::native_span_occurrences(cells, span, partition, uses);
            let Some(carrier) = carriers.next() else {
                continue;
            };
            let Some(sides) = self.0.get(&carrier.0) else {
                continue;
            };
            // Repeated occurrences of one directed interval are not
            // ambiguity. Distinct merged intervals are not this witness.
            if carriers.any(|other| other != carrier) {
                continue;
            }
            let faces = cells.span_faces(span);
            let (mut left_from, mut right_from) = (None, None);
            for &(polygon, reversed) in sides {
                let member = support.polygons.support(
                    &support.rows,
                    polygon,
                    source.polygon_operand_at(polygon) as usize,
                );
                let [left, right] = faces.map(|face| member.face(face));
                if left == right {
                    continue;
                } // Buried or vanished.
                let side = if left {
                    &mut left_from
                } else {
                    &mut right_from
                };
                if side
                    .replace(reversed)
                    .is_some_and(|previous| previous != reversed)
                {
                    return match sides.as_slice() {
                        [(a, _), (b, _)] if a != b => OpposedSideReview::Excluded,
                        _ => OpposedSideReview::Unsupported,
                    };
                }
            }
        }
        OpposedSideReview::Clear
    }
}

/// A removed subdivision is transparent only when its ordered source
/// subintervals tile this exact carrier and retain identical directed sides.
fn compose_sides(
    start: &super::ExactRational,
    end: &super::ExactRational,
    intervals: Vec<SharedInterval>,
) -> Option<MemberSides> {
    let first = intervals.first()?;
    if &first.clocks[0] != start || &intervals.last()?.clocks[1] != end {
        return None;
    }
    if !intervals
        .array_windows::<2>()
        .all(|[a, b]| a.clocks[1] == b.clocks[0] && a.sides == b.sides)
    {
        return None;
    }
    intervals.into_iter().next().map(|first| first.sides)
}

/// Two distinct occupied original cells meeting at one stored source node.
/// Each pair names the outward and inward atom of the occupied-left walk,
/// recorded as the atom and its endpoint at the common node.
pub(super) struct RootedFan {
    pub(super) pieces: [usize; 2],
    node: super::NodeId,
    sectors: [[(usize, bool); 2]; 2],
}

impl RootedFan {
    /// Save only full local sectors from distinct occupied components of the
    /// same member. Nothing is indexed for single-component members.
    pub(super) fn collect(
        drawing: &super::RetainedDrawing,
        partition: &super::ExactPartition<'_>,
        walks: &[(usize, CellWalk)],
        components: &BTreeMap<usize, usize>,
        fans: &mut Vec<Self>,
    ) {
        if components.len() < 2 {
            return;
        }
        let cells = &drawing.cells;
        let mut turns = Vec::new();
        for (component, walk) in walks {
            let darts = walk.darts();
            let &last = darts.last().expect("an occupied face walk is nonempty");
            let mut back = last ^ 1;
            for &out in darts {
                let [site, _] = cells.dart_nodes(out);
                if cells.incident_darts(site).take(5).count() == 4 {
                    turns.push((site, components[component], [out, back]));
                }
                back = out ^ 1;
            }
        }
        turns.sort_unstable_by_key(|turn| turn.0);
        for group in turns.chunk_by(|a, b| a.0 == b.0) {
            let [(_, a, first), (_, b, second)] = group else {
                continue;
            };
            if a != b
                && let Some(fan) =
                    Self::from_sectors(drawing, partition, [*a, *b], [*first, *second])
            {
                fans.push(fan);
            }
        }
    }

    fn from_sectors(
        drawing: &super::RetainedDrawing,
        partition: &super::ExactPartition<'_>,
        pieces: [usize; 2],
        sectors: [[u32; 2]; 2],
    ) -> Option<Self> {
        let cells = &drawing.cells;
        if !sectors.iter().all(|&[out, back]| {
            cells.successor(back ^ 1) == out
                && cells.left_face(out ^ 1) == 0
                && cells.left_face(back) == 0
                && cells.left_face(out) != 0
        }) || cells.left_face(sectors[0][0]) == cells.left_face(sectors[1][0])
        {
            return None;
        }
        let mut node = None;
        let mut roots = [[(0, false); 2]; 2];
        for (output, darts) in roots.iter_mut().zip(sectors) {
            for (root, dart) in output.iter_mut().zip(darts) {
                let [binding] = cells.span_inputs((dart / 2) as usize) else {
                    return None;
                };
                // The geometric atom can hide coincident original roots.
                // This receipt has no matching authority for such a bundle.
                if partition.owners(binding.input).len() != 1 {
                    return None;
                }
                let end = binding.reversed ^ (dart % 2 != 0);
                let span = *partition.span_at(binding.input);
                let source_node = if end { span.end } else { span.start };
                if partition.stored_key(source_node.0 as usize).is_none()
                    || node.is_some_and(|other| other != source_node)
                {
                    return None;
                }
                node = Some(source_node);
                *root = (binding.input, end);
            }
        }
        let mut atoms = roots.map(|pair| pair.map(|(id, _)| id));
        let atoms = atoms.as_flattened_mut();
        atoms.sort_unstable();
        if atoms.array_windows().any(|[a, b]| a == b) {
            return None;
        }
        Some(Self {
            pieces,
            node: node?,
            sectors: roots,
        })
    }

    /// A direct native fan with one occupied sector nested in the other.
    /// Each outgoing germ must be the first nonzero *link at the stored
    /// endpoint*, not a later link with the same source atom label.
    pub(super) fn nests(
        &self,
        atoms: &[super::Atom],
        drawing: &super::RetainedDrawing,
        partition: &super::ExactPartition<'_>,
        uses: &[Vec<(usize, bool)>],
    ) -> Option<u32> {
        let cells = &drawing.cells;
        let mut native = [[0; 2]; 2];
        let mut vertex = None;
        for (result, sector) in native.iter_mut().zip(self.sectors) {
            for (result, (id, end)) in result.iter_mut().zip(sector) {
                let knots = &Atom::at(atoms, id).knots;
                let [first, next] = if end {
                    let [next, last] = knots
                        .last_chunk::<2>()
                        .expect("an atom has two endpoint knots");
                    [last, next]
                } else {
                    let [first, next] = knots
                        .first_chunk::<2>()
                        .expect("an atom has two endpoint knots");
                    [first, next]
                };
                if first.site == next.site
                    || !matches!(first.source,
                    super::KnotSource::Original(node) if node == self.node)
                {
                    return None;
                }
                let node = drawing.original_site(first.site).ok()?;
                if vertex.is_some_and(|other| other != node) {
                    return None;
                }
                vertex = Some(node);
                if cells.incident_darts(node).count() != 4 {
                    return None;
                }
                *result = cells.incident_darts(node).find(|&dart| {
                    let [binding] = cells.span_inputs((dart / 2) as usize) else {
                        return false;
                    };
                    if partition.owners(binding.input).len() != 1 {
                        return false;
                    }
                    let span = *partition.span_at(binding.input);
                    let unique = span.unique as usize;
                    #[expect(
                        clippy::indexing_slicing,
                        reason = "uses and segments share this partition's unique link roster"
                    )]
                    let (owners, link) = (&uses[unique], partition.unique[unique]);
                    let [(original, reverse)] = owners.as_slice() else {
                        return false;
                    };
                    let outgoing = binding.reversed ^ (dart % 2 != 0);
                    *original == id
                        && (*reverse ^ outgoing) == end
                        && if outgoing {
                            [link.end, link.start]
                        } else {
                            [link.start, link.end]
                        } == [first.site, next.site]
                })?;
            }
        }
        for [[outer_out, outer_back], [inner_out, inner_back]] in [native, [native[1], native[0]]] {
            // CCW: outer-out, inner-out, inner-back, outer-back.
            // Keep the original exterior host and require the very same
            // oriented interior of the inner sector to be nested.
            if cells.successor(inner_out ^ 1) == outer_out
                && cells.successor(inner_back ^ 1) == inner_out
                && cells.successor(outer_back ^ 1) == inner_back
                && cells.left_face(outer_back) == 0
                && cells.left_face(outer_out ^ 1) == 0
            {
                return Some(cells.left_face(inner_out));
            }
        }
        None
    }
}

/// Completed support for the original IDs of one layout's piece inventory.
/// Every ID outside the two disjoint exception lists has an occupied witness.
#[derive(Debug)]
pub(super) struct PieceSupport {
    absent: Vec<(usize, AbsenceProof)>,
    residual: AreaLoss,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum AbsenceProof {
    ConfinedZeroChain,
    ConfinedTransfer,
}

impl PieceSupport {
    /// No native occupancy or transported spans; every original chain is zero.
    pub(super) fn zero_chains(count: usize, confined: impl Fn(usize) -> bool) -> Self {
        let mut report = Self::with_transfers(Vec::new());
        for id in 0..count {
            report.record_missing(id, true, &confined);
        }
        report
    }

    fn with_transfers(transferred: Vec<usize>) -> Self {
        Self {
            absent: transferred
                .into_iter()
                .map(|id| (id, AbsenceProof::ConfinedTransfer))
                .collect(),
            residual: AreaLoss {
                missing: Vec::new(),
                zero_windings_only: true,
            },
        }
    }

    fn record_missing(&mut self, id: usize, zero: bool, confined: &impl Fn(usize) -> bool) {
        if zero && confined(id) {
            self.absent.push((id, AbsenceProof::ConfinedZeroChain));
        } else {
            self.residual.missing.push(id);
            self.residual.zero_windings_only &= zero;
        }
    }

    /// Preserve existing settlement authority. Confinement alone cannot
    /// retire a member. In a mixed generic loss, keep the zero-chain pieces
    /// in the loss group so readmission still checks their stability. A
    /// transferred absence is already settled within the proof layout; it
    /// can have a nonzero exterior collar and supplies no retirement evidence.
    pub(super) fn settlement_loss(&self) -> Option<AreaLoss> {
        if self.residual.missing.is_empty() {
            return None;
        }
        let mut missing = self
            .missing()
            .filter_map(|(id, proof)| (proof != Some(AbsenceProof::ConfinedTransfer)).then_some(id))
            .collect::<Vec<_>>();
        missing.sort_unstable();
        Some(AreaLoss {
            missing,
            zero_windings_only: self.residual.zero_windings_only,
        })
    }

    fn missing(&self) -> impl Iterator<Item = (usize, Option<AbsenceProof>)> + '_ {
        self.absent
            .iter()
            .map(|&(id, why)| (id, Some(why)))
            .chain(self.residual.missing.iter().map(|&id| (id, None)))
    }

    pub(super) fn misses(&self, id: usize) -> bool {
        self.absent.binary_search_by_key(&id, |&(id, _)| id).is_ok()
            || self.residual.missing.binary_search(&id).is_ok()
    }

    /// Whether any original label outside the authorized sorted set lacks an
    /// occupied witness, including absences settled only within a proof layout.
    pub(super) fn has_missing_outside(&self, allowed: &[usize]) -> bool {
        self.missing()
            .any(|(id, _)| allowed.binary_search(&id).is_err())
    }

    pub(super) const fn has_missing(&self) -> bool {
        !self.absent.is_empty() || !self.residual.missing.is_empty()
    }

    fn at_least_as_much_support_as(&self, other: &Self) -> bool {
        self.missing().all(|(id, _)| other.misses(id))
    }

    #[cfg(test)]
    pub(super) fn assert_exceptions(&self, absent: &[usize], residual: &[usize]) {
        assert_eq!(
            self.absent.iter().map(|&(id, _)| id).collect::<Vec<_>>(),
            absent
        );
        assert_eq!(self.residual.missing, residual);
    }
}

/// Support evidence for one native drawing and exact clock assignment.
/// An open frontier is not a proof that its represented layouts are exhaustive.
#[derive(Debug, Default)]
pub(super) enum LayoutSupport {
    #[default]
    NoWitness,
    Open(Vec<PieceSupport>),
    Ceiling(PieceSupport),
}

impl LayoutSupport {
    pub(super) fn record(
        &mut self,
        report: PieceSupport,
        mut cannot_support: impl FnMut(usize) -> bool,
    ) {
        if matches!(self, Self::Ceiling(_)) {
            return;
        }
        if report.missing().all(|(id, _)| cannot_support(id)) {
            *self = Self::Ceiling(report);
            return;
        }
        match self {
            Self::NoWitness => *self = Self::Open(vec![report]),
            Self::Open(frontier) => {
                if !frontier
                    .iter()
                    .any(|old| old.at_least_as_much_support_as(&report))
                {
                    frontier.retain(|old| !report.at_least_as_much_support_as(old));
                    frontier.push(report);
                }
            },
            Self::Ceiling(_) => unreachable!(),
        }
    }
}

/// Exact transfer validation bypasses the generic private-face test only
/// for these members. Its independently absent labels still have to report.
#[derive(Default)]
pub(super) struct TransferSupport {
    pub(super) members: BTreeSet<usize>,
    pub(super) absent: Vec<usize>,
}

/// Strongest observed open-face support for one original piece.
#[derive(Clone, Copy, Default)]
enum FaceWitness {
    /// No independently labelled incident face carries the piece.
    #[default]
    Missing,
    /// One or more faces carry the piece, but all also carry another piece.
    Shared,
    /// At least one face carries only this piece of its member.
    Private,
}

/// Iterate original member IDs in piece order; the cursor is cloned for the
/// first witness pass, not collected into a second member column.
/// Each span's coefficient follows its canonical forward dart; a source piece
/// boundary is authored with occupied interior on the left. `contains` is the
/// independent native member label carried onto these same proof cells.
/// `verify` either rejects the chain or returns members whose pieces were all
/// settled by a stronger certificate on the transported winding. `shared_only`
/// sees balanced windings and the predicate for labels with occupied support
/// but no private open witness;
/// invalid transport and failed transfer validation do not call it.
pub(super) fn classify<Members: ExactSizeIterator<Item = usize> + Clone>(
    cells: &impl CellTopology,
    piece_members: Members,
    labels: usize,
    uses: impl Fn(usize) -> Vec<(usize, i64)>,
    contains: impl Fn(&RingWindings, usize, u32) -> bool,
    verify: impl FnOnce(&RingWindings) -> Option<TransferSupport>,
    confined: impl Fn(usize) -> bool,
    shared_only: impl FnOnce(&RingWindings, &dyn Fn(usize) -> bool),
) -> Result<Option<PieceSupport>> {
    let mut balance = BTreeMap::<(u32, usize), i64>::new();
    let mut deltas = Vec::with_capacity(cells.span_count());
    for span in 0..cells.span_count() {
        let [a, b] = cells.span_nodes(span);
        let row = uses(span);
        for &(piece, value) in &row {
            for (node, delta) in [(a, value), (b, value.wrapping_neg())] {
                let count = balance.entry((node, piece)).or_default();
                *count = count.wrapping_add(delta);
            }
        }
        deltas.push(row);
    }
    // A planar integral directed cycle determines a face chain with exterior
    // zero. Testing conservation on the exact noded vertices prevents one
    // particular traversal of the dual from hiding unbalanced sector joins.
    if balance.values().any(|value| *value != 0) {
        return Ok(None);
    }
    drop(balance);
    let arcs = FaceDual::from_topology(cells);
    let winds = RingWindings::transport(
        0,
        &arcs,
        std::iter::repeat_n(0, labels),
        |span, multiplier, state| {
            #[expect(
                clippy::indexing_slicing,
                reason = "the dual uses the topology's span IDs and deltas were appended in span order"
            )]
            let row = &deltas[span];
            for &(piece, value) in row {
                state.add(piece, value.wrapping_mul(multiplier));
            }
            Ok::<_, crate::error::Error>(())
        },
    )?;
    let Some(transferred) = verify(&winds) else {
        return Ok(None);
    };
    let mut faces = BTreeMap::new();
    let mut witnesses = vec![FaceWitness::default(); piece_members.len()];
    for (id, (member, witness)) in piece_members.clone().zip(&mut witnesses).enumerate() {
        if transferred.members.contains(&member) {
            continue;
        }
        for face in winds.nonzero_faces(id) {
            if !contains(&winds, member, face) {
                continue;
            }
            *witness = FaceWitness::Shared;
            faces
                .entry((member, face))
                .and_modify(|owner| *owner = None)
                .or_insert(Some(id));
        }
    }
    for id in faces.into_values().flatten() {
        #[expect(
            clippy::indexing_slicing,
            reason = "unique face labels were issued while enumerating this witness column"
        )]
        let witness = &mut witnesses[id];
        *witness = FaceWitness::Private;
    }
    let mut report = PieceSupport::with_transfers(transferred.absent);
    for (id, (member, witness)) in piece_members.zip(&witnesses).enumerate() {
        if transferred.members.contains(&member) {
            continue;
        }
        match witness {
            FaceWitness::Private => {},
            FaceWitness::Shared => {
                #[expect(
                    clippy::indexing_slicing,
                    reason = "the shared-only probe accepts labels in the original piece roster"
                )]
                let is_shared = |id: usize| matches!(witnesses[id], FaceWitness::Shared);
                shared_only(&winds, &is_shared);
                return Ok(None);
            },
            FaceWitness::Missing => report.record_missing(id, !winds.has_nonzero(id), &confined),
        }
    }
    report.absent.sort_unstable_by_key(|&(id, _)| id);
    Ok(Some(report))
}

/// Per-source coefficient and retained private witness in a transfer proof.
struct TransferPiece {
    label: usize,
    confined: bool,
    witnessed: bool,
    coefficient: i64,
}

/// Aggregate of all nonzero piece coefficients at the current face.
#[derive(Default)]
struct TransferCurrent {
    sum: i128,
    count: usize,
    owner_xor: usize,
}

impl TransferCurrent {
    /// Replace one author's coefficient without losing other live contributors.
    fn replace(&mut self, owner: usize, before: i64, after: i64) {
        // Every term is i64 and there can be at most usize::MAX terms.
        // The widened difference and both mathematical sums fit in i128.
        let delta = i128::from(after).wrapping_sub(i128::from(before));
        self.sum = self.sum.wrapping_add(delta);
        match (before == 0, after == 0) {
            (true, false) => {
                self.count = self.count.wrapping_add(1);
                self.owner_xor ^= owner;
            },
            (false, true) => {
                self.count = self.count.wrapping_sub(1);
                self.owner_xor ^= owner;
            },
            (false, false) | (true, true) => {},
        }
    }

    /// XOR identifies the author only when exactly one coefficient survives.
    const fn sole_owner(&self) -> Option<usize> {
        if self.count == 1 {
            Some(self.owner_xor)
        } else {
            None
        }
    }
}

/// A split proof may assign a native occupied face to exactly one original
/// piece. Signed sums must match native occupation even outside the member,
/// where opposite label collars cancel. Since each labelled chain is closed,
/// equality of these face coefficients proves equality of their directed sum
/// on every noded span, including transfers opposed by a separator subspan.
/// A confined piece cannot use a collar to claim an interior, and every other
/// original piece must have a witness.
#[expect(
    clippy::indexing_slicing,
    reason = "change lanes are enumerated from this piece bank; the sole live ordinal is assembled only from those lanes"
)]
pub(super) fn certify_transferred_pieces(
    winds: &RingWindings,
    member: usize,
    pieces: impl Iterator<Item = (usize, bool)>,
) -> Option<Vec<usize>> {
    let mut pieces = pieces
        .map(|(label, confined)| TransferPiece {
            label,
            confined,
            witnessed: false,
            coefficient: 0,
        })
        .collect::<Vec<_>>();
    let piece_count = pieces.len();
    let mut changes = Vec::new();
    for (local, label) in pieces
        .iter()
        .map(|piece| piece.label)
        .chain([member])
        .enumerate()
    {
        changes.extend(
            winds
                .changes(label)
                .iter()
                .map(|change| (change.position, local, change.value)),
        );
    }
    changes.sort_unstable();
    let mut occupied = 0_i64;
    let mut current = TransferCurrent::default();
    for face in changes.chunk_by(|a, b| a.0 == b.0) {
        for &(_, local, value) in face {
            if local == piece_count {
                occupied = value;
            } else {
                let piece = &mut pieces[local];
                let before = std::mem::replace(&mut piece.coefficient, value);
                current.replace(local, before, value);
            }
        }
        if current.sum != i128::from(occupied) {
            return None;
        }
        if occupied != 0 {
            let piece = &mut pieces[current.sole_owner()?];
            // Conservation already fixes this owner's coefficient to occupied.
            if occupied != -1 || piece.confined {
                return None;
            }
            piece.witnessed = true;
        }
    }
    let mut absent = Vec::new();
    for piece in pieces {
        if !piece.witnessed {
            if !piece.confined {
                return None;
            }
            absent.push(piece.label);
        }
    }
    Some(absent)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn incomparable_layout_masks_stay_open_until_one_witness_attains_the_ceiling() {
        let report = |missing: &[usize]| {
            let mut report = PieceSupport::with_transfers(Vec::new());
            for &id in missing {
                report.record_missing(id, true, &|_| false);
            }
            report
        };
        let mut evidence = LayoutSupport::NoWitness;
        evidence.record(report(&[0, 2]), |id| id == 2);
        evidence.record(report(&[1, 2]), |id| id == 2);
        evidence.record(report(&[0, 1, 2]), |id| id == 2);
        let LayoutSupport::Open(witnesses) = &evidence else {
            panic!("not a ceiling")
        };
        assert_eq!(witnesses.len(), 2);
        witnesses[0].assert_exceptions(&[], &[0, 2]);
        witnesses[1].assert_exceptions(&[], &[1, 2]);
        evidence.record(report(&[2]), |id| id == 2);
        let LayoutSupport::Ceiling(witness) = evidence else {
            panic!("attained the ceiling")
        };
        witness.assert_exceptions(&[], &[2]);
    }

    #[test]
    fn aggregate_cancellation_does_not_authorize_a_misattributed_piece() {
        let arcs = FaceDual::from_span_faces(3, 2, |span| [(span + 1) as u32, span as u32]);
        let transport = |deltas: [[i64; 4]; 2]| {
            RingWindings::transport(0, &arcs, [0; 4], |span, direction, state| {
                for (ring, delta) in deltas[span].into_iter().enumerate() {
                    state.add(ring, direction * delta);
                }
                Ok::<_, std::convert::Infallible>(())
            })
            .unwrap()
        };
        let correct = transport([[1, 0, 0, 1], [-1, 1, 0, 0]]);
        let wrong = transport([[1, 0, 0, 1], [0, 1, -1, 0]]);
        for face in 0..3 {
            for windings in [&correct, &wrong] {
                assert_eq!(
                    (0..3).map(|piece| windings.value(piece, face)).sum::<i64>(),
                    windings.value(3, face)
                );
            }
        }
        let pieces = [(0, false), (1, false), (2, true)];
        assert_eq!(
            certify_transferred_pieces(&correct, 3, pieces.into_iter()),
            Some(vec![2])
        );
        assert_eq!(
            certify_transferred_pieces(&wrong, 3, pieces.into_iter()),
            None
        );
        assert_eq!(
            certify_transferred_pieces(&correct, 3, pieces.into_iter().rev()),
            Some(vec![2])
        );
        let swapped = [(0, false), (1, true), (2, false)];
        assert!(certify_transferred_pieces(&correct, 3, swapped.into_iter()).is_none());

        // A mixed loss needs the generic zero-chain ID in the existing
        // stability check, but never the transferred collar ID.
        let mut report = PieceSupport::with_transfers(vec![2]);
        report.record_missing(3, true, &|_| true);
        report.record_missing(4, true, &|_| false);
        report.assert_exceptions(&[2, 3], &[4]);
        let loss = report.settlement_loss().unwrap();
        assert_eq!(loss.missing, [3, 4]);
        assert!(loss.zero_windings_only);
    }
}
