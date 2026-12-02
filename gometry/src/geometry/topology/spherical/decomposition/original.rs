//! Fixed-plane cube refinement of already-settled original carriers.
//!
//! Cuts retain original support recipes and carrier-bound stations. Exact
//! identity, patch ordering and orientation use the original predicate owner;
//! the shared wall completion, chart cells and world stitching own topology.

use std::cmp::Ordering;
use std::collections::BTreeSet;
use std::sync::OnceLock;

use rstar::{AABB, RTreeObject};

use super::{
    AXES, AtlasAncestry, CUBE_CORNERS, CubeFace, CubeNodes, CubeSubdivision, CutNode, CutOrigin,
    Piece, PieceOrigin, complete_walls,
};
use crate::error::{ResourceError, Result};
use crate::geographic::cube_basis::CubeBasis;
use crate::geographic::spherical_angles::predicates::{
    Direction, OriginalDirection, Predicates, ProjectiveOrder,
};
use crate::geometry::graph::{RayAxis, RayPoints, RayPointsWithWork, shoot_left_with_work};
use crate::geometry::numerics::product::ExactSign;
use crate::geometry::segments::ordering::{try_dedup_by, try_sort_by_with_work};
use crate::geometry::sources::SourceCatalog;
use crate::geometry::topology::spherical::atoms::{AtomGeometry, NativeAtoms};
use crate::geometry::topology::spherical::cells::ChartCells;
use crate::geometry::topology::spherical::charge_lookup;
use crate::geometry::topology::spherical::graph::OriginalEvents;
use crate::geometry::topology::spherical::world::world_dart;
use crate::geometry::{GeometryErrorKind, XY};
use crate::work::{Unmetered, Work};

mod host_bindings;
mod node_images;
mod open_faces;

use host_bindings::{DartImages, HostBindings, PointHosts};
pub(in crate::geometry::topology::spherical) use node_images::{NodeImageSlots, NodeImages};

// Original subdivision nodes and pieces retain recipes and unit stations inline.
crate::heapless!(CutNode<OriginalCutRecipe, ()>, Piece<()>);

impl crate::HeapSize for CubeSubdivision<OriginalCutRecipe, ()> {
    fn heap_bytes(&self) -> usize {
        self.nodes
            .heap_bytes()
            .saturating_add(self.pieces.heap_bytes())
    }
}

impl crate::HeapSize for OriginalAtlas {
    fn heap_bytes(&self) -> usize {
        self.events
            .heap_bytes()
            .saturating_add(self.event_order.heap_bytes())
            .saturating_add(self.subdivision.heap_bytes())
            .saturating_add(self.atoms.heap_bytes())
            .saturating_add(self.charts.heap_bytes())
            .saturating_add(self.world.heap_bytes())
            .saturating_add(self.semantic.heap_bytes())
            .saturating_add(self.face_parents.heap_bytes())
            .saturating_add(self.ancestry.heap_bytes())
    }
}

#[cfg(test)]
mod tests;

/// The same cube subdivision with original geometry and non-rational stations.
pub(in crate::geometry::topology::spherical) type OriginalCube<'a> =
    CubeSubdivision<Direction<'a>, OriginalStation<'a>>;

/// Reference-free construction recipe in the borrowed original catalogue's
/// namespace. Retaining it transfers no field donor or interpolation clock.
#[derive(Clone, Copy, Debug)]
pub(in crate::geometry::topology::spherical) enum OriginalCutRecipe {
    /// Settled event in the unchanged semantic prefix; its owner retains its
    /// original endpoint, conditioning-half or source-crossing recipe.
    Semantic(u32),
    /// `(original edge start × original edge end) × plane`, negated when
    /// requested. `source` is an edge ordinal in the admitted `SourceCatalog`,
    /// not a fragment, semantic atom, generated endpoint or encoded ray.
    FixedPlane {
        source: usize,
        plane: [f64; 3],
        negative: bool,
    },
    /// Fixed homogeneous direction of a cube corner or a certified pole.
    /// Any carrier ancestry is retained separately in the cut origin.
    Constant([f64; 3]),
}

impl OriginalCutRecipe {
    /// Evaluate with the event arena that issued this recipe.
    fn direction(self, events: &OriginalEvents) -> Direction<'_> {
        match self {
            Self::Semantic(event) => events.direction(event),
            Self::FixedPlane {
                source,
                plane,
                negative,
            } => Direction::FixedPlaneCut {
                support: events.edge_support(source),
                plane,
                negative,
            },
            Self::Constant(direction) => Direction::Native(direction),
        }
    }
}

/// Retained geometry of the sewn atlas. Only this owner pairs the cut recipes
/// with their event arena; callers borrow directions without storing a borrow.
pub(in crate::geometry::topology::spherical) struct OriginalAtlas {
    events: OriginalEvents,
    /// Strict-order certificates in the exact semantic event order. Lazily
    /// prepared for point groups; singleton-only consumers pay no table cost.
    event_order: OnceLock<Box<[Option<ProjectiveOrder>]>>,
    // The retained port IDs and direction recipes are the locations. No
    // separate parameter column is needed to express their carrier ancestry.
    subdivision: CubeSubdivision<OriginalCutRecipe, ()>,
    pub(super) atoms: NativeAtoms,
    pub(super) charts: Vec<ChartCells>,
    pub(super) world: super::super::world::WorldCells,
    /// Semantic quotient of the sewn computational world.
    pub(in crate::geometry::topology::spherical) semantic: super::super::world::WorldCells,
    /// Semantic face behind each computational face.
    pub(super) face_parents: Vec<u32>,
    ancestry: AtlasAncestry,
}

/// One original directed face incidence and its current native image.
#[derive(Clone, Copy)]
pub(in crate::geometry::topology::spherical) struct HostSide {
    pub original: usize,
    pub drawn: usize,
}

/// Evidence for nominating an edit, never permission to change occupancy.
pub(in crate::geometry::topology::spherical) enum HostDisagreement {
    /// Two original span occurrences contradict the face correspondence.
    Spans([HostSide; 2]),
    /// Current routed children separating the two corresponding hosts and
    /// reversing the isolated root's side relative to their original atom.
    Point {
        root: u32,
        face: u32,
        node: u32,
        links: Vec<(usize, HostSide)>,
    },
}

/// Outcome of comparing the two complete host embeddings.
pub(in crate::geometry::topology::spherical) enum HostReview {
    /// The proposed drawing retains every required face and isolated root.
    Preserved,
    /// No authorized correspondence was established and no edit is nominated.
    Unresolved,
    /// A witnessed disagreement may nominate a source-backed route edit.
    Disagreement(HostDisagreement),
}

/// Source-to-native incidence and the authorized exceptions for one review.
pub(in crate::geometry::topology::spherical) struct HostTransport<'a> {
    /// Native image of each original event, in original event order.
    pub nodes: &'a NodeImages,
    /// Original spans already proved to contract in this drawing.
    pub contracted: &'a BTreeSet<[u32; 2]>,
    /// Closed-sector retirement and the point hosts it accounts for.
    pub sectors: &'a SectorRetirement,
    /// Original spans whose two opposite native passes form a fold.
    pub folded: &'a BTreeSet<[u32; 2]>,
    /// Fold stations with original attachment ownership and direction.
    pub anchored_folds: &'a std::collections::BTreeMap<[u32; 2], (u32, bool)>,
    /// Extra native nodes in each original span's directed word order.
    pub refined: &'a std::collections::BTreeMap<[u32; 2], Vec<u32>>,
    /// Proved placement of an isolated root on a native departure or fold.
    pub attachments: &'a std::collections::BTreeMap<u32, AttachmentHost>,
    /// Native child spans and all original parents that share their complete use.
    pub shared_children: &'a std::collections::BTreeMap<[u32; 2], BTreeSet<[u32; 2]>>,
    /// Original wire whose host is carried by a forced rim.
    pub boundary_wire: Option<[u32; 2]>,
    /// The two original spans whose opposite gap sides close on the drawing.
    pub sewn: Option<[[u32; 2]; 2]>,
}

/// Original face incidence for a certified attachment of an isolated root.
pub(in crate::geometry::topology::spherical) enum AttachmentHost {
    /// The forced rim has distinct incident faces; the root keeps this side.
    Rim {
        face: u32,
        root: u32,
        departure: usize,
    },
    /// A named station on both passes (or the leaf) of a same-face fold.
    Fold { face: u32, ends: [u32; 2] },
    /// An induced line station stays in the one face incident to both darts.
    Line {
        face: u32,
        spans: BTreeSet<[u32; 2]>,
    },
}

impl AttachmentHost {
    pub(in crate::geometry::topology::spherical) const fn face(&self) -> u32 {
        match *self {
            Self::Rim { face, .. } | Self::Line { face, .. } | Self::Fold { face, .. } => face,
        }
    }
}

/// Original isolated point record group transported with its proved closed
/// sector. The anchor is an original boundary node, not a field donor.
pub(in crate::geometry::topology::spherical) struct ErasedSectorRoot {
    pub(in crate::geometry::topology::spherical) face: u32,
    pub(in crate::geometry::topology::spherical) anchor: u32,
}

/// An isolated original root whose surviving host must transport to the
/// left side of this original outgoing collar dart, at the compulsory node.
pub(in crate::geometry::topology::spherical) struct IncidentSectorRoot {
    pub(in crate::geometry::topology::spherical) face: u32,
    pub(in crate::geometry::topology::spherical) departure: usize,
}

/// Closed-sector loss and the individual original point hosts it discharges.
#[derive(Default)]
pub(in crate::geometry::topology::spherical) struct SectorRetirement {
    pub(in crate::geometry::topology::spherical) faces: std::collections::BTreeSet<u32>,
    pub(in crate::geometry::topology::spherical) roots:
        std::collections::BTreeMap<u32, ErasedSectorRoot>,
    pub(in crate::geometry::topology::spherical) incident_roots:
        std::collections::BTreeMap<u32, IncidentSectorRoot>,
}

/// Per-entry ordering work for one admitted word. Its bit length is bounded
/// by usize::BITS; a constant multiplier covers comparisons of paired words.
const fn owner_order_ticks(count: usize, words: usize) -> usize {
    (count.bit_width().wrapping_add(1) as usize).wrapping_mul(words)
}

/// Each child of a certified span carries precisely the same directed original
/// occurrences. Geometric overlap or an equal net winding is not field authority.
fn same_directed_owners(
    before: &OriginalEvents,
    a: &super::super::atoms::Atom,
    a_ends: [u32; 2],
    after: &OriginalEvents,
    b: &super::super::atoms::Atom,
    b_ends: [u32; 2],
    peer: Option<(&super::super::atoms::Atom, [u32; 2])>,
    work: &mut impl Work,
) -> Result<bool> {
    use super::super::graph::SourceFragment;
    let [a_uses, b_uses] = [before.atoms().occurrences(a), after.atoms().occurrences(b)];
    let peer_uses = peer.map_or(&[][..], |(atom, _)| before.atoms().occurrences(atom));
    if b_uses.len().checked_sub(a_uses.len()) != Some(peer_uses.len()) {
        return Ok(false);
    }
    let key = |events: &OriginalEvents, id: u32, ends| {
        let (occurrence, word) = events.occurrence_with_word(id);
        let SourceFragment::Edge { source, .. } = word.source() else {
            return None;
        };
        Some((source, occurrence.endpoints == ends))
    };
    if let ([a], [b]) = (a_uses, b_uses) {
        work.charge_into_error(1)?;
        return Ok(key(before, *a, a_ends) == key(after, *b, b_ends));
    }
    work.charge_product_into_error(b_uses.len(), owner_order_ticks(b_uses.len(), 2))?;
    let mut a_owners = Vec::with_capacity(b_uses.len());
    a_owners.extend(a_uses.iter().map(|&id| key(before, id, a_ends)));
    if let Some((_, ends)) = peer {
        a_owners.extend(peer_uses.iter().map(|&id| key(before, id, ends)));
    }
    let mut b_owners = b_uses
        .iter()
        .map(|&id| key(after, id, b_ends))
        .collect::<Vec<_>>();
    a_owners.sort_unstable();
    b_owners.sort_unstable();
    Ok(a_owners == b_owners)
}

/// Collect original edge uses oriented relative to a native child key.
fn append_directed_uses(
    events: &OriginalEvents,
    atom: &super::super::atoms::Atom,
    ends: [u32; 2],
    reversed: bool,
    uses: &mut Vec<(usize, bool)>,
    work: &mut impl Work,
) -> Result<()> {
    use super::super::graph::SourceFragment;
    for &id in events.atoms().occurrences(atom) {
        work.charge_into_error(1)?;
        let (occurrence, word) = events.occurrence_with_word(id);
        let SourceFragment::Edge { source, .. } = word.source() else {
            unreachable!("span occurrence must be an edge");
        };
        uses.push((source, (occurrence.endpoints == ends) ^ reversed));
    }
    Ok(())
}

/// A folded geometric span carries one outward and one return use of
/// every original owner. Host and rotation are checked independently.
fn folded_directed_owner(
    before: &OriginalEvents,
    original: &super::super::atoms::Atom,
    drawn: &OriginalEvents,
    folded: &super::super::atoms::Atom,
    ends: [u32; 2],
    work: &mut impl Work,
) -> Result<bool> {
    use std::collections::BTreeMap;

    use super::super::graph::{SourceFragment, SourceSection};
    let owners = before.atoms().occurrences(original);
    let uses = drawn.atoms().occurrences(folded);
    if owners.len().checked_mul(2) != Some(uses.len()) {
        return Ok(false);
    }
    let whole_source = |fragment| match fragment {
        SourceFragment::Edge {
            source,
            section: SourceSection::Whole,
        } => Some(source),
        SourceFragment::Edge { .. } | SourceFragment::Point { .. } => None,
    };
    let [start, end] = ends;
    let reverse = [end, start];
    if let ([owner], [first, last]) = (owners, uses) {
        work.charge_into_error(3)?;
        let (_, word) = before.occurrence_with_word(*owner);
        let Some(owner) = whole_source(word.source()) else {
            return Ok(false);
        };
        let (a, a_word) = drawn.occurrence_with_word(*first);
        if whole_source(a_word.source()) != Some(owner) {
            return Ok(false);
        }
        let (b, b_word) = drawn.occurrence_with_word(*last);
        return Ok(whole_source(b_word.source()) == Some(owner)
            && ([a.endpoints, b.endpoints] == [ends, reverse]
                || [a.endpoints, b.endpoints] == [reverse, ends]));
    }
    work.charge_product_into_error(owners.len(), owner_order_ticks(owners.len(), 3))?;
    let mut remaining = BTreeMap::new();
    for &owner in owners {
        let (_, word) = before.occurrence_with_word(owner);
        let Some(owner) = whole_source(word.source()) else {
            return Ok(false);
        };
        if remaining.insert(owner, [true; 2]).is_some() {
            return Ok(false);
        }
    }
    for &id in uses {
        let (occurrence, word) = drawn.occurrence_with_word(id);
        let Some(owner) = whole_source(word.source()) else {
            return Ok(false);
        };
        let Some(directions) = remaining.get_mut(&owner) else {
            return Ok(false);
        };
        let [forward, backward] = directions;
        let available = if occurrence.endpoints == ends {
            forward
        } else if occurrence.endpoints == reverse {
            backward
        } else {
            return Ok(false);
        };
        if !std::mem::replace(available, false) {
            return Ok(false);
        }
    }
    // No repeated or foreign directed use and exactly twice as many uses.
    Ok(true)
}

impl OriginalAtlas {
    /// Lend retained computational incidence and its semantic/chart side ancestry.
    pub(in crate::geometry::topology::spherical) fn computation(
        &self,
    ) -> super::ComputationalView<'_> {
        super::ComputationalView {
            atoms: &self.atoms,
            world: &self.world,
            face_parents: &self.face_parents,
            face_charts: &self.ancestry.face_charts,
            semantic_pieces: &self.ancestry.semantic_pieces,
            node_count: self.subdivision.nodes.len(),
            south: self.subdivision.south_chart(),
        }
    }

    pub(in crate::geometry::topology::spherical) const fn patch_axes(
        &self,
        chart: usize,
    ) -> CubeBasis {
        self.face(chart).axes
    }

    /// Local embeddings paired with their computational face ranges.
    pub(in crate::geometry::topology::spherical) fn patches(
        &self,
    ) -> impl Iterator<Item = (&ChartCells, &[u32])> {
        self.charts
            .iter()
            .zip(self.world.chart_faces.iter().map(Vec::as_slice))
    }

    /// Semantic region of a computational face.
    pub(in crate::geometry::topology::spherical) fn semantic_face(&self, face: u32) -> u32 {
        super::semantic_parent(&self.face_parents, face)
    }

    /// Semantic traversal corresponding to a directed local chart edge.
    /// The returned dart follows `ends`, even when the chart edge is a wall.
    /// A wall without an original carrier has no semantic traversal.
    pub(in crate::geometry::topology::spherical) fn chart_carrier(
        &self,
        atom: u32,
        ends: [u32; 2],
    ) -> Option<(u32, [u32; 2])> {
        let (span, even_ends @ [first, last]) = self.carrier_piece(atom)?;
        let reverse = ends != even_ends;
        debug_assert!(!reverse || ends == [last, first]);
        let dart = u32::try_from(world_dart(span, reverse)).expect("admitted semantic dart");
        Some((dart, even_ends))
    }

    /// Use the kept atom bank for this atlas's semantic span, never a chart atom.
    fn semantic_atom(&self, span: usize) -> &super::super::atoms::Atom {
        self.semantic.span_atom(self.events.atoms(), span)
    }

    /// Resolve an already ordered undirected original-event pair. The caller
    /// owns the lookup charge and any direction restored from its input order.
    #[expect(
        clippy::indexing_slicing,
        reason = "the semantic graph retains sorted span atoms from this original bank"
    )]
    fn semantic_span_at(&self, ends: [u32; 2]) -> Option<usize> {
        let atoms = self.events.atoms().atoms();
        self.semantic
            .span_atoms()
            .binary_search_by_key(&ends, |&atom| {
                let AtomGeometry::Span(nodes) = atoms[atom as usize].geometry else {
                    unreachable!("semantic span atom");
                };
                nodes
            })
            .ok()
    }

    /// Locate the original atom whose two sides are one face. A shared
    /// atom can be refined only with all of its original directed uses.
    pub(in crate::geometry::topology::spherical) fn line_attachment_face(
        &self,
        mut ends: [u32; 2],
        work: &mut impl Work,
    ) -> Result<Option<u32>> {
        ends.sort_unstable();
        charge_lookup(self.semantic.span_atoms().len(), work)?;
        let Some(span) = self.semantic_span_at(ends) else {
            return Ok(None);
        };
        let [a, b] = self.semantic.directed_faces(world_dart(span, false));
        Ok((a == b).then_some(a))
    }

    /// Locate the dart in the supplied original event order. Atom keys are
    /// undirected; the low lane bit restores the actual directed side.
    pub(in crate::geometry::topology::spherical) fn directed_span(
        &self,
        [first, last]: [u32; 2],
        work: &mut impl Work,
    ) -> Result<Option<usize>> {
        if first == last {
            return Ok(None);
        }
        charge_lookup(self.semantic.span_atoms().len(), work)?;
        let key = [first.min(last), first.max(last)];
        Ok(self
            .semantic_span_at(key)
            .map(|span| world_dart(span, first > last)))
    }

    /// Compare native semantic embeddings using the named, certified contractions and subdivisions.
    /// Refinements list native interior node IDs in increasing original-end
    /// order, with source interval and ownership already checked by the caller.
    /// Attachments name refined drawn nodes with independently certified
    /// original point hosts and their original span.
    /// Both sides of each named chain must retain the same global faces,
    /// including walks belonging to different connected components. Isolated
    /// point hosts then use this face map, not a row-membership signature.
    pub(in crate::geometry::topology::spherical) fn review_hosts(
        &self,
        drawn: &Self,
        transport: &HostTransport<'_>,
        work: &mut impl Work,
    ) -> Result<HostReview> {
        let &HostTransport {
            nodes,
            contracted,
            sectors,
            folded,
            anchored_folds,
            refined,
            attachments,
            shared_children,
            boundary_wire,
            sewn,
        } = transport;
        let a = &self.semantic;
        let b = &drawn.semantic;
        let mut erased_faces = sectors.faces.clone();
        let mut flattened = std::collections::BTreeSet::new();
        if !shared_children.is_empty() {
            // A strip can retire only if every noncontracted directed
            // boundary child has its opposite on that same original face.
            // Original span identity is checked again below against native uses.
            let mut faces = std::collections::BTreeMap::<
                u32,
                Option<std::collections::BTreeMap<[u32; 2], [u8; 2]>>,
            >::new();
            for (span, pair) in a.span_darts().iter().enumerate() {
                work.charge_into_error(1)?;
                let parent = a.span_nodes(self.events.atoms(), span);
                for (side, dart) in pair.iter().enumerate() {
                    let face = dart.face;
                    charge_lookup(faces.len(), work)?;
                    let Some(word) = faces
                        .entry(face)
                        .or_insert_with(|| Some(std::collections::BTreeMap::new()))
                    else {
                        continue;
                    };
                    charge_lookup(
                        contracted
                            .len()
                            .checked_add(refined.len())
                            .ok_or(ResourceError::SizeOverflow)?,
                        work,
                    )?;
                    if contracted.contains(&parent) {
                        continue;
                    }
                    let inner = refined.get(&parent).map_or_default(Vec::as_slice);
                    let [mut prev, last] = parent.map(|id| nodes.image(id));
                    let mut complete = true;
                    for next in inner.iter().copied().chain([last]) {
                        let child = [prev.min(next), prev.max(next)];
                        charge_lookup(shared_children.len(), work)?;
                        let Some(parents) = shared_children.get(&child) else {
                            complete = false;
                            break;
                        };
                        charge_lookup(parents.len(), work)?;
                        if prev == next || !parents.contains(&parent) {
                            complete = false;
                            break;
                        }
                        charge_lookup(word.len(), work)?;
                        let [forward, backward] = word.entry(child).or_default();
                        let count = if (prev > next) ^ (side != 0) {
                            backward
                        } else {
                            forward
                        };
                        // Only exactly one occurrence on each side proves retirement.
                        *count = count.saturating_add(1);
                        prev = next;
                    }
                    if !complete {
                        faces.insert(face, None);
                    }
                }
            }
            for (face, word) in faces {
                let Some(word) = word else {
                    continue;
                };
                work.charge_product_into_error(word.len(), 1)?;
                if !word.is_empty() && word.values().all(|&count| count == [1, 1]) {
                    charge_lookup(
                        flattened
                            .len()
                            .checked_add(erased_faces.len())
                            .ok_or(ResourceError::SizeOverflow)?,
                        work,
                    )?;
                    flattened.insert(face);
                    erased_faces.insert(face);
                }
            }
            for host in &a.point_hosts {
                charge_lookup(flattened.len(), work)?;
                if flattened.contains(&host.face) {
                    return Ok(HostReview::Unresolved);
                }
            }
        }

        // The two original spans remain separate. Only their opposing
        // gap-side incidences are eliminated in the native correspondence.
        let gap = if let Some([first, second]) = sewn {
            let (Some(x), Some(y)) = (
                self.directed_span(first, work)?,
                self.directed_span(second, work)?,
            ) else {
                return Ok(HostReview::Unresolved);
            };
            if x / 2 == y / 2 || first.map(|n| nodes.image(n)) != second.map(|n| nodes.image(n)) {
                return Ok(HostReview::Unresolved);
            }
            let [x_face, x_twin] = a.directed_faces(x);
            let [y_face, y_twin] = a.directed_faces(y);
            if x_face == x_twin || y_face == y_twin {
                return Ok(HostReview::Unresolved);
            }
            match (x_face == y_twin, x_twin == y_face) {
                (true, false) => Some([x, y ^ 1]),
                (false, true) => Some([x ^ 1, y]),
                _ => return Ok(HostReview::Unresolved),
            }
        } else {
            None
        };

        if a.face_count().checked_sub(erased_faces.len()) != Some(b.face_count())
            || shared_children.is_empty()
                && refined.is_empty()
                && anchored_folds.is_empty()
                && a.span_atoms()
                    .len()
                    .checked_sub(contracted.len())
                    .and_then(|n| n.checked_sub(usize::from(gap.is_some())))
                    != Some(b.span_atoms().len())
            || a.point_hosts
                .len()
                .checked_sub(attachments.len())
                .and_then(|n| n.checked_sub(sectors.roots.len()))
                .and_then(|n| n.checked_sub(sectors.incident_roots.len()))
                != Some(b.point_hosts.len())
        {
            return Ok(HostReview::Unresolved);
        }
        work.charge_product_into_error(a.face_count(), 2)?;
        work.charge_product_into_error(a.darts().len(), 1)?;
        let mut host_bindings = HostBindings::new(a, b);
        let mut darts = DartImages::new(a);
        let steps = b.span_atoms().len().bit_width().wrapping_add(1);
        let mut mapped = Vec::new();
        if !shared_children.is_empty()
            || gap.is_some()
            || !contracted.is_empty()
            || !refined.is_empty()
            || !anchored_folds.is_empty()
        {
            work.charge_product_into_error(b.span_atoms().len(), 1)?;
            mapped.resize(b.span_atoms().len(), false);
        }
        let mut drawn_folds = Vec::new();
        if !folded.is_empty() || !anchored_folds.is_empty() {
            work.charge_product_into_error(b.span_atoms().len(), 1)?;
            drawn_folds.resize(b.span_atoms().len(), false);
        }
        let mut refinements_seen = 0_usize;
        let mut incident_attachments = 0_usize;
        let mut shared_uses = std::collections::BTreeMap::<usize, Vec<(usize, bool)>>::new();
        let mut shared_parents =
            std::collections::BTreeMap::<[u32; 2], std::collections::BTreeSet<[u32; 2]>>::new();
        // Only separating parents of a certified common child need a local
        // child walk. Ordinary darts retain their contiguous route image.
        let mut child_parents = std::collections::BTreeSet::new();
        let mut child_walks = Vec::new();
        let mut child_gaps =
            std::collections::BTreeMap::<usize, [Option<(usize, usize)>; 2]>::new();
        if !shared_children.is_empty() {
            for parents in shared_children.values() {
                for &parent in parents {
                    charge_lookup(child_parents.len(), work)?;
                    child_parents.insert(parent);
                }
            }
        }
        for (span, pair) in a.span_darts().iter().enumerate() {
            work.charge_into_error(1)?;
            let faces @ [forward_face, reverse_face] = pair.each_ref().map(|dart| dart.face);
            let original = a.span_nodes(self.events.atoms(), span);
            let seam = gap.and_then(|[first, second]| {
                if first / 2 == span {
                    Some((first, second))
                } else if second / 2 == span {
                    Some((second, first))
                } else {
                    None
                }
            });
            let mut key = original;
            key.sort_unstable();
            let absorbed_wire = boundary_wire == Some(key);
            if absorbed_wire && forward_face != reverse_face {
                return Ok(HostReview::Unresolved);
            }

            let [mut first_node, mut last_node] = original.map(|id| nodes.image(id));
            let anchor = if anchored_folds.is_empty() {
                None
            } else {
                charge_lookup(anchored_folds.len(), work)?;
                anchored_folds.get(&key).copied()
            };
            let mut fold = anchor.is_some();
            let mut fold_inner = None;
            if let Some((tip, _)) = anchor {
                if first_node == last_node || forward_face != reverse_face {
                    return Ok(HostReview::Unresolved);
                }
                let [original_first, _] = original;
                if original_first == tip {
                    std::mem::swap(&mut first_node, &mut last_node);
                }
            } else if first_node == last_node {
                charge_lookup(contracted.len(), work)?;
                if contracted.contains(&key) {
                    let atom = self.semantic_atom(span);
                    if self.events.atoms().occurrences(atom).len() != 1 {
                        return Ok(HostReview::Unresolved);
                    }
                    darts.append([None, None]);
                    continue;
                }
                charge_lookup(folded.len(), work)?;
                if !folded.contains(&key) || forward_face != reverse_face {
                    return Ok(HostReview::Unresolved);
                }
                charge_lookup(refined.len(), work)?;
                let Some(word) = refined.get(&key) else {
                    return Ok(HostReview::Unresolved);
                };
                let half = word.len() / 2;
                if word.len() % 2 == 0 {
                    return Ok(HostReview::Unresolved);
                }
                work.charge_product_into_error(half, 1)?;
                let (outward, [tip, returning @ ..]) = word.split_at(half) else {
                    unreachable!("an odd word has a middle tip");
                };
                if !outward.iter().eq(returning.iter().rev()) {
                    return Ok(HostReview::Unresolved);
                }
                let tip = *tip;
                fold_inner = Some(outward);
                if tip == first_node {
                    return Ok(HostReview::Unresolved);
                }
                if let Some(host) = attachments.get(&tip) {
                    if !matches!(host, AttachmentHost::Fold { face, ends } if *ends == key && *face == forward_face)
                    {
                        return Ok(HostReview::Unresolved);
                    }
                    incident_attachments = incident_attachments
                        .checked_add(1)
                        .ok_or(ResourceError::SizeOverflow)?;
                }
                last_node = tip;
                fold = true;
                refinements_seen = refinements_seen.wrapping_add(1);
            }
            let inner = if let Some(inner) = fold_inner {
                inner
            } else if fold || refined.is_empty() {
                &[][..]
            } else {
                charge_lookup(refined.len(), work)?;
                refined.get(&key).map_or(&[][..], |inner| {
                    // Every child must carry the complete directed owner multiset.
                    refinements_seen = refinements_seen.wrapping_add(1);
                    inner.as_slice()
                })
            };
            let local_walk = if child_parents.is_empty()
                || forward_face == reverse_face
                || !flattened.is_empty()
            {
                false
            } else {
                charge_lookup(child_parents.len(), work)?;
                child_parents.contains(&key)
            };
            let mut children = Vec::new();
            let mut path: Option<(usize, usize)> = None;
            if !attachments.is_empty() {
                for node in inner {
                    charge_lookup(attachments.len(), work)?;
                    if let Some(host) = attachments.get(node) {
                        let atom = self.semantic_atom(span);
                        let covers_host = match host {
                            AttachmentHost::Fold { face, ends } => {
                                fold_inner.is_some() && *ends == key && faces == [*face; 2]
                            },
                            AttachmentHost::Rim {
                                face, departure, ..
                            } => {
                                departure / 2 == span
                                    && forward_face != reverse_face
                                    && (if departure % 2 == 0 {
                                        forward_face
                                    } else {
                                        reverse_face
                                    }) == *face
                                    && self.events.atoms().occurrences(atom).len() == 1
                            },
                            AttachmentHost::Line { face, spans } => {
                                charge_lookup(spans.len(), work)?;
                                faces == [*face; 2] && spans.contains(&key)
                            },
                        };
                        if !covers_host {
                            return Ok(HostReview::Unresolved);
                        }
                        incident_attachments = incident_attachments
                            .checked_add(1)
                            .ok_or(ResourceError::SizeOverflow)?;
                    }
                }
            }
            let mut previous = first_node;
            let mut interior = inner.iter().copied();
            let forward_order = fold || original == key;
            for step in 0..=inner.len() {
                work.charge_into_error(u64::from(steps))?;
                let next = if forward_order {
                    interior.next()
                } else {
                    interior.next_back()
                }
                .unwrap_or(last_node);
                let mut ordered = [previous, next];
                ordered.sort_unstable();
                let Some(target) = drawn.semantic_span_at(ordered) else {
                    return Ok(HostReview::Unresolved);
                };
                let parents = if shared_children.is_empty() {
                    None
                } else {
                    charge_lookup(shared_children.len(), work)?;
                    if let Some(parents) = shared_children.get(&ordered) {
                        charge_lookup(parents.len(), work)?;
                        if !parents.contains(&key) || fold || seam.is_some() {
                            return Ok(HostReview::Unresolved);
                        }
                        charge_lookup(shared_parents.len(), work)?;
                        let seen = shared_parents.entry(ordered).or_default();
                        charge_lookup(seen.len(), work)?;
                        if !seen.insert(key) {
                            return Ok(HostReview::Unresolved);
                        }
                        Some(parents)
                    } else {
                        None
                    }
                };
                let shared = parents.is_some();
                if absorbed_wire && !shared {
                    return Ok(HostReview::Unresolved);
                }
                if shared {
                    #[expect(
                        clippy::indexing_slicing,
                        reason = "a matched target span is issued by the drawing that sized these flags"
                    )]
                    let used = &mut mapped[target];
                    *used = true;
                }
                if !shared
                    && seam.is_none_or(|(dart, _)| Some(dart) == gap.map(|[first, _]| first))
                    && anchor.is_none_or(|(_, first)| first)
                    && let Some(used) = mapped.get_mut(target)
                    && std::mem::replace(used, true)
                {
                    return Ok(HostReview::Unresolved);
                }
                let original_atom = self.semantic_atom(span);
                let drawn_atom = drawn.semantic_atom(target);
                if shared {
                    charge_lookup(shared_uses.len(), work)?;
                    append_directed_uses(
                        &self.events,
                        original_atom,
                        original,
                        [previous, next] != ordered,
                        shared_uses.entry(target).or_default(),
                        work,
                    )?;
                } else if fold {
                    let [start, tip] = [previous, next];
                    if !folded_directed_owner(
                        &self.events,
                        original_atom,
                        &drawn.events,
                        drawn_atom,
                        [start, tip],
                        work,
                    )? {
                        return Ok(HostReview::Unresolved);
                    }
                } else if let Some((dart, peer)) = seam {
                    if !inner.is_empty() {
                        return Ok(HostReview::Unresolved);
                    }
                    let peer_atom = self.semantic_atom(peer / 2);
                    let mut peer_ends = a.span_nodes(self.events.atoms(), peer / 2);
                    if peer % 2 == dart % 2 {
                        peer_ends.reverse();
                    }
                    if !same_directed_owners(
                        &self.events,
                        original_atom,
                        original,
                        &drawn.events,
                        drawn_atom,
                        [previous, next],
                        Some((peer_atom, peer_ends)),
                        work,
                    )? {
                        return Ok(HostReview::Unresolved);
                    }
                } else if !same_directed_owners(
                    &self.events,
                    original_atom,
                    original,
                    &drawn.events,
                    drawn_atom,
                    [previous, next],
                    None,
                    work,
                )? {
                    return Ok(HostReview::Unresolved);
                }
                let reversed = [previous, next] != ordered;
                let to = world_dart(target, reversed);
                let child_gap = if local_walk && let Some(parents) = parents {
                    if parents.len() != 2 || fold || absorbed_wire || seam.is_some() {
                        return Ok(HostReview::Unresolved);
                    }
                    let Some(&peer_key) = parents.iter().find(|&&parent| parent != key) else {
                        return Ok(HostReview::Unresolved);
                    };
                    let Some(peer) = self.directed_span(peer_key, work)? else {
                        return Ok(HostReview::Unresolved);
                    };
                    let peer_faces = a.directed_faces(peer);
                    if peer_faces[0] == peer_faces[1] {
                        None
                    } else {
                        let sides = faces.map(|face| peer_faces.contains(&face));
                        let side = match sides {
                            [true, false] => 0,
                            [false, true] => 1,
                            _ => return Ok(HostReview::Unresolved),
                        };
                        charge_lookup(child_gaps.len(), work)?;
                        let ends = child_gaps.entry(target).or_default();
                        let [first, second] = ends;
                        let slot = if (to ^ side) & 1 == 0 { first } else { second };
                        if slot.replace((world_dart(span, side != 0), step)).is_some() {
                            return Ok(HostReview::Unresolved);
                        }
                        Some(side)
                    }
                } else {
                    None
                };
                if local_walk {
                    work.charge_into_error(1)?;
                    children.push((to, child_gap));
                }
                let [first, second] = b.span_departures(target);
                let [drawn_forward, drawn_reverse] = if reversed {
                    [second, first]
                } else {
                    [first, second]
                };
                if fold {
                    // Only the terminal junction is a leaf. All children
                    // still participate in support and face verification.
                    if step == inner.len() && drawn_forward.next as usize != to ^ 1 {
                        return Ok(HostReview::Unresolved);
                    }
                    #[expect(
                        clippy::indexing_slicing,
                        reason = "the folded target belongs to the admitted span column of this drawing"
                    )]
                    let seen = &mut drawn_folds[target];
                    *seen = true;
                }
                if let Some((_, last)) = path
                    && !local_walk
                {
                    let forward = b.dart_at(last).next as usize == to;
                    let backward = drawn_reverse.next as usize == (last ^ 1);
                    if let Some(AttachmentHost::Line { spans, .. }) = attachments.get(&previous)
                        && spans.len() > 1
                    {
                        // Each original span keeps its two departures in one
                        // contiguous block of the native fan. Interleaving
                        // blocks would turn a witnessed touch into a crossing.
                        if !(forward || backward)
                            || spans.len().checked_mul(2) != Some(b.incident_darts(previous).len())
                        {
                            return Ok(HostReview::Unresolved);
                        }
                    } else if !(forward && backward) {
                        return Ok(HostReview::Unresolved);
                    }
                }
                let first = path.map_or(to, |(first, _)| first);
                path = Some((first, to));
                for (side, (f, drawn)) in faces
                    .into_iter()
                    .zip([drawn_forward, drawn_reverse])
                    .enumerate()
                {
                    if absorbed_wire
                        || child_gap == Some(side)
                        || seam.is_some_and(|(dart, _)| dart == world_dart(span, side != 0))
                        || (shared && flattened.contains(&f))
                    {
                        continue;
                    }
                    let g = drawn.face;
                    let binding = HostSide {
                        original: world_dart(span, side != 0),
                        drawn: to ^ side,
                    };
                    if let Some(other) = host_bindings.bind(f, g, binding) {
                        return Ok(HostReview::Disagreement(HostDisagreement::Spans([
                            other, binding,
                        ])));
                    }
                }
                previous = next;
            }
            let mut directed = if fold || absorbed_wire {
                [None, None]
            } else {
                [path, path.map(|(first, last)| (last ^ 1, first ^ 1))]
            };
            if let Some((dart, _)) = seam {
                let [forward, reverse] = &mut directed;
                let retired = if dart % 2 == 0 { forward } else { reverse };
                *retired = None;
            }
            if !flattened.is_empty() {
                for (dart, face) in directed.iter_mut().zip(faces) {
                    charge_lookup(flattened.len(), work)?;
                    if flattened.contains(&face) {
                        *dart = None;
                    }
                }
            }
            if local_walk {
                child_walks.push((span, children));
            }
            darts.append(directed);
        }
        if shared_parents != *shared_children {
            return Ok(HostReview::Unresolved);
        }
        for (target, mut expected) in shared_uses {
            let atom = drawn.semantic_atom(target);
            let ordered = b.span_nodes(drawn.events.atoms(), target);
            let mut actual = Vec::new();
            append_directed_uses(&drawn.events, atom, ordered, false, &mut actual, work)?;
            for uses in [&mut expected, &mut actual] {
                work.charge_product_into_error(uses.len(), owner_order_ticks(uses.len(), 1))?;
                uses.sort_unstable();
            }
            if expected != actual {
                return Ok(HostReview::Unresolved);
            }
        }
        let mut expected_attachments = 0_usize;
        for host in attachments.values() {
            work.charge_into_error(1)?;
            let required = match host {
                AttachmentHost::Rim { .. } | AttachmentHost::Fold { .. } => 1,
                AttachmentHost::Line { spans, .. } => spans.len(),
            };
            expected_attachments = expected_attachments
                .checked_add(required)
                .ok_or(ResourceError::SizeOverflow)?;
        }
        if refinements_seen != refined.len() || incident_attachments != expected_attachments {
            return Ok(HostReview::Unresolved);
        }
        work.charge_product_into_error(mapped.len(), 1)?;
        if mapped.iter().any(|&present| !present) {
            return Ok(HostReview::Unresolved);
        }
        let mut child_ids = std::collections::BTreeMap::new();
        if child_gaps.is_empty() {
            // No sewn child: retain the same contiguous fan obligation.
            for (_, children) in child_walks {
                for &[(from, _), (to, _)] in children.array_windows() {
                    work.charge_into_error(1)?;
                    if b.dart_at(from).next as usize != to
                        || b.dart_at(to ^ 1).next as usize != from ^ 1
                    {
                        return Ok(HostReview::Unresolved);
                    }
                }
            }
        } else {
            if gap.is_some() || !drawn_folds.is_empty() || !attachments.is_empty() {
                return Ok(HostReview::Unresolved);
            }
            work.charge_product_into_error(a.darts().len(), 1)?;
            darts.begin_refinement();
            for (span, children) in child_walks {
                for (side, reverse) in [false, true].into_iter().enumerate() {
                    let parent = world_dart(span, reverse);
                    let after = darts.next(parent);
                    let mut id = parent;
                    let mut children = children.iter().copied().enumerate();
                    while let Some((step, (native, retired))) = if reverse {
                        children.next_back()
                    } else {
                        children.next()
                    } {
                        work.charge_into_error(1)?;
                        let last = children.len() == 0;
                        let image = if retired == Some(side) {
                            charge_lookup(child_ids.len(), work)?;
                            child_ids.insert((parent, step), id);
                            None
                        } else {
                            Some((native ^ side, native ^ side))
                        };
                        id = darts.child(id, image, after, last);
                    }
                }
            }
            // Swap the exits of the two removed opposite incidences. Their
            // shared native target proves both endpoint identifications.
            for gaps in child_gaps.into_values() {
                let [Some(left), Some(right)] = gaps else {
                    return Ok(HostReview::Unresolved);
                };
                work.charge_into_error(
                    u64::from(child_ids.len().bit_width())
                        .wrapping_mul(2)
                        .wrapping_add(1),
                )?;
                #[expect(
                    clippy::indexing_slicing,
                    reason = "child IDs were retained for both removed incidences of every gap"
                )]
                let [left, right] = [child_ids[&left], child_ids[&right]];
                darts.sew_exits(left, right);
            }
        }
        // Next verifies directed fan correspondence on the sewn graph;
        // the bijection above additionally verifies disconnected face hosts.
        for (departure, &to) in darts.images().iter().enumerate() {
            work.charge_into_error(1)?;
            let Some((_, last)) = to else {
                continue;
            };
            let mut next = darts.next(departure);
            // The original successor is a permutation. A cycle starting
            // at a surviving dart must eventually reach a surviving dart.
            let mut remaining = darts.images().len();
            let mut next_route = loop {
                if let Some(route) = darts.at(next) {
                    break route;
                }
                work.charge_into_error(1)?;
                if remaining == 0 {
                    return Ok(HostReview::Unresolved);
                }
                remaining = remaining.wrapping_sub(1);
                if let Some([x, y]) = gap {
                    next = if next == x {
                        y
                    } else if next == y {
                        x
                    } else {
                        next
                    };
                }
                next = darts.next(next);
            };
            let drawn_last = b.dart_at(last);
            let mut next_drawn = drawn_last.next as usize;
            while drawn_folds.get(next_drawn / 2) == Some(&true) {
                // A retained dart is already in this permutation cycle.
                work.charge_into_error(1)?;
                next_drawn = b.dart_at(next_drawn).next as usize;
            }
            // Two independently forced exterior slits can become one
            // native out-and-back. Consecutive original excursions through
            // that same certified one-child tail project to one visit.
            if !shared_children.is_empty() && next_drawn != (last ^ 1) {
                let tail = b.span_nodes(drawn.events.atoms(), last / 2);
                charge_lookup(shared_children.len(), work)?;
                if shared_children.contains_key(&tail) && {
                    let twin = b.dart_at(last ^ 1);
                    twin.next as usize == last && twin.face == drawn_last.face
                } {
                    while next_route == (last ^ 1, last ^ 1) {
                        work.charge_into_error(1)?;
                        if remaining == 0 {
                            return Ok(HostReview::Unresolved);
                        }
                        remaining = remaining.wrapping_sub(1);
                        // Only an original same-face slit can replay here.
                        // Refined separating parents reuse their first slot and
                        // append further slots without an XOR twin relation.
                        let Some(original) = a.darts().get(next) else {
                            break;
                        };
                        let twin = next ^ 1;
                        let back = darts.next(next);
                        if back != twin
                            || original.face != a.dart_at(twin).face
                            || darts.at(back) != Some((last, last))
                        {
                            break;
                        }
                        next = darts.next(back);
                        let Some(route) = darts.at(next) else {
                            return Ok(HostReview::Unresolved);
                        };
                        next_route = route;
                    }
                }
            }
            if next_route.0 != next_drawn {
                return Ok(HostReview::Unresolved);
            }
        }
        work.charge_product_into_error(host_bindings.images().len(), 1)?;
        // With no surviving separators on either side, the only semantic
        // face has a unique image without a dart to establish the binding.
        let unique_spanless_face =
            a.span_atoms().is_empty() && b.span_atoms().is_empty() && a.face_count() == 1;
        if !unique_spanless_face {
            for (face, mapped) in host_bindings.images().iter().enumerate() {
                if !erased_faces.is_empty() {
                    charge_lookup(erased_faces.len(), work)?;
                }
                if mapped.is_none() != erased_faces.contains(&(face as u32)) {
                    return Ok(HostReview::Unresolved);
                }
            }
        }
        let hosts = PointHosts::collect(drawn, work)?;
        // Each original point-host record can match at most one receipt.
        let mut matched_sector_roots = 0_usize;
        let mut matched_incident_roots = 0_usize;
        for host in &a.point_hosts {
            work.charge_into_error(1)?;
            let node = nodes.image(host.node);
            if !erased_faces.is_empty() {
                charge_lookup(
                    erased_faces
                        .len()
                        .checked_add(sectors.roots.len())
                        .ok_or(ResourceError::SizeOverflow)?,
                    work,
                )?;
                if erased_faces.contains(&host.face) {
                    let Some(receipt) = sectors.roots.get(&host.node) else {
                        return Ok(HostReview::Unresolved);
                    };
                    if receipt.face != host.face
                        || nodes.image(receipt.anchor) != node
                        || hosts.at(node).is_some()
                        || b.incident_darts(node).is_empty()
                    {
                        return Ok(HostReview::Unresolved);
                    }
                    matched_sector_roots = matched_sector_roots.wrapping_add(1);
                    continue;
                }
            }
            if !sectors.incident_roots.is_empty() {
                charge_lookup(sectors.incident_roots.len(), work)?;
                if let Some(receipt) = sectors.incident_roots.get(&host.node) {
                    // The existing dart correspondence owns the glued
                    // rotation and the surviving face bijection.
                    let (Some((first, _)), Some(face)) =
                        (darts.at(receipt.departure), host_bindings.image(host.face))
                    else {
                        return Ok(HostReview::Unresolved);
                    };
                    if receipt.face != host.face
                        || a.dart_at(receipt.departure).face != host.face
                        || b.dart_at(first).face != face
                        || hosts.at(node).is_some()
                        || b.departure_nodes(drawn.events.atoms(), first)[0] != node
                    {
                        return Ok(HostReview::Unresolved);
                    }
                    matched_incident_roots = matched_incident_roots.wrapping_add(1);
                    continue;
                }
            }
            if !attachments.is_empty() {
                charge_lookup(attachments.len(), work)?;
                if let Some(receipt) = attachments.get(&node) {
                    if receipt.face() != host.face
                        || hosts.at(node).is_some()
                        || matches!(receipt, AttachmentHost::Rim { root, .. } if *root != host.node)
                    {
                        return Ok(HostReview::Unresolved);
                    }
                    continue;
                }
            }
            let expected = if unique_spanless_face {
                0
            } else if let Some(face) = host_bindings.image(host.face) {
                face
            } else {
                return Ok(HostReview::Unresolved);
            };
            let Some(actual) = hosts.at(node) else {
                return Ok(HostReview::Unresolved);
            };
            if actual != expected {
                let Some(other) = host_bindings.original(actual) else {
                    return Ok(HostReview::Unresolved);
                };
                let mut links = Vec::new();
                for (span, (pair, routes)) in a
                    .span_darts()
                    .iter()
                    .zip(darts.images().as_chunks::<2>().0)
                    .enumerate()
                {
                    work.charge_into_error(1)?;
                    let faces = pair.each_ref().map(|dart| dart.face);
                    let [forward, reverse] = *routes;
                    let (side, route) = if faces == [host.face, other] {
                        (0, forward)
                    } else if faces == [other, host.face] {
                        (1, reverse)
                    } else {
                        continue;
                    };
                    let Some((first, last)) = route else {
                        continue;
                    };
                    let [origin, destination] =
                        a.departure_nodes(self.events.atoms(), world_dart(span, side != 0));
                    let p = self.events.predicates();
                    let sign = p.orientation_with_work(
                        self.events.direction(origin),
                        self.events.direction(destination),
                        self.events.direction(host.node),
                        work,
                    )?;
                    if sign == ExactSign::Zero {
                        continue;
                    }
                    let p = drawn.events.predicates();
                    let mut child = first;
                    loop {
                        work.charge_into_error(1)?;
                        let atom = b.span_atom_id(child / 2) as usize;
                        let [origin, destination] = b.departure_nodes(drawn.events.atoms(), child);
                        let drawn_sign = p.orientation_with_work(
                            drawn.events.direction(origin),
                            drawn.events.direction(destination),
                            drawn.events.direction(node),
                            work,
                        )?;
                        if drawn_sign != ExactSign::Zero
                            && drawn_sign != sign
                            && let Some(link) = drawn.events.carrier_root(atom)
                        {
                            links.push((link, HostSide {
                                original: world_dart(span, side != 0),
                                drawn: child,
                            }));
                        }
                        if child == last {
                            break;
                        }
                        child = b.dart_at(child).next as usize;
                    }
                }
                if !links.is_empty() {
                    return Ok(HostReview::Disagreement(HostDisagreement::Point {
                        root: host.node,
                        face: host.face,
                        node,
                        links,
                    }));
                }
                return Ok(HostReview::Unresolved);
            }
        }
        Ok(
            if matched_sector_roots == sectors.roots.len()
                && matched_incident_roots == sectors.incident_roots.len()
            {
                HostReview::Preserved
            } else {
                HostReview::Unresolved
            },
        )
    }

    /// Locate a published angular record after admission in the atlas frame.
    pub(in crate::geometry::topology::spherical) fn locate_point(
        &self,
        frame: crate::geographic::GeographicFrame,
        point: crate::geometry::Point,
        spans: &mut SpanNominations,
    ) -> Result<OriginalCell> {
        let direction = self.admit_point(frame, point)?;
        Ok(self
            .locate(&[Direction::Original(&direction)], spans)?
            .into_iter()
            .next()
            .expect("a single query has exactly one native answer"))
    }

    /// Locate an ordered group of literal records in the same chart sweeps.
    pub(in crate::geometry::topology::spherical) fn locate_points(
        &self,
        frame: crate::geographic::GeographicFrame,
        points: &[crate::geometry::Point],
        spans: &mut SpanNominations,
    ) -> Result<Vec<OriginalCell>> {
        let mut unresolved = Vec::new();
        let mut locations = Vec::with_capacity(points.len());
        let ordinary = frame == crate::geographic::GeographicFrame::crs84();
        for &point in points {
            let face = if ordinary && point.x.abs() <= 180.0 && point.y.abs() <= 90.0 {
                self.open_face(point, spans)?
            } else {
                None
            };
            locations.push(face.map(OriginalCell::Face));
            if face.is_none() {
                unresolved.push(self.admit_point(frame, point)?);
            }
        }
        let directions = unresolved;
        let queries = directions
            .iter()
            .map(Direction::Original)
            .collect::<Vec<_>>();
        let mut exact = if queries.is_empty() {
            Vec::new()
        } else {
            self.locate(&queries, spans)?
        }
        .into_iter();
        Ok(locations
            .into_iter()
            .map(|location| {
                location.unwrap_or_else(|| {
                    exact
                        .next()
                        .expect("each unresolved query supplied one direction")
                })
            })
            .collect())
    }

    fn admit_point(
        &self,
        frame: crate::geographic::GeographicFrame,
        point: crate::geometry::Point,
    ) -> Result<OriginalDirection> {
        crate::geographic::admit_coordinates(frame, &crate::geometry::Shape::Point(point))
            .map_err(|error| GeometryErrorKind::message(error.to_string()))?;
        self.events.predicates().original(frame, point)
    }

    /// Settle source geometry and build its computational charts and world.
    pub(in crate::geometry::topology::spherical) fn build(
        sources: &SourceCatalog,
        work: &mut impl Work,
    ) -> Result<Self> {
        Self::from_events(OriginalEvents::build(sources)?, work)
    }

    /// Sew computational charts for an already settled source event word.
    pub(in crate::geometry::topology::spherical) fn from_events(
        events: OriginalEvents,
        work: &mut impl Work,
    ) -> Result<Self> {
        let cube = OriginalCube::from_original(&events, work)?;
        let (atoms, charts, world) = cube.topology(&events, work)?;
        let (semantic, face_parents) = super::super::world::WorldCells::semantic_quotient(
            events.events().len(),
            events.atoms(),
            &cube,
            &atoms,
            &world,
            work,
        )?;
        let ancestry = cube.ancestry(&atoms, &world, &semantic, work)?;
        let faces = cube.faces;
        work.charge_product_into_error(cube.nodes.len(), 1)?;
        work.charge_product_into_error(cube.pieces.len(), 1)?;
        let nodes = cube
            .nodes
            .iter()
            .enumerate()
            .map(|(node, cut)| {
                let node = u32::try_from(node).expect("admitted atlas node");
                let origin = match &cut.origin {
                    CutOrigin::Semantic(id) => CutOrigin::Semantic(*id),
                    CutOrigin::Carrier { atom, .. } => CutOrigin::Carrier {
                        atom: *atom,
                        parameter: (),
                    },
                    CutOrigin::Corner => CutOrigin::Corner,
                };
                Ok::<_, crate::error::Error>(CutNode {
                    direction: cube.cut_recipe(node, &events)?,
                    origin,
                })
            })
            .collect::<Result<_>>()?;
        let pieces = cube
            .pieces
            .into_iter()
            .map(|piece| Piece {
                ends: piece.ends,
                faces: piece.faces,
                origin: match piece.origin {
                    PieceOrigin::Carrier { atom, .. } => PieceOrigin::Carrier {
                        atom,
                        interval: [(); 2],
                    },
                    PieceOrigin::Wall => PieceOrigin::Wall,
                },
            })
            .collect();
        Ok(Self {
            events,
            event_order: OnceLock::new(),
            subdivision: CubeSubdivision {
                nodes,
                pieces,
                faces,
            },
            atoms,
            charts,
            world,
            semantic,
            face_parents,
            ancestry,
        })
    }

    /// The exact semantic events underlying these computational cells.
    pub(in crate::geometry::topology::spherical) const fn events(&self) -> &OriginalEvents {
        &self.events
    }

    /// Borrow exact computational geometry by its atlas node ID.
    pub(in crate::geometry::topology::spherical) fn direction(&self, node: u32) -> Direction<'_> {
        self.subdivision
            .cut_node(node)
            .direction
            .direction(&self.events)
    }

    /// Exact endpoints of one computational traversal, plus its semantic
    /// traversal when the piece lies on an original carrier.
    pub(in crate::geometry::topology::spherical) fn window_carrier(
        &self,
        dart: u32,
    ) -> ([u32; 2], Option<u32>) {
        let span = (dart / 2) as usize;
        let [start, end] = self.world.span_nodes(&self.atoms, span);
        let reversed = dart & 1 != 0;
        let [first, last] = if reversed { [end, start] } else { [start, end] };
        let semantic = self.ancestry.span_parent(span).map(|(parent, reverse)| {
            let span = u32::try_from(parent).expect("admitted semantic span");
            span.wrapping_mul(2) | u32::from(reverse ^ reversed)
        });
        ([first, last], semantic)
    }

    /// Order two settled ports in the raw projective clock of the even
    /// semantic dart. The ports must have been issued on that carrier;
    /// this does not establish incidence of a proposed output coordinate.
    pub(in crate::geometry::topology::spherical) fn compare_carrier_ports(
        &self,
        span: usize,
        [first, last]: [u32; 2],
    ) -> Result<Ordering> {
        if first == last {
            return Ok(Ordering::Equal);
        }
        let endpoints = self
            .semantic
            .span_nodes(self.events.atoms(), span)
            .map(|node| self.events.direction(node));
        self.events.predicates().compare_carrier_positions(
            endpoints,
            self.direction(first),
            self.direction(last),
        )
    }

    /// Origin in this atlas's computational namespace, before angular nomination.
    pub(in crate::geometry::topology::spherical) fn node_origin(
        &self,
        node: u32,
    ) -> &CutOrigin<()> {
        &self.subdivision.cut_node(node).origin
    }

    /// Recover the chart's exact projection axes and inside-left departure.
    #[expect(
        clippy::indexing_slicing,
        reason = "charted cells and their descriptors are built in the same six-axis order"
    )]
    const fn face(&self, chart: usize) -> &CubeFace {
        &self.subdivision.faces[chart]
    }

    /// Lend a computational carrier's semantic span and exact endpoint IDs.
    /// The endpoints follow the semantic even dart, regardless of the local
    /// chart order. Walls have no carrier station.
    fn carrier_piece(&self, atom: u32) -> Option<(usize, [u32; 2])> {
        let span = self
            .world
            .span_atoms()
            .binary_search(&atom)
            .expect("sewn chart span");
        self.carrier_piece_at(span, atom)
    }

    fn carrier_piece_at(&self, span: usize, atom: u32) -> Option<(usize, [u32; 2])> {
        let (parent, _) = self.ancestry.span_parent(span)?;
        self.atoms
            .occurrences(self.atoms.atom(atom as usize))
            .iter()
            .find_map(|&piece| {
                let piece = self.subdivision.cut_piece(piece as usize);
                match &piece.origin {
                    PieceOrigin::Carrier { .. } => Some((parent, piece.ends)),
                    PieceOrigin::Wall => None,
                }
            })
    }

    /// Computational pieces that can lend input-carrier ancestry to output edges.
    pub(in crate::geometry::topology::spherical) fn carrier_pieces(
        &self,
    ) -> impl Iterator<Item = (usize, [u32; 2])> + '_ {
        self.world
            .span_atoms()
            .iter()
            .enumerate()
            .filter_map(|(span, &atom)| self.carrier_piece_at(span, atom))
    }

    #[cfg(test)]
    fn query(&self) -> OriginalQuery<'_> {
        OriginalQuery {
            atlas: self,
            spans_by_chart: SpanNominations::default(),
        }
    }

    /// Resolve original incidence before consulting the open-face sweep.
    pub(in crate::geometry::topology::spherical) fn locate(
        &self,
        queries: &[Direction<'_>],
        spans_by_chart: &mut SpanNominations,
    ) -> Result<Vec<OriginalCell>> {
        let predicates = self.events.predicates();
        let order = if queries.len() > 1 {
            Some(self.event_order.get_or_init(|| {
                (0..self.events.events().len())
                    .map(|index| {
                        let node = u32::try_from(index).expect("admitted semantic event");
                        self.events.direction(node).projective_order()
                    })
                    .collect()
            }))
        } else {
            self.event_order.get()
        };
        let mut hits = vec![None; queries.len()];
        for (hit, &query) in hits.iter_mut().zip(queries) {
            let query_order = order.and_then(|_| query.projective_order());
            let (mut low, mut high) = (0, self.events.events().len());
            while low < high {
                let middle = low.midpoint(high);
                let node = u32::try_from(middle).expect("admitted semantic event");
                let node_order = order
                    .and_then(|entries| entries.get(middle))
                    .and_then(Option::as_ref);
                match predicates.compare_projective_order(self.events.direction(node), query, [
                    node_order,
                    query_order.as_ref(),
                ])? {
                    // The midpoint is strictly below the current upper bound.
                    Ordering::Less => low = middle.wrapping_add(1),
                    Ordering::Greater => high = middle,
                    Ordering::Equal => {
                        *hit = Some(OriginalCell::Node(node));
                        break;
                    },
                }
            }
        }
        for ((chart, face), cached) in self
            .charts
            .iter()
            .zip(&self.subdivision.faces)
            .zip(&mut spans_by_chart.spans)
        {
            let axes = face.axes;
            if hits.iter().all(Option::is_some) {
                break;
            }
            let mut admitted = Vec::new();
            for (hit, &query) in hits.iter_mut().zip(queries) {
                if hit.is_none()
                    && admitted_wall_signs(predicates, axes, query, &mut Unmetered)?.is_some()
                {
                    admitted.push((hit, query));
                }
            }
            if admitted.is_empty() {
                continue;
            }
            let spans = cached.get_or_insert_with(|| {
                let spans = chart
                    .atom_ids
                    .iter()
                    .filter_map(|&atom| {
                        let (parent, ends) = self.carrier_piece(atom)?;
                        let [a, b] = ends.map(|node| self.direction(node));
                        let [[ax, ay], [bx, by]] = a.cube_bounds(axes);
                        let [[cx, cy], [dx, dy]] = b.cube_bounds(axes);
                        // In a cube chart each clipped great-circle piece is straight:
                        // the union box of its endpoint enclosures contains the whole piece.
                        Some(SpanCandidate {
                            parent,
                            ends,
                            bounds: AABB::from_corners([ax.min(cx), ay.min(cy)], [
                                bx.max(dx),
                                by.max(dy),
                            ]),
                        })
                    })
                    .collect();
                crate::geometry::BulkRTree::bulk_load_with_params(spans)
            });
            for (hit, query) in admitted {
                let [lower, upper] = query.cube_bounds(axes);
                let bounds = AABB::from_corners(lower, upper);
                for span in spans.locate_in_envelope_intersecting(bounds) {
                    let [a, b] = span.ends.map(|node| self.direction(node));
                    if predicates.on_minor_arc(a, b, query)? {
                        *hit = Some(OriginalCell::Span(span.parent));
                        break;
                    }
                }
            }
        }
        let open = hits
            .iter()
            .zip(queries)
            .filter_map(|(hit, &query)| hit.is_none().then_some(query))
            .collect::<Vec<_>>();
        let mut faces = self.computational_face_germs(&open)?.into_iter();
        Ok(hits
            .into_iter()
            .map(|hit| {
                hit.unwrap_or_else(|| {
                    let face = faces.next().expect("each open query has one face");
                    OriginalCell::Face(self.semantic_face(face))
                })
            })
            .collect())
    }

    /// Locate the inward chart germ of each exact direction in atlas face IDs.
    /// Semantic consumers translate these hosts through `semantic_face`.
    pub(in crate::geometry::topology::spherical) fn computational_face_germs(
        &self,
        queries: &[Direction<'_>],
    ) -> Result<Vec<u32>> {
        self.computational_face_germs_with_work(queries, &mut Unmetered)
    }

    /// Locate exact chart germs while charging the caller's reconstruction work.
    pub(in crate::geometry::topology::spherical) fn computational_face_germs_with_work(
        &self,
        queries: &[Direction<'_>],
        work: &mut impl Work,
    ) -> Result<Vec<u32>> {
        if queries.is_empty() {
            return Ok(Vec::new());
        }
        let predicates = self.events.predicates();
        work.charge_product_into_error(queries.len(), 1)?;
        let mut output = vec![None; queries.len()];
        let mut groups = [Vec::new(), Vec::new(), Vec::new(), Vec::new()];
        for ((chart, world_faces), face) in self.patches().zip(&self.subdivision.faces) {
            let axes = face.axes;
            groups.iter_mut().for_each(Vec::clear);
            let [u, v] = [[1, 0, 0], [0, 1, 0]]
                .map(|axis| Direction::Native(axes.to_world(axis).map(f64::from)));
            for (index, (&query, located)) in queries.iter().zip(&output).enumerate() {
                work.charge_into_error(1)?;
                if located.is_some()
                    || admitted_wall_signs(predicates, axes, query, work)?.is_none()
                {
                    continue;
                }
                let reverse_x = predicates.dot_with_work(query, u, work)? == ExactSign::Negative;
                let reverse_y = predicates.dot_with_work(query, v, work)? == ExactSign::Positive;
                let [neither, y_only, x_only, both] = &mut groups;
                match (reverse_x, reverse_y) {
                    (false, false) => neither,
                    (false, true) => y_only,
                    (true, false) => x_only,
                    (true, true) => both,
                }
                .push(index);
            }
            for (group_id, group) in groups
                .iter()
                .enumerate()
                .filter(|(_, group)| !group.is_empty())
            {
                let [reverse_x, reverse_y] = [group_id & 2 != 0, group_id & 1 != 0];
                let reflected = reverse_x ^ reverse_y;
                let axes = axes.reflected([reverse_x, reverse_y]);
                let first = u32::try_from(chart.world_nodes.len())
                    .map_err(|_| ResourceError::SizeOverflow)?;
                let count = u32::try_from(group.len()).map_err(|_| ResourceError::SizeOverflow)?;
                let end = first
                    .checked_add(count)
                    .ok_or(ResourceError::SizeOverflow)?;
                work.charge_product_into_error(end as usize, 1)?;
                #[expect(
                    clippy::indexing_slicing,
                    reason = "reflection groups store positions enumerated from this query slice"
                )]
                let query_at = |&index: &usize| queries[index];
                let points = OriginalPoints {
                    predicates,
                    axes,
                    reflected,
                    points: chart
                        .world_nodes
                        .iter()
                        .map(|&node| self.direction(node))
                        .chain(group.iter().map(query_at))
                        .collect(),
                };
                let ids = (first..end).collect::<Vec<_>>();
                #[expect(
                    clippy::indexing_slicing,
                    reason = "the ray sweep issues edge IDs within the chart edge count passed to it"
                )]
                let edge_at = |edge: usize| Ok(chart.edges[edge]);
                for (&index, hit) in group.iter().zip(shoot_left_with_work(
                    &points,
                    chart.edges.len(),
                    edge_at,
                    &ids,
                    work,
                )?) {
                    if let Some(hit) = hit
                        && let Some(local) =
                            chart.face_at_left_hit_with_work(&points, hit, reflected, work)?
                    {
                        #[expect(
                            clippy::indexing_slicing,
                            reason = "these query ordinals also index the equally sized result column"
                        )]
                        let destination = &mut output[index];
                        *destination = Some(local.in_world(world_faces));
                    }
                }
            }
        }
        output
            .into_iter()
            .map(|face| {
                face.ok_or_else(|| {
                    GeometryErrorKind::message(
                        "original face query did not enter an admitted computational chart",
                    )
                })
            })
            .collect()
    }
}

/// Lazy carrier nominations bound to one immutable atlas for the operation.
#[cfg(test)]
struct OriginalQuery<'atlas> {
    atlas: &'atlas OriginalAtlas,
    spans_by_chart: SpanNominations,
}

#[cfg(test)]
impl OriginalQuery<'_> {
    fn locate(&mut self, queries: &[Direction<'_>]) -> Result<Vec<OriginalCell>> {
        self.atlas.locate(queries, &mut self.spans_by_chart)
    }
}

/// Operation scratch for one immutable atlas. Entries name its port IDs.
#[derive(Default)]
pub(in crate::geometry::topology::spherical) struct SpanNominations {
    spans: [Option<crate::geometry::BulkRTree<SpanCandidate>>; 6],
    open_faces: [Option<Box<open_faces::OpenFaceIndex>>; 6],
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(in crate::geometry::topology::spherical) enum OriginalCell {
    Node(u32),
    Span(usize),
    Face(u32),
}

struct SpanCandidate {
    parent: usize,
    ends: [u32; 2],
    bounds: AABB<[f64; 2]>,
}

impl RTreeObject for SpanCandidate {
    type Envelope = AABB<[f64; 2]>;

    fn envelope(&self) -> Self::Envelope {
        self.bounds
    }
}

/// Exact projective location on one semantic atom's even-dart direction.
///
/// This is a carrier handle, not an angular interpolation clock. The predicate
/// borrow binds it to the settled event owner; endpoint recipes may have arbitrary
/// positive scales without changing event identity or occurrence clock custody.
#[derive(Clone, Copy)]
pub(in crate::geometry::topology::spherical) struct OriginalStation<'a> {
    predicates: &'a Predicates,
    #[cfg(test)]
    atom: usize,
    #[cfg(test)]
    endpoints: [Direction<'a>; 2],
    #[cfg(test)]
    direction: Direction<'a>,
}

#[cfg(test)]
impl OriginalStation<'_> {
    /// Parent semantic atom, whose occurrences own independent original clocks.
    pub(in crate::geometry::topology::spherical) const fn atom(&self) -> usize {
        self.atom
    }

    /// Original event or original-support/fixed-plane recipe, without publication.
    pub(in crate::geometry::topology::spherical) const fn direction(&self) -> Direction<'_> {
        self.direction
    }

    /// Compare this owner's same carrier, not unrelated source parameters.
    pub(in crate::geometry::topology::spherical) fn compare(
        &self,
        other: &Self,
    ) -> Result<Ordering> {
        if !std::ptr::eq(self.predicates, other.predicates) || self.atom != other.atom {
            return Err(GeometryErrorKind::message(
                "original cube stations belong to different semantic carriers",
            ));
        }
        if self
            .predicates
            .same_direction(self.direction, other.direction)?
        {
            return Ok(Ordering::Equal);
        }
        self.predicates
            .compare_carrier_positions(self.endpoints, self.direction, other.direction)
    }
}

/// Fixed cube half-space normals in inside-left boundary order.
fn wall_planes(axes: CubeBasis) -> [[f64; 3]; 4] {
    [[0, 1, 1], [-1, 0, 1], [0, -1, 1], [1, 0, 1]].map(|local| axes.to_world(local).map(f64::from))
}

/// Return the signs on this closed cube face, or no receipt if excluded.
/// Check all four outward enclosures before resolving any uncertain wall:
/// exact incidence on one plane is irrelevant outside another half-space.
fn admitted_wall_signs(
    predicates: &Predicates,
    axes: CubeBasis,
    point: Direction<'_>,
    work: &mut impl Work,
) -> Result<Option<[ExactSign; 4]>> {
    work.charge_into_error(4)?;
    let enclosure = point.enclosure();
    let [u, v, w] = axes.axes().map(|axis| {
        let value = *axis.select(&enclosure);
        if axis.is_negative() {
            value.neg()
        } else {
            value
        }
    });
    let opposite = [v.neg(), u, v, u.neg()];
    if opposite.iter().any(|plane| w.upper() < plane.lower()) {
        return Ok(None);
    }
    let mut signs = [ExactSign::Positive; 4];
    if opposite.iter().all(|plane| w.lower() > plane.upper()) {
        return Ok(Some(signs));
    }
    for ((sign, bound), plane) in signs.iter_mut().zip(opposite).zip(wall_planes(axes)) {
        if w.lower() > bound.upper() {
            continue;
        }
        *sign = predicates.dot_with_work(point, Direction::Native(plane), work)?;
        if *sign == ExactSign::Negative {
            return Ok(None);
        }
    }
    Ok(Some(signs))
}

fn face_mask(
    predicates: &Predicates,
    points: &[Direction<'_>],
    work: &mut impl Work,
) -> Result<u16> {
    let mut mask = 0;
    for (face, axes) in AXES.into_iter().enumerate() {
        let mut contains = true;
        for &point in points {
            if admitted_wall_signs(predicates, axes, point, work)?.is_none() {
                contains = false;
                break;
            }
        }
        if contains {
            mask |= 1 << face;
        }
    }
    Ok(mask)
}

impl<'a> CubeSubdivision<Direction<'a>, OriginalStation<'a>> {
    /// Recover a node's exact reference-free recipe for parent-owned retention.
    ///
    /// `events` is the owner borrowed at construction. A shared cut keeps its
    /// chosen representative's actual support and sign; other carrier ancestry
    /// stays on the pieces and their semantic atom occurrences. No angular or
    /// dyadic coordinate is synthesized. Recipe IDs remain scoped to this source
    /// catalogue and semantic event namespace after the borrow ends.
    pub(in crate::geometry::topology::spherical) fn cut_recipe(
        &self,
        node: u32,
        events: &OriginalEvents,
    ) -> Result<OriginalCutRecipe> {
        let node = self.cut_node(node);
        match &node.origin {
            CutOrigin::Semantic(event) => Ok(OriginalCutRecipe::Semantic(*event)),
            CutOrigin::Corner => {
                let Direction::Native(direction) = node.direction else {
                    unreachable!("structural cube corners have constant directions");
                };
                Ok(OriginalCutRecipe::Constant(direction))
            },
            CutOrigin::Carrier { atom, parameter } => {
                if !std::ptr::eq(parameter.predicates, events.predicates()) {
                    return Err(GeometryErrorKind::message(
                        "original cut recipe and semantic events belong to different owners",
                    ));
                }
                if let Direction::Native(pole) = node.direction {
                    debug_assert!(matches!(pole, [0.0, 0.0, -1.0 | 1.0]));
                    return Ok(OriginalCutRecipe::Constant(pole));
                }
                let Direction::FixedPlaneCut {
                    plane, negative, ..
                } = node.direction
                else {
                    unreachable!("nonsemantic carrier cuts retain original fixed-plane recipes");
                };
                let Some(source) = events.carrier_root(*atom) else {
                    unreachable!("a nonconstant cut retains an original edge support");
                };
                Ok(OriginalCutRecipe::FixedPlane {
                    source,
                    plane,
                    negative,
                })
            },
        }
    }

    /// Refine settled original atoms against the finite cube walls and strict
    /// poles. This performs no source/source contact search or angular encoding.
    pub(in crate::geometry::topology::spherical) fn from_original(
        events: &'a OriginalEvents,
        work: &mut impl Work,
    ) -> Result<Self> {
        let predicates = events.predicates();
        let semantic_count = events.events().len();
        work.charge_product_into_error(semantic_count.saturating_add(CUBE_CORNERS.len()), 1)?;
        let mut candidates = (0..semantic_count)
            .map(|id| {
                let id = u32::try_from(id).map_err(|_| ResourceError::SizeOverflow)?;
                Ok(CutNode {
                    direction: events.direction(id),
                    origin: CutOrigin::Semantic(id),
                })
            })
            .collect::<Result<Vec<_>>>()?;
        // Corners enter the same exact identity pass as carrier cuts and source
        // events. Origin priority below prevents a corner from stealing a donor.
        for corner in CUBE_CORNERS {
            candidates.push(CutNode {
                direction: Direction::Native(corner.map(f64::from)),
                origin: CutOrigin::Corner,
            });
        }
        let mut pieces = Vec::new();
        for (atom, record) in events.atoms().atoms().iter().enumerate() {
            work.charge_into_error(1)?;
            let AtomGeometry::Span(ends) = record.geometry else {
                let AtomGeometry::Point(node) = record.geometry else {
                    unreachable!()
                };
                let direction = events.direction(node);
                let station = OriginalStation {
                    predicates,
                    #[cfg(test)]
                    atom,
                    #[cfg(test)]
                    endpoints: [direction; 2],
                    #[cfg(test)]
                    direction,
                };
                pieces.push(Piece {
                    ends: [node; 2],
                    faces: face_mask(predicates, &[direction], work)?,
                    origin: PieceOrigin::Carrier {
                        atom,
                        interval: [station; 2],
                    },
                });
                continue;
            };
            let endpoints @ [start, end] = ends.map(|node| events.direction(node));
            let support @ [support_start, support_end] = events
                .carrier_support(atom)
                .expect("a settled span retains its original support");
            let station = |direction| {
                #[cfg(not(test))]
                let _ = direction;
                OriginalStation {
                    predicates,
                    #[cfg(test)]
                    atom,
                    #[cfg(test)]
                    endpoints,
                    #[cfg(test)]
                    direction,
                }
            };
            work.charge_into_error(2)?;
            let mut cuts = ends.map(|id| id as usize).to_vec();
            // The minor arc consists of positive combinations of its ends.
            // A common closed cone contains the entire arc. Its boundary can
            // contain an interior point only on a wall shared by both ends.
            let common_faces = face_mask(predicates, &endpoints, work)?;
            for axes in AXES.into_iter().filter(|_| common_faces == 0) {
                for plane in wall_planes(axes) {
                    for negative in [false, true] {
                        work.charge_into_error(1)?;
                        let Some(cut) =
                            predicates.fixed_plane_cut_with_work(support, plane, negative, work)?
                        else {
                            // A wall-coincident support is retained in every
                            // containing cone, not replaced by a synthetic cut.
                            continue;
                        };
                        if admitted_wall_signs(predicates, axes, cut, work)?.is_some()
                            && predicates.on_minor_arc_with_work(start, end, cut, work)?
                        {
                            work.charge_into_error(2)?;
                            cuts.push(candidates.len());
                            candidates.push(CutNode {
                                direction: cut,
                                origin: CutOrigin::Carrier {
                                    atom,
                                    parameter: station(cut),
                                },
                            });
                        }
                    }
                }
            }
            // Both poles are outside every nonpolar closed cone. Otherwise,
            // test the original support against the pole axis directly.
            let in_nonpolar_cone = AXES
                .into_iter()
                .enumerate()
                .any(|(face, axes)| !axes.depth().is_vertical() && common_faces & (1 << face) != 0);
            let north = Direction::Native([0.0, 0.0, 1.0]);
            let polar_support = !in_nonpolar_cone
                && predicates.orientation_with_work(
                    Direction::Original(support_start),
                    Direction::Original(support_end),
                    north,
                    work,
                )? == ExactSign::Zero;
            for pole in [north, Direction::Native([0.0, 0.0, -1.0])]
                .into_iter()
                .filter(|_| polar_support)
            {
                // With coplanarity established, the oriented cross products
                // with each endpoint test the two coefficients in its basis.
                // Require both positive; a pole at an endpoint needs no cut.
                if predicates
                    .compare_carrier_positions_with_work(endpoints, start, pole, work)?
                    .is_lt()
                    && predicates
                        .compare_carrier_positions_with_work(endpoints, pole, end, work)?
                        .is_lt()
                {
                    work.charge_into_error(2)?;
                    cuts.push(candidates.len());
                    candidates.push(CutNode {
                        direction: pole,
                        origin: CutOrigin::Carrier {
                            atom,
                            parameter: station(pole),
                        },
                    });
                }
            }
            #[expect(
                clippy::indexing_slicing,
                reason = "cut IDs are issued by this candidate node column"
            )]
            let cut_direction = |id: usize| candidates[id].direction;
            if cuts.len() > 2 {
                let compare = |a: usize, b: usize, work: &mut _| {
                    predicates.compare_carrier_positions_with_work(
                        endpoints,
                        cut_direction(a),
                        cut_direction(b),
                        work,
                    )
                };
                try_sort_by_with_work(&mut cuts, work, |&a, &b, work| {
                    work.charge_into_error(1)?;
                    compare(a, b, work)
                })?;
                try_dedup_by(&mut cuts, |later, earlier| {
                    Ok(compare(*earlier, *later, work)?.is_eq())
                })?;
            }
            // With no candidates the settled fragment already lends two
            // distinct, traversal-ordered endpoints.
            for &[a, b] in cuts.array_windows::<2>() {
                work.charge_into_error(1)?;
                let directions = [a, b].map(cut_direction);
                let mask = if common_faces != 0 {
                    common_faces
                } else {
                    face_mask(predicates, &directions, work)?
                };
                debug_assert_ne!(
                    mask, 0,
                    "all finite wall crossings divide the minor carrier into cube cones"
                );
                pieces.push(Piece {
                    ends: [
                        u32::try_from(a).map_err(|_| ResourceError::SizeOverflow)?,
                        u32::try_from(b).map_err(|_| ResourceError::SizeOverflow)?,
                    ],
                    faces: mask,
                    origin: PieceOrigin::Carrier {
                        atom,
                        interval: directions.map(station),
                    },
                });
            }
        }
        let (nodes, ids) = OriginalNodes::settle(predicates, candidates, semantic_count, work)?;
        work.charge_product_into_error(pieces.len(), 1)?;
        for piece in &mut pieces {
            #[expect(
                clippy::indexing_slicing,
                reason = "each staged piece retains the candidate IDs translated by this settlement"
            )]
            let ends = piece.ends.map(|id| ids[id as usize]);
            piece.ends = ends;
        }
        complete_walls(nodes, pieces, work)
    }

    /// Assemble the same chart CSR/faces and global world from original geometry.
    /// No winding, selected rows, mesh or coordinate-image dispatch is installed.
    pub(in crate::geometry::topology::spherical) fn topology(
        &self,
        events: &OriginalEvents,
        work: &mut impl Work,
    ) -> Result<(
        NativeAtoms,
        Vec<ChartCells>,
        super::super::world::WorldCells,
    )> {
        work.charge_product_into_error(self.pieces.len(), 3)?;
        if let Some(parameter) = self.pieces.iter().find_map(|piece| match &piece.origin {
            PieceOrigin::Carrier { interval, .. } => Some(&interval[0]),
            PieceOrigin::Wall => None,
        }) && !std::ptr::eq(parameter.predicates, events.predicates())
        {
            return Err(GeometryErrorKind::message(
                "original cube topology and semantic events belong to different owners",
            ));
        }
        let ends = self
            .pieces
            .iter()
            .map(|piece| piece.ends)
            .collect::<Vec<_>>();
        let masks = self
            .pieces
            .iter()
            .map(|piece| piece.faces)
            .collect::<Vec<_>>();
        let atoms = NativeAtoms::from_known_with_work(&ends, &masks, work)?;
        work.charge_product_into_error(self.faces.len(), 1)?;
        let charts = self
            .faces
            .iter()
            .enumerate()
            .map(|(face, descriptor)| {
                ChartCells::from_atoms(&atoms, *descriptor, 1 << face, work, |nodes| {
                    Ok(OriginalPoints {
                        predicates: events.predicates(),
                        axes: descriptor.axes,
                        reflected: false,
                        points: nodes
                            .iter()
                            .map(|&node| self.cut_node(node).direction)
                            .collect(),
                    })
                })
            })
            .collect::<Result<Vec<_>>>()?;
        let world = super::super::world::WorldCells::build_with_work(
            self.nodes.len(),
            &atoms,
            &charts,
            work,
        )?;
        Ok((atoms, charts, world))
    }
}

type OriginalCutNode<'a> = CutNode<Direction<'a>, OriginalStation<'a>>;

/// Construction-only exact identity table. Batch sorting avoids an angular or
/// pairwise source scan and retains the original semantic node namespace prefix.
struct OriginalNodes<'a> {
    predicates: &'a Predicates,
    values: Vec<OriginalCutNode<'a>>,
}

impl<'a> OriginalNodes<'a> {
    /// Inspect a live candidate in this settlement's current identity group.
    #[expect(
        clippy::indexing_slicing,
        reason = "group ordinals are drawn from this candidate column"
    )]
    const fn candidate<'row>(
        candidates: &'row [Option<OriginalCutNode<'a>>],
        id: usize,
    ) -> &'row OriginalCutNode<'a> {
        candidates[id]
            .as_ref()
            .expect("unconsumed identity candidate")
    }

    /// Original direction of a settled node in the computational atlas.
    #[expect(
        clippy::indexing_slicing,
        reason = "node IDs were assigned in the settled value column"
    )]
    const fn direction_at(&self, node: u32) -> Direction<'a> {
        self.values.as_slice()[node as usize].direction
    }

    fn settle(
        predicates: &'a Predicates,
        candidates: Vec<OriginalCutNode<'a>>,
        semantic_count: usize,
        work: &mut impl Work,
    ) -> Result<(Self, Vec<u32>)> {
        work.charge_product_into_error(candidates.len(), 4)?;
        work.charge_product_into_error(semantic_count, 1)?;
        let bounds = candidates
            .iter()
            .map(|node| node.direction.projective_order())
            .collect::<Vec<_>>();
        #[expect(
            clippy::indexing_slicing,
            reason = "the sorted ordinals name the same candidate and projective-bound columns"
        )]
        let bound = |id: usize| bounds[id].as_ref();
        let compare = |a: usize, b: usize, first, last, work: &mut _| {
            // The prefix already has unique identities in exact projective order.
            if a < semantic_count && b < semantic_count {
                Ok(a.cmp(&b))
            } else {
                predicates.compare_projective_order_with_work(first, last, [a, b].map(bound), work)
            }
        };
        let mut order = (0..candidates.len()).collect::<Vec<_>>();
        #[expect(
            clippy::indexing_slicing,
            reason = "the initial sort permutes the enrolled candidate ordinals"
        )]
        let direction = |id: usize| candidates[id].direction;
        try_sort_by_with_work(&mut order, work, |&a, &b, work| {
            work.charge_into_error(1)?;
            compare(a, b, direction(a), direction(b), work)
        })?;
        let mut candidates = candidates.into_iter().map(Some).collect::<Vec<_>>();
        let mut values = std::iter::repeat_with(|| None)
            .take(semantic_count)
            .collect::<Vec<_>>();
        let mut ids = vec![0; candidates.len()];
        let mut remaining = order.as_slice();
        while let Some((&first, rest)) = remaining.split_first() {
            let direction_at = |id: usize| Self::candidate(&candidates, id).direction;
            let direction = direction_at(first);
            let mut end = 1_usize;
            for &other in rest {
                if !compare(first, other, direction, direction_at(other), work)?.is_eq() {
                    break;
                }
                end = end.wrapping_add(1);
            }
            let (group, rest) = remaining.split_at(end);
            remaining = rest;
            work.charge_product_into_error(group.len(), 3)?;
            let semantic = group.iter().copied().find(|&id| id < semantic_count);
            let representative = semantic.unwrap_or_else(|| {
                group
                    .iter()
                    .copied()
                    .find(|&id| {
                        matches!(
                            Self::candidate(&candidates, id).origin,
                            CutOrigin::Carrier { .. }
                        )
                    })
                    .unwrap_or(first)
            });
            let id = semantic.unwrap_or(values.len());
            let node = u32::try_from(id).map_err(|_| ResourceError::SizeOverflow)?;
            #[expect(
                clippy::indexing_slicing,
                reason = "the representative is selected within this unconsumed group"
            )]
            let value = candidates[representative]
                .take()
                .expect("one representative per identity group");
            if semantic.is_some() {
                debug_assert_eq!(
                    group.iter().filter(|&&id| id < semantic_count).count(),
                    1,
                    "settled semantic events are unique"
                );
                #[expect(
                    clippy::indexing_slicing,
                    reason = "semantic slots were reserved for the whole admitted prefix"
                )]
                let slot = &mut values[id];
                *slot = Some(value);
            } else {
                values.push(Some(value));
            }
            for &candidate in group {
                #[expect(
                    clippy::indexing_slicing,
                    reason = "the translation has one slot for every candidate ordinal in order"
                )]
                let slot = &mut ids[candidate];
                *slot = node;
            }
        }
        let values = values
            .into_iter()
            .map(|value| value.expect("complete semantic prefix and generated groups"))
            .collect();
        Ok((Self { predicates, values }, ids))
    }
}

impl<'a> CubeNodes for OriginalNodes<'a> {
    type Direction = Direction<'a>;
    type Parameter = OriginalStation<'a>;

    fn values(&self) -> &[CutNode<Direction<'a>, OriginalStation<'a>>] {
        &self.values
    }
    fn into_values(self) -> Vec<CutNode<Direction<'a>, OriginalStation<'a>>> {
        self.values
    }

    fn prepare_corners(&mut self) -> Result<()> {
        // The corners entered the exact identity pass with the carriers.
        Ok(())
    }

    fn admitted_wall_signs(
        &self,
        axes: CubeBasis,
        node: u32,
        work: &mut impl Work,
    ) -> Result<Option<[ExactSign; 4]>> {
        admitted_wall_signs(self.predicates, axes, self.direction_at(node), work)
    }

    fn compare_axis(
        &self,
        axes: CubeBasis,
        a: u32,
        b: u32,
        axis: usize,
        work: &mut impl Work,
    ) -> Result<Ordering> {
        work.charge_into_error(1)?;
        self.predicates.compare_projected_axis_with_work(
            axes,
            axis,
            self.direction_at(a),
            self.direction_at(b),
            work,
        )
    }
}

/// One cube chart's original geometry adapter for shared fans and component hosts.
/// Constant rounded hints are valid; all order and orientation is original.
struct OriginalPoints<'a> {
    predicates: &'a Predicates,
    axes: CubeBasis,
    reflected: bool,
    points: Vec<Direction<'a>>,
}

impl<'a> OriginalPoints<'a> {
    /// Original geometry in this chart's local node order.
    #[expect(
        clippy::indexing_slicing,
        reason = "local fan and host predicates receive IDs issued by this chart"
    )]
    const fn direction_at(&self, node: u32) -> Direction<'a> {
        self.points.as_slice()[node as usize]
    }
}

impl RayPoints for OriginalPoints<'_> {
    fn rounded(&self, _node: u32) -> XY {
        XY::new(0.0, 0.0)
    }

    fn compare_axis(&self, a: u32, b: u32, axis: RayAxis) -> Result<Ordering> {
        self.compare_axis_with_work(a, b, axis, &mut Unmetered)
    }

    fn orientation(&self, a: u32, b: u32, c: u32) -> Result<ExactSign> {
        // Every admitted denominator is positive. One reflected axis reverses the determinant.
        let (b, c) = if self.reflected { (c, b) } else { (b, c) };
        self.predicates.orientation(
            self.direction_at(a),
            self.direction_at(b),
            self.direction_at(c),
        )
    }
}

impl RayPointsWithWork for OriginalPoints<'_> {
    fn compare_axis_with_work<W: Work>(
        &self,
        a: u32,
        b: u32,
        axis: RayAxis,
        work: &mut W,
    ) -> Result<Ordering> {
        // Sweep heights use the same chart-local IDs as edge ends and queries.
        // Identity proves a tie before expanding either construction recipe.
        if a == b {
            work.charge_into_error(1)?;
            return Ok(Ordering::Equal);
        }
        self.predicates.compare_projected_axis_with_work(
            self.axes,
            axis.index(),
            self.direction_at(a),
            self.direction_at(b),
            work,
        )
    }

    fn orientation_with_work<W: Work>(
        &self,
        a: u32,
        b: u32,
        c: u32,
        work: &mut W,
    ) -> Result<ExactSign> {
        work.charge_into_error(1)?;
        let (b, c) = if self.reflected { (c, b) } else { (b, c) };
        self.predicates.orientation_with_work(
            self.direction_at(a),
            self.direction_at(b),
            self.direction_at(c),
            work,
        )
    }
}
