//! Original sewn incidence and the proof that a withdrawn face has no unaccounted support.

use std::collections::BTreeSet;

use super::super::{
    ExactPartition, ExactRational, ExactSourceInventory, LineWord, NodeId, PlanarGrid, Result,
    RetainedDrawing, XY, along,
};
use crate::geometry::embedding_completion::rounding::RoundedCells;
use crate::geometry::graph::CellTopology as _;

/// A directed departure of the original sewn drawing, not a derived native dart.
#[derive(Clone, Copy, Eq, Ord, PartialEq, PartialOrd)]
pub(super) struct SewnDart(u32);

impl SewnDart {
    /// Reverse the original physical span without changing its source binding.
    pub(super) const fn twin(self) -> Self {
        Self(self.0 ^ 1)
    }

    /// Keep or reverse this departure according to the source occurrence.
    pub(super) fn oriented(self, reverse: bool) -> Self {
        Self(self.0 ^ u32::from(reverse))
    }

    const fn span(self) -> usize {
        (self.0 / 2) as usize
    }
}

/// Exceptional index into the original sewn cells, not a new subdivision.
/// A token from an incomplete physical span inventory cannot authorize a cut.
pub(super) struct SewnHostRoster<'view, 'source> {
    full: &'view ExactPartition<'source>,
    cells: &'view RoundedCells,
    by_atom: Vec<SewnDart>,
    by_span: Vec<usize>,
    faces: Vec<SewnFace>,
    points: BTreeSet<u32>,
}

/// Connected open source hosts after removing fully withdrawn spans.
/// Classes are dense in first original face order, with the exterior at zero.
pub(super) struct EffectiveHosts {
    /// Dense class ID for each original sewn face, including isolated hosts.
    classes: Vec<usize>,
    /// Number of issued class IDs; all are in `0..count`.
    count: usize,
}

impl EffectiveHosts {
    /// Resolve an original face of the sewn drawing that produced these classes.
    #[expect(
        clippy::indexing_slicing,
        reason = "the face belongs to the original sewn drawing that sized the quotient"
    )]
    pub(super) fn class(&self, face: u32) -> usize {
        self.classes[face as usize]
    }

    /// Count distinct open hosts, including the exterior.
    pub(super) const fn class_count(&self) -> usize {
        self.count
    }
}

/// Incidences that a withdrawal must account for before closing a source face.
#[derive(Default)]
struct SewnFace {
    darts: Vec<SewnDart>,
    has_isolated: bool,
}

/// One actual root occurrence on a directed physical original span.
pub(super) struct SewnRange {
    /// The authored carrier of these directed clocks.
    pub(super) root: usize,
    /// Endpoints in the original exact partition.
    pub(super) ends: [NodeId; 2],
    /// Carrier parameters in dart order, not sorted clock order.
    pub(super) clocks: [ExactRational; 2],
    /// The original left and right sewn faces of the departure.
    pub(super) hosts: [u32; 2],
}

/// All additional incidences of the affected face have a disposition.
/// Continuations are still subject to the consumer's terminal collar check.
pub(super) struct ClosedHost {
    /// Additional physical original atoms accounted for by the review.
    pub(super) extras: BTreeSet<usize>,
    /// Admitted live ranges that still need exact terminal collar checks.
    pub(super) continuations: Vec<SewnRange>,
}

impl<'view, 'source> SewnHostRoster<'view, 'source> {
    /// Admit complete one-to-one physical span bindings before use.
    pub(super) fn new(
        full: &'view ExactPartition<'source>,
        drawing: &'view RetainedDrawing,
    ) -> Option<Self> {
        let cells = &drawing.cells;
        if cells.span_count() != full.spans.len() {
            return None;
        }
        let mut by_atom = vec![SewnDart(0); full.spans.len()];
        let mut by_span = Vec::with_capacity(cells.span_count());
        let mut faces: Vec<_> = std::iter::repeat_with(SewnFace::default)
            .take(cells.face_count())
            .collect();
        for span in 0..cells.span_count() {
            let [binding] = cells.span_inputs(span) else {
                return None;
            };
            let dart = SewnDart((span as u32).wrapping_mul(2));
            *by_atom.get_mut(binding.input)? = dart.oriented(binding.reversed);
            by_span.push(binding.input);
            for d in [dart, dart.twin()] {
                faces.get_mut(cells.left_face(d.0) as usize)?.darts.push(d);
            }
        }
        // Every original atom must round-trip through its oriented dart. This
        // rejects missing and duplicated bindings without retaining optional
        // slots after admission. Both empty inventories agree vacuously.
        if !by_atom
            .iter()
            .enumerate()
            .all(|(atom, dart)| by_span.get(dart.span()) == Some(&atom))
        {
            return None;
        }
        for (_, host) in cells.isolated_hosts() {
            faces.get_mut(host as usize)?.has_isolated = true;
        }
        Some(Self {
            full,
            cells,
            by_atom,
            by_span,
            faces,
            points: full.point_nodes.iter().map(|node| node.0).collect(),
        })
    }

    /// Issue the physical departure of this original atom in authored orientation.
    #[expect(
        clippy::indexing_slicing,
        reason = "admission binds every original atom to exactly one physical span"
    )]
    pub(super) fn dart(&self, atom: usize, reverse: bool) -> SewnDart {
        self.by_atom[atom].oriented(reverse)
    }

    /// Original atom binding of a departure issued by this roster.
    #[expect(
        clippy::indexing_slicing,
        reason = "each departure supplies a span from this admitted roster"
    )]
    pub(super) fn atom(&self, dart: SewnDart) -> usize {
        self.by_span[dart.span()]
    }

    /// Sewn face to the left of the issued departure.
    pub(super) fn left_face(&self, dart: SewnDart) -> u32 {
        self.cells.left_face(dart.0)
    }

    /// Left and right original sewn faces, in this departure's travel order.
    pub(super) fn sides(&self, dart: SewnDart) -> [u32; 2] {
        [self.left_face(dart), self.left_face(dart.twin())]
    }

    /// Exact endpoints of the original atom in this departure's travel order.
    pub(super) fn ends(&self, dart: SewnDart) -> [NodeId; 2] {
        let atom = self.atom(dart);
        let span = self.full.span_at(atom);
        if self.dart(atom, false) == dart {
            [span.start, span.end]
        } else {
            [span.end, span.start]
        }
    }

    /// Bind a live original occurrence to its directed source clocks and hosts.
    pub(super) fn range(
        &self,
        source: &ExactSourceInventory,
        dart: SewnDart,
        root: usize,
    ) -> Result<SewnRange> {
        debug_assert!(
            self.full
                .owners(self.atom(dart))
                .iter()
                .any(|&(id, _)| id as usize == root)
        );
        let ends = self.ends(dart);
        let [start, end] = ends;
        let carrier = *source.source_segment_at(root);
        Ok(SewnRange {
            root,
            ends,
            clocks: [
                along(carrier, self.full, start)?,
                along(carrier, self.full, end)?,
            ],
            hosts: self.sides(dart),
        })
    }

    /// Native sewn endpoint sites of the original atom, in physical span order.
    pub(super) fn atom_sites(&self, atom: usize) -> [u32; 2] {
        self.cells.span_nodes(self.dart(atom, false).span())
    }

    /// The physical image of a node from this exact source partition.
    pub(super) fn source_site(&self, node: NodeId) -> u32 {
        self.cells.graph.node_image(node.0)
    }

    /// Original sewn departures from this native site in rotation order.
    pub(super) fn incident_darts(&self, site: u32) -> impl Iterator<Item = SewnDart> + '_ {
        self.cells.incident_darts(site).map(SewnDart)
    }

    /// Walk the complete original clockwise fan starting with the given departure.
    pub(super) fn point_fan_from(&self, first: SewnDart) -> impl Iterator<Item = SewnDart> + '_ {
        super::point_fan(self.cells, first.0).map(SewnDart)
    }

    /// Whether an independently authored point protects this exact node.
    pub(super) fn has_explicit_point(&self, node: NodeId) -> bool {
        self.points.contains(&node.0)
    }

    /// Whether any of these original exact nodes has independent point support.
    pub(super) fn has_explicit_point_in(&self, nodes: &BTreeSet<u32>) -> bool {
        !self.points.is_disjoint(nodes)
    }

    /// A protected source event or an endpoint in another fibre still owes
    /// an incidence. With convex inverse cells the two endpoints suffice.
    pub(super) fn confined_atom(&self, atom: usize, grid: PlanarGrid, literal: XY) -> Result<bool> {
        let span = self.full.span_at(atom);
        for node in [span.start, span.end] {
            if self.has_explicit_point(node) {
                return Ok(false);
            }
            let point = self.full.exact(node)?;
            let [x, y, weight] = point.as_ref();
            let x = ExactRational::new(x.clone(), weight.clone())?;
            let y = ExactRational::new(y.clone(), weight.clone())?;
            if grid.exact_site([&x, &y])?.0 != literal {
                return Ok(false);
            }
        }
        Ok(true)
    }

    /// True only if the complete physical incidence is absent in the profile.
    pub(super) fn atom_withdrawn(&self, atom: usize, withdrawn: &impl Fn(usize) -> bool) -> bool {
        self.full
            .owners(atom)
            .iter()
            .all(|&(root, _)| withdrawn(root as usize))
    }

    #[expect(
        clippy::indexing_slicing,
        reason = "issued departures and hosted points name faces in the admitted sewn drawing"
    )]
    fn face_at(&self, face: usize) -> &SewnFace {
        &self.faces[face]
    }

    /// Effective open source hosts after deleting whole owners. Not a map
    /// to native faces: one surviving open source region may have several
    /// native witnesses. A co-owned live divider never merges its sides.
    pub(super) fn effective_hosts(&self, withdrawn: impl Fn(usize) -> bool) -> EffectiveHosts {
        let mut hosts = vec![usize::MAX; self.cells.face_count()];
        let mut count = 0_usize;
        let mut pending = Vec::new();
        for seed in 0..hosts.len() {
            #[expect(
                clippy::indexing_slicing,
                reason = "seed is drawn from the complete host table range"
            )]
            let label = &mut hosts[seed];
            if *label != usize::MAX {
                continue;
            }
            // Visit the exterior first, making its class canonically zero.
            let class = count;
            // At most one new class per original face.
            count = count.wrapping_add(1);
            *label = class;
            pending.push(seed);
            while let Some(face) = pending.pop() {
                for &dart in &self.face_at(face).darts {
                    let other = self.left_face(dart.twin()) as usize;
                    #[expect(
                        clippy::indexing_slicing,
                        reason = "sewn twin faces index the same quotient table"
                    )]
                    let label = &mut hosts[other];
                    if *label == usize::MAX && self.atom_withdrawn(self.atom(dart), &withdrawn) {
                        *label = class;
                        pending.push(other);
                    }
                }
            }
        }
        EffectiveHosts {
            classes: hosts,
            count,
        }
    }

    /// Review the complete incidence of a bounded disappearing face. A
    /// same-host wire is neutral only when native admission already dropped
    /// every use; a side-changing range needs a caller-authorized live root.
    /// No surviving occurrence can be implicitly rehosted by this receipt.
    pub(super) fn close_face(
        &self,
        source: &ExactSourceInventory,
        words: &[LineWord],
        grid: PlanarGrid,
        host: u32,
        mut contour: BTreeSet<SewnDart>,
        literal: XY,
        mut continuation: impl FnMut(SewnDart) -> Option<usize>,
        retired: impl Fn(usize) -> bool,
    ) -> Result<Option<ClosedHost>> {
        if host == 0
            || self.face_at(host as usize).has_isolated
            || contour.iter().any(|&dart| self.left_face(dart) != host)
        {
            return Ok(None);
        }
        let mut closed = ClosedHost {
            extras: BTreeSet::new(),
            continuations: Vec::new(),
        };
        let mut visited = BTreeSet::from([host]);
        let mut pending = vec![host];
        while let Some(face) = pending.pop() {
            let hosted = self.face_at(face as usize);
            if hosted.has_isolated {
                return Ok(None);
            }
            for &dart in &hosted.darts {
                if contour.contains(&dart) {
                    continue;
                }
                let atom = self.atom(dart);
                if !closed.extras.insert(atom) {
                    continue;
                }
                if !self.confined_atom(atom, grid, literal)? {
                    return Ok(None);
                }
                let other = self.left_face(dart.twin());
                // A detached original component may add a sewn face. Cross it
                // only through completely accounted, independently removed uses
                // confined to the same cell. All its hosted incidences are owed.
                if self.full.owners(atom).iter().all(|&(root, _)| {
                    let root = root as usize;
                    retired(root) && matches!(LineWord::at(words, root), LineWord::Dropped)
                }) {
                    if other == 0 {
                        return Ok(None);
                    }
                    if visited.insert(other) {
                        pending.push(other);
                    }
                    continue;
                }
                if other == face {
                    if !self.full.owners(atom).iter().all(|&(root, _)| {
                        let root = root as usize;
                        source.source_ring_at(root).is_none()
                            && matches!(LineWord::at(words, root), LineWord::Dropped)
                    }) {
                        return Ok(None);
                    }
                } else {
                    if face != host {
                        return Ok(None);
                    }
                    let Some(root) = continuation(dart) else {
                        return Ok(None);
                    };
                    closed.continuations.push(self.range(source, dart, root)?);
                    contour.insert(dart);
                }
            }
        }
        let Some(&first) = contour.first() else {
            return Ok(None);
        };
        let mut dart = first;
        for step in 1..=contour.len() {
            if !contour.contains(&dart) {
                return Ok(None);
            }
            dart = SewnDart(self.cells.successor(dart.0));
            if (dart == first) != (step == contour.len()) {
                return Ok(None);
            }
        }
        Ok(Some(closed))
    }
}
