//! Canonical physical node/edge incidence with directed occurrence provenance.
//!
//! One sorted index retains directed occurrences while grouping shared physical
//! endpoints. Semantic and computational drawings instantiate this same owner
//! separately; their occurrence namespaces and source ownership never mix.

use std::ops::Range;

/// Dimension of one canonical native atom.
#[derive(Clone, Copy, Debug)]
pub(super) enum AtomGeometry {
    /// A degenerate original fragment or explicit source point.
    Point(u32),
    /// A nondegenerate edge in increasing native vertex-ID order.
    Span([u32; 2]),
}

impl AtomGeometry {
    /// Native global vertices incident to this atom.
    pub(super) const fn nodes(&self) -> &[u32] {
        match self {
            Self::Point(node) => std::slice::from_ref(node),
            Self::Span(nodes) => nodes,
        }
    }
}

/// One canonical atom and the directed native occurrences that produced it.
pub(super) struct Atom {
    /// Canonical dimension and native global vertex identities.
    pub(super) geometry: AtomGeometry,
    /// Computational chart membership, never operand occupancy. Zero on the
    /// semantic drawing; its carrier subdivisions own chart assignment.
    pub(super) faces: u16,
    /// Range in the owning occurrence bank, bounded by its admitted u32 count.
    occurrences: Range<u32>,
}

/// Canonical incidence and directed occurrences in one frozen drawing.
pub(super) struct NativeAtoms {
    atoms: Vec<Atom>,
    /// Native output-edge ordinals, grouped by canonical endpoint identities.
    occurrences: Vec<u32>,
}

impl NativeAtoms {
    /// Combine directed duplicates while retaining every native source occurrence.
    #[expect(
        clippy::indexing_slicing,
        reason = "the native edge count issues all grouping ordinals"
    )]
    pub(super) fn build(graph: &gometry_spherical_sys::ConstructionGraph) -> Self {
        let edges = graph.edges();
        let count = u32::try_from(edges.len()).expect("S2 publishes a signed-int32 edge count");
        Self::grouped(count, |index| edges[index as usize].endpoints, |_| 0)
    }

    /// Import settled endpoint incidence, including representation-only cube cuts.
    ///
    /// The producer has already settled geometric contacts into endpoint IDs.
    /// This groups declared aliases and directed uses; it performs no geometric
    /// intersection discovery or coordinate publication.
    pub(super) fn from_known(edges: &[[u32; 2]], masks: &[u16]) -> crate::error::Result<Self> {
        Self::from_known_with_work(edges, masks, &mut crate::work::Unmetered)
    }

    /// Admit the bounded canonical endpoint grouping before allocating its index.
    #[expect(
        clippy::indexing_slicing,
        reason = "the admitted edge count bounds both aligned input columns"
    )]
    pub(super) fn from_known_with_work(
        edges: &[[u32; 2]],
        masks: &[u16],
        work: &mut impl crate::work::Work,
    ) -> crate::error::Result<Self> {
        if edges.len() != masks.len() {
            return Err(crate::geometry::GeometryErrorKind::message(
                "known spherical edges and chart masks have different lengths",
            ));
        }
        let count =
            u32::try_from(edges.len()).map_err(|_| crate::error::ResourceError::SizeOverflow)?;
        let levels = count.bit_width() as usize;
        // The admitted count has at most 32 significant bits.
        work.charge_product_into_error(edges.len(), levels.wrapping_add(4))?;
        Ok(Self::grouped(
            count,
            |index| edges[index as usize],
            |index| masks[index as usize],
        ))
    }

    fn grouped(count: u32, edge: impl Fn(u32) -> [u32; 2], face_mask: impl Fn(u32) -> u16) -> Self {
        let endpoints = |index: u32| {
            let [a, b] = edge(index);
            [a.min(b), a.max(b)]
        };
        let mut occurrences = (0..count).collect::<Vec<_>>();
        occurrences.sort_unstable_by_key(|&index| endpoints(index));
        let groups = || occurrences.chunk_by(|&a, &b| endpoints(a) == endpoints(b));
        let mut atoms = Vec::with_capacity(groups().count());
        let mut start = 0_u32;
        for group in groups() {
            let first = *group.first().expect("an occurrence group is nonempty");
            let [a, b] = endpoints(first);
            // The disjoint groups partition the admitted u32-length vector.
            let end = start.wrapping_add(group.len() as u32);
            atoms.push(Atom {
                geometry: if a == b {
                    AtomGeometry::Point(a)
                } else {
                    AtomGeometry::Span([a, b])
                },
                faces: group.iter().fold(0, |mask, &index| mask | face_mask(index)),
                occurrences: start..end,
            });
            start = end;
        }
        Self { atoms, occurrences }
    }

    /// Canonical atoms in endpoint-ID order.
    pub(super) fn atoms(&self) -> &[Atom] {
        &self.atoms
    }

    /// Read an atom ID admitted by this canonical bank.
    #[expect(
        clippy::indexing_slicing,
        reason = "admitted atom IDs address their canonical bank"
    )]
    pub(super) fn atom(&self, id: usize) -> &Atom {
        &self.atoms[id]
    }

    /// Native directed occurrences belonging to this table's atom.
    #[expect(
        clippy::indexing_slicing,
        reason = "grouping records adjacent ranges in this exact occurrence bank"
    )]
    pub(super) fn occurrences(&self, atom: &Atom) -> &[u32] {
        let Range { start, end } = atom.occurrences;
        &self.occurrences[start as usize..end as usize]
    }

    /// Degenerate source atom at this site, independent of incident spans.
    pub(super) fn point_at(&self, node: u32) -> Option<usize> {
        self.atoms
            .binary_search_by_key(&[node, node], |atom| match atom.geometry {
                AtomGeometry::Point(node) => [node, node],
                AtomGeometry::Span(nodes) => nodes,
            })
            .ok()
    }
}

crate::heapless!(Atom);

impl crate::HeapSize for NativeAtoms {
    fn heap_bytes(&self) -> usize {
        self.atoms
            .heap_bytes()
            .saturating_add(self.occurrences.heap_bytes())
    }
}
