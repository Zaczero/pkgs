//! Native-node correspondence in the original event bank's order.
//!
//! A new drawing needs its own correspondence. Sparse observations may be
//! recorded as its words are checked; host review requires a complete image.

/// One optional observation slot per event of the original graph.
pub(in crate::geometry::topology::spherical) struct NodeImageSlots(Vec<Option<u32>>);

impl NodeImageSlots {
    pub(in crate::geometry::topology::spherical) fn new(events: usize) -> Self {
        Self(vec![None; events])
    }

    /// Bind an original event to a native event and return its prior observation.
    #[expect(
        clippy::indexing_slicing,
        reason = "the original event bank issues the original slot"
    )]
    pub(in crate::geometry::topology::spherical) fn replace(
        &mut self,
        original: usize,
        native: u32,
    ) -> Option<u32> {
        self.0[original].replace(native)
    }

    /// Number of original events, including unobserved slots.
    pub(in crate::geometry::topology::spherical) const fn len(&self) -> usize {
        self.0.len()
    }

    /// Publish only after each original event has an observed image.
    pub(in crate::geometry::topology::spherical) fn finish(self) -> Option<NodeImages> {
        self.0
            .into_iter()
            .collect::<Option<Vec<_>>>()
            .map(NodeImages)
    }

    /// Read observations through an admitted quotient in original event order.
    /// An unobserved representative still leaves the correspondence unresolved.
    pub(in crate::geometry::topology::spherical) fn finish_aliased(
        self,
        representatives: &[usize],
    ) -> Option<NodeImages> {
        debug_assert_eq!(self.0.len(), representatives.len());
        representatives
            .iter()
            .map(|&id| self.0.get(id).copied().flatten())
            .collect::<Option<Vec<_>>>()
            .map(NodeImages)
    }
}

/// The native event of every original event, in original event order.
pub(in crate::geometry::topology::spherical) struct NodeImages(Vec<u32>);

impl NodeImages {
    /// Resolve an ordinal from the corresponding original graph.
    #[expect(
        clippy::indexing_slicing,
        reason = "the completed rows cover every original event ID"
    )]
    pub(in crate::geometry::topology::spherical) fn image(&self, original: u32) -> u32 {
        self.0[original as usize]
    }

    pub(in crate::geometry::topology::spherical) fn iter(
        &self,
    ) -> impl ExactSizeIterator<Item = u32> + '_ {
        self.0.iter().copied()
    }
}
