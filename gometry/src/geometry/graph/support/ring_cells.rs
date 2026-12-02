//! Retained graph sites and spans contributed by each original ring.
//!
//! A collapsed ring can contribute an isolated site without a span. Both
//! dimensions share the original ring ordinal and are deduplicated before
//! residual shell/hole support is composed.

#[derive(Clone, Default)]
pub(in crate::geometry) struct RingCells {
    /// Retained span IDs, in increasing order after publication.
    pub(in crate::geometry) spans: Vec<usize>,
    /// Retained physical node IDs, in increasing order after publication.
    pub(in crate::geometry) nodes: Vec<u32>,
}

/// Collect occurrences in the original ring namespace of one retained drawing.
pub(in crate::geometry) struct RingCellBuilder(Vec<RingCells>);

impl RingCellBuilder {
    /// Enroll every original ring, including those without retained cells.
    pub(in crate::geometry) fn new(count: usize) -> Self {
        Self(vec![RingCells::default(); count])
    }

    /// Record one retained boundary span and its physical ends.
    pub(in crate::geometry) fn record_span(&mut self, ring: usize, span: usize, ends: [u32; 2]) {
        let row = self.ring_mut(ring);
        row.spans.push(span);
        row.nodes.extend(ends);
    }

    /// Record a site even when no proper original span survived.
    pub(in crate::geometry) fn record_node(&mut self, ring: usize, node: u32) {
        self.ring_mut(ring).nodes.push(node);
    }

    #[expect(
        clippy::indexing_slicing,
        reason = "each original carrier names a ring in the enrolled source roster"
    )]
    fn ring_mut(&mut self, ring: usize) -> &mut RingCells {
        &mut self.0[ring]
    }

    /// Publish sorted, unique cell lists for each admitted source ring.
    pub(in crate::geometry) fn finish(mut self) -> RingCellSupport {
        for row in &mut self.0 {
            row.spans.sort_unstable();
            row.spans.dedup();
            row.nodes.sort_unstable();
            row.nodes.dedup();
        }
        RingCellSupport(self.0)
    }
}

/// Sorted and unique cell contributions, in original ring order.
pub(in crate::geometry) struct RingCellSupport(Vec<RingCells>);

impl RingCellSupport {
    pub(in crate::geometry) fn iter(&self) -> std::slice::Iter<'_, RingCells> {
        self.0.iter()
    }

    /// Cells of an admitted source ring, not a drawn ring ordinal.
    #[expect(
        clippy::indexing_slicing,
        reason = "source polygon shell IDs name enrolled original ring rows"
    )]
    pub(in crate::geometry) fn ring(&self, ring: usize) -> &RingCells {
        &self.0[ring]
    }
}
