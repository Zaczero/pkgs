//! Geometry-only access to the existing exact chart noder.
//!
//! Original inventories and derived interval proxies use the same cut/contact
//! machinery. Input ordinals identify geometry here; original records, selected
//! sides and row membership remain outside this boundary.

use super::{
    ExactChartPiece, ExactChartPoint, ExactGeographicChartInventory, NodedExactChart, SourceEdgeId,
    source_chart_point,
};
use crate::error::Result;
use crate::geographic::GeographicFrame;
use crate::geometry::ExpansionBudget;
use crate::work::Work;

/// Admitted chart input geometry, independently of original record ownership.
pub(super) trait ChartNodingSource {
    /// Dense input-edge ordinal domain.
    fn edge_count(&self) -> usize;
    /// Canonical chart ports of one input edge, before derived contact noding.
    fn edge_points(&self, edge: SourceEdgeId) -> [ExactChartPoint; 2];
    /// Explicit input point ordinal domain.
    fn point_count(&self) -> usize;
    /// Canonical admitted chart position of an explicit input point.
    fn point(&self, point: usize) -> ExactChartPoint;
}

/// One invocation's frame, prescribed pieces and original/derived geometry view.
pub(super) struct ChartNoder<'a, S: ChartNodingSource> {
    /// The input pieces' admitted native angular frame.
    pub(super) frame: GeographicFrame,
    /// Continuous chart pieces, with their native input ordinal and interval.
    pub(super) pieces: &'a [ExactChartPiece],
    /// Geometry lookup only; this owner never resolves original fields.
    pub(super) source: &'a S,
}

/// Native construction growth and proof-only comparison work have distinct owners.
pub(super) trait NodingGrowth {
    /// Account for actual generated native construction, when this invocation
    /// produces a source rather than temporary comparison/representation guards.
    fn charge_generated(&mut self, count: usize) -> Result<()>;
}

impl NodingGrowth for ExpansionBudget {
    fn charge_generated(&mut self, count: usize) -> Result<()> {
        Self::add(self, count).map(|_| ())
    }
}

/// Temporary comparison/known-incidence cuts are not published feature records.
pub(super) struct ProofNodingGrowth;

impl NodingGrowth for ProofNodingGrowth {
    fn charge_generated(&mut self, _count: usize) -> Result<()> {
        Ok(())
    }
}

impl ChartNodingSource for ExactGeographicChartInventory {
    fn edge_count(&self) -> usize {
        self.edges.len()
    }

    fn edge_points(&self, edge: SourceEdgeId) -> [ExactChartPoint; 2] {
        self.source_edge_points(edge)
            .map(|point| source_chart_point(self.frame, point))
    }

    fn point_count(&self) -> usize {
        self.source_catalog.points.len()
    }

    fn point(&self, point: usize) -> ExactChartPoint {
        source_chart_point(
            self.frame,
            self.source_catalog.admitted_point_record(point).point,
        )
    }
}

impl ExactGeographicChartInventory {
    /// Lend original geometry without copying its catalog or coordinate records.
    fn noder(&self) -> ChartNoder<'_, Self> {
        ChartNoder {
            frame: self.frame,
            pieces: &self.pieces,
            source: self,
        }
    }

    /// Original construction keeps its native generated-record accounting.
    pub(in crate::geometry::topology) fn node_with_work<W: Work>(
        &self,
        budget: &mut ExpansionBudget,
        work: &mut W,
    ) -> Result<NodedExactChart> {
        self.noder().node_with_work(budget, work)
    }

    /// Import only already-prescribed original pieces for incidence verification.
    pub(in crate::geometry::topology) fn known_pieces_with_work(
        &self,
        work: &mut impl Work,
    ) -> Result<NodedExactChart> {
        self.noder().known_pieces_with_work(work)
    }

    /// Preserve the original source-carrier growth baseline.
    pub(in crate::geometry::topology) fn distinct_source_piece_count_with_work<W: Work>(
        &self,
        work: &mut W,
    ) -> Result<usize> {
        self.noder().distinct_source_piece_count_with_work(work)
    }
}
