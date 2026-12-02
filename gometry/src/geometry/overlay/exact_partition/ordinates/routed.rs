//! Source attribution at actual sites of the retained straight-line drawing.
//!
//! Incidence supplies eligible edges and intervals. Original endpoint images
//! bind literal records. Other contributors use their unique exact Cartesian event
//! when available, otherwise their interval-clamped projection.

use super::super::retained::RetainedDrawing;
use super::{
    ChartMetric, CoordinateAxes, ExactPartition, ExactSourceInventory, MOrdinate, NodeId,
    OriginalValueId, OriginalValueSite, Result, SourceArcContext, SourceRecordScratch, ZOrdinate,
};

impl ExactSourceInventory {
    #[expect(
        clippy::indexing_slicing,
        reason = "retained sites and source uses belong to the admitted partition and inventory"
    )]
    pub(super) fn resolve_routed_node_ordinates<M: ChartMetric>(
        &self,
        partition: &ExactPartition<'_>,
        drawing: &RetainedDrawing,
        node: NodeId,
        axes: CoordinateAxes,
        context: &SourceArcContext<'_, '_, M>,
        source_scope: Option<u32>,
        scratch: &mut SourceRecordScratch,
    ) -> Result<(ZOrdinate, MOrdinate)> {
        scratch.begin(drawing.original_nodes_at(node), source_scope);
        scratch.routed_sources.clear();
        for span in drawing.source_spans_at(node) {
            for &(source, _) in partition.owners(span) {
                if source_scope.is_none_or(|row| self.source_operand(source as usize) == row) {
                    scratch.routed_sources.push((source, span));
                }
            }
        }
        scratch.routed_sources.sort_unstable();
        scratch.routed_sources.dedup();
        for sources in scratch.routed_sources.chunk_by(|a, b| a.0 == b.0) {
            let source = sources[0].0;
            let segment = self.source_segments[source as usize];
            let Some((_, owner)) = self.source_catalog.original_edge_path(source as usize) else {
                continue;
            };
            let endpoints = drawing.endpoint_images(partition, node, segment)?;
            if endpoints.into_iter().any(|known| known) {
                for (end, known) in endpoints.into_iter().enumerate() {
                    if known {
                        scratch.values.push(
                            self.source_catalog
                                .original_vertex_value(OriginalValueId {
                                    record: owner.record,
                                    site: OriginalValueSite::Vertex(
                                        owner.endpoint_vertex(source as usize, end == 1),
                                    ),
                                })
                                .expect("bound original endpoint retains its record"),
                        );
                    }
                }
                continue;
            }
            let spans = || sources.iter().map(|&(_, span)| span);
            let event = if matches!(context.domain(), crate::geometry::TopologyDomain::Cartesian) {
                drawing.source_event_parameter(partition, node, segment, spans())?
            } else {
                None
            };
            let parameter = match event {
                Some(parameter) => parameter,
                None => drawing.source_parameter(partition, node, segment, spans())?,
            };
            if let Some(value) = self.exact_source_sample(source, &parameter, axes, context)? {
                scratch.values.push(value);
            }
        }
        scratch.finish(self, axes)
    }
}
