//! Original-source trace binding on the encoded subdivision drawing.
//!
//! Current source edge IDs map to retained original-root traces once. Geometry
//! remains with the drawing; this owner resolves tagged source parameters and
//! shares vertex-only donors across all recipient walks.

use super::{
    ExactPartition, ExactRational, ExactSourceInventory, GeometryErrorKind, NodeId, NodeParts,
    Range, ResourceError, Result, RootRequest, SourceLineRun, SourceTrace, TraceParameter, Work,
};
use crate::geometry::overlay::exact_partition::retained::RetainedDrawing;

/// Source-scope-zero edges and their admitted trace windows.
pub(super) struct SubdivisionLineage<'a> {
    inventory: &'a ExactSourceInventory,
    traces: &'a [SourceTrace],
    /// Original trace binding of a current full source ID; clipping edges have none.
    by_source: Vec<Option<TraceEdge<'a>>>,
}

/// A trace and its admitted local edge travel together through node and edge projection.
#[derive(Clone, Copy)]
struct TraceEdge<'a> {
    /// Original path's immutable trace, borrowed for the subdivision.
    trace: &'a SourceTrace,
    /// Edge ordinal in that trace, not the partition's source ID.
    edge: usize,
}

impl<'a> SubdivisionLineage<'a> {
    pub(super) fn new(
        inventory: &'a ExactSourceInventory,
        ranges: &[Range<usize>],
        source_ids: &[usize],
        traces: &'a [SourceTrace],
    ) -> Result<Self> {
        if ranges.len() != traces.len() {
            return Err(
                GeometryErrorKind::Invalid("source paths and traces disagree".into()).into(),
            );
        }
        let mut by_source = vec![None; inventory.source_segments.len()];
        let mut next = 0_usize;
        for (range, trace) in ranges.iter().zip(traces) {
            if range.start != next || trace.edge_count() != range.len() {
                return Err(GeometryErrorKind::Invalid(
                    "source trace edge count differs from its path".into(),
                )
                .into());
            }
            for (edge, local) in range.clone().enumerate() {
                let source = *source_ids.get(local).ok_or_else(|| {
                    GeometryErrorKind::Invalid("source path omits an original edge".into())
                })?;
                if inventory.source_operands.get(source).copied() != Some(0) {
                    return Err(GeometryErrorKind::Invalid(
                        "source trace includes a clipping operand".into(),
                    )
                    .into());
                }
                #[expect(
                    clippy::indexing_slicing,
                    reason = "source operands and trace slots share the full segment census"
                )]
                let slot = &mut by_source[source];
                *slot = Some(TraceEdge { trace, edge });
            }
            next = range.end;
        }
        if next != source_ids.len() {
            return Err(GeometryErrorKind::Invalid(
                "source paths omit original trace edges".into(),
            )
            .into());
        }
        Ok(Self {
            inventory,
            traces,
            by_source,
        })
    }

    /// Is this issued partition edge from the traced operand rather than a cutter?
    fn is_original(&self, source: u32) -> bool {
        self.inventory.source_operand(source as usize) == 0
    }

    /// Trace binding for one issued source edge, if it belongs to the traced paths.
    #[expect(
        clippy::indexing_slicing,
        reason = "partition samples and contributors share the full source segment census"
    )]
    fn trace_edge(&self, source: usize) -> Option<TraceEdge<'a>> {
        self.by_source[source]
    }

    pub(super) fn node_requests<W: Work>(
        &self,
        partition: &ExactPartition<'_>,
        drawing: &RetainedDrawing,
        nodes: &[NodeId],
        work: &mut W,
    ) -> Result<Vec<Vec<RootRequest>>> {
        let mut requests = Vec::with_capacity(partition.node_count());
        requests.resize_with(partition.node_count(), Vec::new);
        let mut collapsed = partition
            .point_sources
            .iter()
            .filter(|&&(_, source)| self.is_original(source))
            .map(|&(node, source)| {
                let site = drawing.cells.graph.node_image(node.0);
                (
                    NodeId(drawing.cells.graph.representative(site)),
                    source as usize,
                )
            })
            .collect::<Vec<_>>();
        collapsed.sort_unstable_by_key(|&(node, source)| (node.0, source));
        collapsed.dedup();
        let mut contributors = Vec::new();
        let mut samples = std::collections::BTreeSet::new();
        for &node in nodes {
            work.charge_into_error(1)?;
            contributors.clear();
            samples.clear();
            for span in drawing.source_spans_at(node) {
                for &(source, _) in partition.owners(span) {
                    if self.is_original(source) {
                        contributors.push((source as usize, Some(span)));
                    }
                }
            }
            let first = collapsed.partition_point(|&(original, _)| original.0 < node.0);
            for &(_, source) in collapsed
                .iter()
                .skip(first)
                .take_while(|&&(original, _)| original == node)
            {
                contributors.push((source, None));
            }
            contributors.sort_unstable();
            contributors.dedup();
            for group in contributors.chunk_by(|a, b| a.0 == b.0) {
                let &[(source, _), ..] = group else {
                    unreachable!("contributor runs from chunk_by are nonempty");
                };
                let TraceEdge { trace, edge } = self.trace_edge(source).ok_or_else(|| {
                    GeometryErrorKind::Invalid("original source edge has no retained trace".into())
                })?;
                #[expect(
                    clippy::indexing_slicing,
                    reason = "this contributor has a trace binding in the shared source census"
                )]
                let segment = self.inventory.source_segments[source];
                let known = drawing.endpoint_images(partition, node, segment)?;
                #[expect(
                    clippy::indexing_slicing,
                    reason = "the request table covers all canonical nodes issued by this partition"
                )]
                let row = &mut requests[node.0 as usize];
                if known[0] || known[1] {
                    for (endpoint, known) in known.into_iter().enumerate() {
                        if known {
                            let parameter = TraceParameter::Retained(if endpoint == 0 {
                                ExactRational::zero()
                            } else {
                                ExactRational::one()
                            });
                            trace.append_unique_requests_at_parameter(
                                edge,
                                &parameter,
                                row,
                                &mut samples,
                                work,
                            )?;
                        }
                    }
                } else {
                    let parameter = TraceParameter::Projected(drawing.source_parameter(
                        partition,
                        node,
                        segment,
                        group.iter().filter_map(|&(_, span)| span),
                    )?);
                    trace.append_unique_requests_at_parameter(
                        edge,
                        &parameter,
                        row,
                        &mut samples,
                        work,
                    )?;
                }
            }
        }
        Ok(requests)
    }

    /// Trace actual polygon edges and bind all native vertex donors once.
    pub(super) fn polygon_traces<W: Work>(
        &self,
        partition: &ExactPartition<'_>,
        drawing: &RetainedDrawing,
        parts: &[NodeParts],
        roles: &[Vec<Vec<Vec<bool>>>],
        requests: &[Vec<RootRequest>],
        work: &mut W,
    ) -> Result<Vec<Vec<SourceTrace>>> {
        if parts.len() != roles.len() {
            return Err(GeometryErrorKind::Invalid(
                "polygon trace recipients and edge roles disagree".into(),
            )
            .into());
        }
        let mut rows = Vec::new();
        let mut walks = Vec::new();
        let mut counts = Vec::with_capacity(parts.len());
        let mut source_scratch = Vec::new();
        for (part, roles) in parts.iter().zip(roles) {
            if part.polygons.len() != roles.len() {
                return Err(GeometryErrorKind::Invalid(
                    "polygon trace parts and edge roles disagree".into(),
                )
                .into());
            }
            let first = walks.len();
            for (polygon, roles) in part.polygons.iter().zip(roles) {
                if polygon.len() != roles.len() {
                    return Err(GeometryErrorKind::Invalid(
                        "polygon trace rings and edge roles disagree".into(),
                    )
                    .into());
                }
                for (ring, roles) in polygon.iter().zip(roles) {
                    if roles.len() != ring.len().saturating_sub(1) {
                        return Err(GeometryErrorKind::Invalid(
                            "polygon trace edges and roles disagree".into(),
                        )
                        .into());
                    }
                    for (&[start, end], &computed) in ring.array_windows::<2>().zip(roles) {
                        let mut row = Vec::new();
                        if !computed {
                            for sample in drawing.edge_samples(
                                partition,
                                start,
                                end,
                                &self.inventory.source_segments,
                                &mut source_scratch,
                            )? {
                                let (source, [start, end]) = sample?;
                                if let Some(TraceEdge { trace, edge }) =
                                    self.trace_edge(source as usize)
                                {
                                    trace.append_edge_ranges(edge, &start, &end, &mut row, work)?;
                                }
                            }
                        }
                        rows.push(row);
                    }
                    walks.push(ring.iter().map(|node| node.0).collect());
                }
            }
            counts.push(walks.len().wrapping_sub(first));
        }
        split_traces(
            SourceTrace::from_network_rows(rows, walks, requests, work)?,
            &counts,
        )
    }

    /// Preserve source-order edge maps while sharing junction-only donors.
    pub(super) fn line_traces<W: Work>(
        &self,
        parts: &[Vec<SourceLineRun>],
        requests: &[Vec<RootRequest>],
        work: &mut W,
    ) -> Result<Vec<Vec<SourceTrace>>> {
        let mut rows = Vec::new();
        let mut walks = Vec::new();
        let mut counts = Vec::with_capacity(parts.len());
        for runs in parts {
            counts.push(runs.len());
            for run in runs {
                if run.trace_slices.len() != run.nodes.len().saturating_sub(1) {
                    return Err(GeometryErrorKind::Invalid(
                        "source run vertices and trace slices disagree".into(),
                    )
                    .into());
                }
                let trace = self.traces.get(run.member).ok_or_else(|| {
                    GeometryErrorKind::Invalid("source run trace member is unknown".into())
                })?;
                for (edge, start, end) in &run.trace_slices {
                    let mut row = Vec::new();
                    trace.append_edge_ranges(*edge, start, end, &mut row, work)?;
                    rows.push(row);
                }
                walks.push(run.nodes.iter().map(|node| node.0).collect());
            }
        }
        split_traces(
            SourceTrace::from_network_rows(rows, walks, requests, work)?,
            &counts,
        )
    }
}

fn split_traces(traces: Vec<SourceTrace>, counts: &[usize]) -> Result<Vec<Vec<SourceTrace>>> {
    let total = counts.iter().try_fold(0_usize, |sum, &count| {
        sum.checked_add(count).ok_or(ResourceError::SizeOverflow)
    })?;
    if total != traces.len() {
        return Err(GeometryErrorKind::Invalid(
            "shared trace frame has the wrong recipient count".into(),
        )
        .into());
    }
    let mut traces = traces.into_iter();
    Ok(counts
        .iter()
        .map(|&count| traces.by_ref().take(count).collect())
        .collect())
}
