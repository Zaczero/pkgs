//! Coverage cleaning and recipient-scoped publication on encoded cells.
//!
//! Original row support is composed before ownership. One labelled traversal
//! publishes shared interfaces with identical native coordinates; each recipient
//! resolves only its original source records.

use super::ordinates::ResolvedNodeOrdinates;
use super::{
    CoordinateAxes, ExactPartition, ExactSourceInventory, GeometryErrorKind, KeptNodes, NodeParts,
    ResolvedNodePoints, bucket_axes, with_axes,
};
#[cfg(test)]
use crate::geometry::graph::CellTopology as _;
use crate::geometry::ordinates::SourceArcContext;
use crate::geometry::{CoordSeq, CoverageOverlapRule, Polygon, Result, Ring, Shape};

/// Recipient scratch uses the exact node roster that issued the published parts.
#[expect(
    clippy::indexing_slicing,
    reason = "only attributed nodes from this retained partition reach its node-sized scratch"
)]
const fn resolved_slot(
    ordinates: &mut [ResolvedNodeOrdinates],
    node: super::NodeId,
) -> &mut ResolvedNodeOrdinates {
    &mut ordinates[node.0 as usize]
}

impl ExactSourceInventory {
    /// Clean the complete encoded operand inventory into one row per recipient.
    pub(in crate::geometry) fn coverage_clean_rows<M: crate::geometry::ChartMetric>(
        &self,
        partition: &mut ExactPartition<'_>,
        row_areas: &impl Fn(&crate::crs::ResolvedMetric) -> Result<Vec<f64>>,
        gap_width: f64,
        overlaps: CoverageOverlapRule,
        measurement: &crate::geometry::CoverageMetricAccess<'_>,
        row_axes: &[CoordinateAxes],
        context: &SourceArcContext<'_, '_, M>,
        budget: &mut crate::geometry::ExpansionBudget,
    ) -> Result<Vec<Shape>> {
        let row_count = self.operand_count();
        if row_axes.len() != row_count {
            return Err(GeometryErrorKind::Invalid(
                "coverage row metadata is out of sync with source operands".into(),
            )
            .into());
        }
        partition.kept_nodes = KeptNodes::All;
        let drawing = super::retained::RetainedDrawing::build(partition, "coverage_clean", budget)?;
        let support = drawing.row_support(self, partition, false, &mut crate::work::Unmetered)?;
        let owners =
            drawing.coverage_owners(&support, row_areas, gap_width, overlaps, measurement)?;
        let node_parts = drawing.coverage_parts(&owners, row_count)?;
        drop((support, owners));
        #[cfg(test)]
        super::metrics::update(|metrics| {
            metrics.topology_halfedges = drawing.cells.span_count().wrapping_mul(2);
            metrics.global_faces = drawing.cells.face_count();
            let mut nodes = node_parts
                .iter()
                .flat_map(NodeParts::nodes)
                .collect::<Vec<_>>();
            nodes.sort_unstable_by_key(|node| node.0);
            nodes.dedup();
            metrics.publication_nodes = nodes.len();
        });
        let embedding = super::embedding::Embedding::from_retained(partition, drawing);
        let all_axes = row_axes
            .iter()
            .fold(CoordinateAxes::XY, |axes, &row| axes.union(row));
        let attributed = all_axes.has_z() || all_axes.has_m();
        let mut ordinates = if attributed {
            vec![None; partition.node_count()]
        } else {
            Vec::new()
        };
        let mut scratch = super::ordinates::SourceRecordScratch::new(self, partition, all_axes);
        let mut live = Vec::new();
        let mut outputs = Vec::with_capacity(row_count);
        debug_assert_eq!(node_parts.len(), row_axes.len());
        for (row, (parts, &axes)) in node_parts.into_iter().zip(row_axes).enumerate() {
            live.clear();
            let has_ordinates = axes.has_z() || axes.has_m();
            if has_ordinates {
                live.extend(parts.nodes());
                live.sort_unstable_by_key(|node| node.0);
                live.dedup();
                for &node in &live {
                    let value = self.resolve_node_ordinates(
                        partition,
                        &embedding,
                        node,
                        axes,
                        context,
                        Some(u32::try_from(row).expect("admitted coverage row")),
                        &mut scratch,
                    )?;
                    *resolved_slot(&mut ordinates, node) = Some(value);
                }
            }
            {
                let by_node = ResolvedNodePoints::from_borrowed_embedding(
                    &embedding,
                    has_ordinates.then_some(ordinates.as_slice()),
                );
                outputs.push(Self::coverage_shape_from_node_parts(parts, &by_node, axes)?);
            }
            for &node in &live {
                *resolved_slot(&mut ordinates, node) = None;
            }
        }
        #[cfg(test)]
        super::metrics::update(|metrics| metrics.published_rows = outputs.len());
        Ok(outputs)
    }

    pub(super) fn coverage_shape_from_node_parts(
        parts: NodeParts,
        by_node: &ResolvedNodePoints,
        declared_axes: CoordinateAxes,
    ) -> Result<Shape> {
        debug_assert!(parts.points.is_empty() && parts.lines.is_empty());
        if parts.polygons.is_empty() {
            return Ok(Shape::typed_empty(
                crate::geometry::GeometryKind::Polygon,
                declared_axes,
            ));
        }
        if !declared_axes.has_z() && !declared_axes.has_m() {
            return Ok(Shape::narrow_polygons(
                CoordinateAxes::XY,
                super::polygons_from_xy_nodes(parts.polygons, by_node.coordinates())?,
            ));
        }
        let axes = bucket_axes(
            parts
                .polygons
                .iter()
                .flat_map(|polygon| polygon.iter().flatten().copied()),
            by_node,
            declared_axes,
            false,
            "coverage_clean",
        )?;
        let xy = by_node.coordinates();
        let mut polygons = Vec::with_capacity(parts.polygons.len());
        for polygon in parts.polygons {
            let mut rings = Vec::with_capacity(polygon.len());
            for ring in polygon {
                let mut points = Vec::with_capacity(ring.len());
                for node in ring {
                    let point = by_node
                        .get(node, super::embedding::Embedding::xy_at(xy, node))
                        .ok_or_else(|| {
                            GeometryErrorKind::Invalid(
                                "coverage output lost an encoded node".into(),
                            )
                        })?;
                    points.push(with_axes(point, axes));
                }
                rings.push(Ring::try_from_closed(CoordSeq::try_from_points(&points)?)?);
            }
            let mut rings = rings.into_iter();
            let shell = rings.next().expect("coverage polygon has a shell");
            let mut holes = Vec::with_capacity(rings.size_hint().0);
            holes.extend(rings);
            polygons.push(Polygon::new(shell, holes));
        }
        Ok(Shape::narrow_polygons(axes, polygons))
    }
}
