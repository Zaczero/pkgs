//! Selected Cartesian source cells and unresolved original-record bindings.
//!
//! The inventory outlives this owner. Construction and routing happen once;
//! conversion borrows their literal sites and actual contributor intervals.
//! No mapped candidate or attribute operation reconstructs source incidence.

use super::{ExactPartition, RetainedDrawing};
use crate::error::{ResourceError, Result};
use crate::geometry::embedding_completion::rounding::RoundedCells;
use crate::geometry::graph::support::{
    OriginalSupport, PolygonMembership, PolygonSupport, RowSupport,
};
use crate::geometry::graph::{CellSelection, CellTopology, SelectedLayout, selected_layout};
use crate::geometry::ordinates::{
    RequestRowInput, RootId, RootRequest, SourceParameterUncertainty,
};
use crate::geometry::overlay::exact_partition::{ExactSourceInventory, NodeId};
use crate::geometry::sources::SourceCatalog;
use crate::geometry::topology::TraceParameter;
use crate::geometry::{CoordinateAxes, ExactRational, ExpansionBudget, Point, XY};
use crate::work::Unmetered;

mod frozen;
pub(in crate::geometry) use frozen::FrozenPlanarComplex;

/// One original member's selected support on the canonical retained drawing.
pub(in crate::geometry) struct SelectedPlanarComplex<'inventory> {
    inventory: &'inventory ExactSourceInventory,
    partition: ExactPartition<'inventory>,
    drawing: RetainedDrawing,
    rows: RowSupport,
    polygons: Option<PolygonSupport>,
    /// Point and collapsed-edge roots keyed by their actual retained site.
    point_roots: Vec<(u32, RootId)>,
}

impl<'inventory> SelectedPlanarComplex<'inventory> {
    /// Charge mandatory native growth before any mapped positional refinement.
    pub(in crate::geometry) fn build(
        inventory: &'inventory ExactSourceInventory,
        operation: &'static str,
        budget: &mut ExpansionBudget,
    ) -> Result<Self> {
        Self::build_with_support::<false>(inventory, operation, budget)
    }

    /// Construct an original source with member support from the same sweep.
    pub(in crate::geometry) fn build_original(
        inventory: &'inventory ExactSourceInventory,
        operation: &'static str,
        budget: &mut ExpansionBudget,
    ) -> Result<Self> {
        Self::build_with_support::<true>(inventory, operation, budget)
    }

    fn build_with_support<const MEMBERS: bool>(
        inventory: &'inventory ExactSourceInventory,
        operation: &'static str,
        budget: &mut ExpansionBudget,
    ) -> Result<Self> {
        let partition = inventory.partition(budget)?;
        let drawing = RetainedDrawing::build(&partition, operation, budget)?;
        let (rows, polygons) = if MEMBERS {
            let OriginalSupport { rows, polygons } =
                drawing.original_support(inventory, &partition, false, &mut Unmetered)?;
            (rows, Some(polygons))
        } else {
            (
                drawing.row_support(inventory, &partition, false, &mut Unmetered)?,
                None,
            )
        };
        let graph = &drawing.cells.graph;
        let mut point_roots = Vec::with_capacity(
            partition
                .point_sources
                .len()
                .wrapping_add(partition.point_nodes.len()),
        );
        for &(node, source) in &partition.point_sources {
            point_roots.push((graph.node_image(node.0), RootId::from_index(source)));
        }
        let mut original_points = inventory
            .source_catalog
            .points
            .iter()
            .enumerate()
            .map(|(point, record)| {
                let root = inventory
                    .source_catalog
                    .edge_count()
                    .checked_add(point)
                    .ok_or(ResourceError::SizeOverflow)?;
                Ok((
                    (record.record, record.vertex),
                    RootId::from_index(
                        u32::try_from(root).map_err(|_| ResourceError::SizeOverflow)?,
                    ),
                ))
            })
            .collect::<Result<Vec<_>>>()?;
        original_points.sort_unstable_by_key(|&(identity, _)| identity);
        for (&node, source) in partition
            .point_nodes
            .iter()
            .zip(&inventory.isolated_sources)
        {
            let identity = (source.record, source.vertex);
            let first = original_points.partition_point(|&(key, _)| key < identity);
            let site = graph.node_image(node.0);
            point_roots.extend(
                original_points
                    .split_at(first)
                    .1
                    .iter()
                    .take_while(|&&(key, _)| key == identity)
                    .map(|&(_, root)| (site, root)),
            );
        }
        point_roots.sort_unstable_by_key(|&(site, root)| (site, root));
        point_roots.dedup();
        Ok(Self {
            inventory,
            partition,
            drawing,
            rows,
            polygons,
            point_roots,
        })
    }

    /// Native cells, including their producer-established exterior face zero.
    pub(in crate::geometry) const fn cells(&self) -> &RoundedCells {
        &self.drawing.cells
    }

    /// Borrow row labels attached to this same canonical drawing.
    pub(in crate::geometry) const fn row_support(&self) -> &RowSupport {
        &self.rows
    }

    /// Original record owner; values have not been transported or averaged.
    pub(in crate::geometry) const fn sources(&self) -> &SourceCatalog {
        &self.inventory.source_catalog
    }

    /// Literal native XY in the cell owner's site namespace.
    pub(in crate::geometry) fn node(&self, node: u32) -> Point {
        self.drawing.cells.graph.site_xy(node).point()
    }

    /// Original incidence geometry before an output frame narrows constructed XY.
    ///
    /// The native node ID resolves to this construction's existing representative.
    /// This lends the same geometric event retained by `FrozenPlanarComplex`,
    /// without replacing it with a field projection or a rounded witness.
    pub(in crate::geometry) fn exact_node(&self, node: u32) -> Result<[ExactRational; 2]> {
        let original = self.representative(node);
        if self.partition.is_stored(original) {
            let point = self.node(node);
            return Ok([
                ExactRational::from_f64(point.x),
                ExactRational::from_f64(point.y),
            ]);
        }
        let homogeneous = self.partition.exact(original)?;
        let [x, y, denominator] = homogeneous.as_ref();
        Ok([
            ExactRational::new(x.clone(), denominator.clone())?,
            ExactRational::new(y.clone(), denominator.clone())?,
        ])
    }

    /// Occupied faces, residual curves and points for this original member.
    pub(in crate::geometry) fn selected_layout(&self) -> SelectedLayout {
        selected_layout(
            self.cells(),
            &CellSelection::overlay(&self.rows, crate::geometry::OverlayOp::Union),
        )
    }

    /// Original selected cells, before a prescribed source-window restriction.
    pub(in crate::geometry) fn conversion_selection(&self) -> CellSelection {
        CellSelection::overlay(&self.rows, crate::geometry::OverlayOp::Union)
    }

    /// Closed support of one original polygon, before feature-row union.
    ///
    /// `None` means the row-only constructor did not request this product;
    /// an original polygon with Empty support still returns a selection.
    pub(in crate::geometry) fn conversion_polygon_selection(
        &self,
        polygon: usize,
    ) -> Option<CellSelection> {
        self.polygons.as_ref().map(|polygons| {
            polygons.selection(&self.rows, polygon, self.sources().polygon_row(polygon))
        })
    }

    /// Borrow the prepared original-member arena in this native cell namespace.
    pub(in crate::geometry) fn conversion_polygon_support(&self) -> Option<PolygonMembership<'_>> {
        self.polygons
            .as_ref()
            .map(|polygons| polygons.membership(&self.rows, self.sources()))
    }

    /// One original recipient's support over the same canonical cells.
    pub(in crate::geometry) fn conversion_row_selection(&self, row: usize) -> CellSelection {
        CellSelection::row(&self.rows, row)
    }

    /// Selected relatively open original face in this member's native namespace.
    pub(in crate::geometry) fn face_selected(&self, face: u32) -> bool {
        self.rows.any_face(face)
    }

    /// Closed original support on one native span, including areal closure.
    pub(in crate::geometry) fn span_selected(&self, span: usize) -> bool {
        self.rows.any_span(span)
    }

    /// Closed original support at a native site, before dimensional absorption.
    pub(in crate::geometry) fn node_selected(&self, node: u32) -> bool {
        self.rows.any_node(node as usize)
    }

    fn representative(&self, site: u32) -> NodeId {
        NodeId(self.drawing.cells.graph.representative(site))
    }

    /// Original roots and allowed fractions behind one actual native span.
    ///
    /// The endpoints are exact local projections, retaining endpoint-image
    /// meaning. They are not parameters of a previously mapped target chord.
    pub(in crate::geometry) fn span_sources(
        &self,
        dart: u32,
    ) -> Result<Vec<(RootId, [TraceParameter; 2])>> {
        let nodes = self.cells().dart_nodes(dart);
        let [start, end] = nodes.map(|node| self.representative(node));
        let mut scratch = Vec::new();
        self.drawing
            .edge_samples(
                &self.partition,
                start,
                end,
                &self.inventory.source_segments,
                &mut scratch,
            )?
            .map(|sample| sample.map(|(source, interval)| (RootId::from_index(source), interval)))
            .collect()
    }

    /// Bind actual incident original records before any coordinate operation.
    ///
    /// Both original endpoints survive a collapsed edge. Other requests use the
    /// exact clamped projection over that contributor's retained intervals, with
    /// no invented endpoint preference at a generated zero or one.
    pub(in crate::geometry) fn node_requests(
        &self,
        nodes: &[u32],
        axes: CoordinateAxes,
    ) -> Result<Vec<RequestRowInput>> {
        let mut output = Vec::with_capacity(nodes.len());
        let mut contributors = Vec::<(RootId, Option<usize>)>::new();
        for &site in nodes {
            contributors.clear();
            let node = self.representative(site);
            for span in self.drawing.source_spans_at(node) {
                contributors.extend(
                    self.partition
                        .owners(span)
                        .iter()
                        .map(|&(source, _)| (RootId::from_index(source), Some(span))),
                );
            }
            let first = self.point_roots.partition_point(|&(node, _)| node < site);
            contributors.extend(
                self.point_roots
                    .split_at(first)
                    .1
                    .iter()
                    .take_while(|&&(node, _)| node == site)
                    .map(|&(_, root)| (root, None)),
            );
            contributors.sort_unstable();
            contributors.dedup();
            let mut requests = Vec::with_capacity(contributors.len());
            for group in contributors.chunk_by(|a, b| a.0 == b.0) {
                let [first, ..] = group else {
                    continue;
                };
                let root = first.0;
                let source = root.index();
                let Some(&segment) = self.inventory.source_segments.get(source) else {
                    requests.push(RootRequest::new_with_work(
                        root,
                        ExactRational::zero(),
                        &mut Unmetered,
                    )?);
                    continue;
                };
                let known = self
                    .drawing
                    .endpoint_images(&self.partition, node, segment)?;
                if known[0] || known[1] {
                    for (end, retained) in known.into_iter().enumerate() {
                        if retained {
                            requests.push(RootRequest::new_with_work(
                                root,
                                if end == 0 {
                                    ExactRational::zero()
                                } else {
                                    ExactRational::one()
                                },
                                &mut Unmetered,
                            )?);
                        }
                    }
                } else {
                    let parameter = self.drawing.source_parameter(
                        &self.partition,
                        node,
                        segment,
                        group.iter().filter_map(|&(_, span)| span),
                    )?;
                    requests.push(RootRequest::projected_with_work(
                        root,
                        parameter,
                        SourceParameterUncertainty::Exact,
                        &mut Unmetered,
                    )?);
                }
            }
            output.push(RequestRowInput { axes, requests });
        }
        Ok(output)
    }

    /// Literal endpoint pair of a canonical directed source span.
    pub(in crate::geometry) fn span_endpoints(&self, dart: u32) -> [XY; 2] {
        let nodes = self.cells().dart_nodes(dart);
        nodes.map(|node| self.drawing.cells.graph.site_xy(node))
    }
}

impl CellTopology for SelectedPlanarComplex<'_> {
    fn node_count(&self) -> usize {
        self.cells().node_count()
    }
    fn span_count(&self) -> usize {
        self.cells().span_count()
    }
    fn face_count(&self) -> usize {
        self.cells().face_count()
    }
    fn span_nodes(&self, span: usize) -> [u32; 2] {
        self.cells().span_nodes(span)
    }
    fn left_face(&self, dart: u32) -> u32 {
        self.cells().left_face(dart)
    }
    fn successor(&self, dart: u32) -> u32 {
        self.cells().successor(dart)
    }
    fn incident_darts(&self, node: u32) -> impl Iterator<Item = u32> + '_ {
        self.cells().incident_darts(node)
    }
    fn isolated_hosts(&self) -> impl Iterator<Item = (u32, u32)> + '_ {
        self.cells().isolated_hosts()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::geometry::ordinates::{RootEvaluationContext, RootEvaluationStates};
    use crate::geometry::{HasM, HasZ, SourceArcContext};

    #[test]
    fn native_crossing_keeps_unresolved_original_root_samples() {
        let shape =
            crate::io::parse_wkt("POLYGON Z ((0 0 0, 4 4 40, 0 4 80, 4 0 120, 0 0 0))").unwrap();
        let inventory = ExactSourceInventory::from_shapes(&[shape]).unwrap();
        let mut budget = ExpansionBudget::new("to_space", "native source control");
        let complex =
            SelectedPlanarComplex::build(&inventory, "selected planar test", &mut budget).unwrap();
        let center = complex
            .cells()
            .graph
            .sites
            .iter()
            .position(|point| *point == XY::new(2.0, 2.0))
            .unwrap();
        let requests = complex
            .node_requests(
                &[u32::try_from(center).unwrap()],
                CoordinateAxes::new(HasZ(true), HasM(false)),
            )
            .unwrap();
        let roots = requests[0]
            .requests
            .iter()
            .map(|request| (request.root().index(), request.parameter().round().unwrap()))
            .collect::<Vec<_>>();
        assert_eq!(roots, [(0, 0.5), (2, 0.5)]);
        let mut states = RootEvaluationStates::default();
        let context = SourceArcContext::<crate::crs::GeodesicMetric>::cartesian();
        let values =
            RootEvaluationContext::new(complex.sources(), context.metric_access(), &mut states)
                .resolve_rows_with_z(&requests, &mut Unmetered, |_, _, _, _, _, z| Ok(z * z))
                .unwrap();
        assert_eq!(values[0].z_value(), Some(5_200.0));
    }

    #[test]
    fn collapsed_native_edges_retain_both_endpoint_record_bindings() {
        let shape = crate::io::parse_wkt("POLYGON Z ((0 0 10, 0 0 30, 0 0 50, 0 0 10))").unwrap();
        let inventory = ExactSourceInventory::from_shapes(&[shape]).unwrap();
        let mut budget = ExpansionBudget::new("to_space", "collapsed source control");
        let complex =
            SelectedPlanarComplex::build(&inventory, "selected planar test", &mut budget).unwrap();
        let requests = complex
            .node_requests(&[0], CoordinateAxes::new(HasZ(true), HasM(false)))
            .unwrap();
        for root in 0..3 {
            let parameters = requests[0]
                .requests
                .iter()
                .filter(|request| request.root().index() == root)
                .map(|request| request.parameter().round().unwrap())
                .collect::<Vec<_>>();
            assert_eq!(parameters, [0.0, 1.0]);
        }
    }
}
