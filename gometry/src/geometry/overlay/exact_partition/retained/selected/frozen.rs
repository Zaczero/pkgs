//! Consuming freeze of an already-constructed Cartesian source.
//!
//! Construction remains at `SelectedPlanarComplex`. While its partition and
//! inventory are alive, freeze materializes their unresolved record bindings and
//! constructed geometric events. The read-only product retains the existing
//! cells, support and original catalog; construction recipes and mutable metric
//! scratch do not survive.

use super::{ExactSourceInventory, SelectedPlanarComplex};
use crate::collections::csr::{CsrBuilder, CsrRows};
use crate::error::Result;
use crate::geometry::embedding_completion::rounding::RoundedCells;
use crate::geometry::graph::support::{PolygonMembership, PolygonSupport, RowSupport};
use crate::geometry::graph::{CellSelection, CellTopology, SelectedLayout, selected_layout};
use crate::geometry::ordinates::{RequestProvenance, RequestRowInput, RootId, RootRequest};
use crate::geometry::sources::SourceCatalog;
use crate::geometry::topology::TraceParameter;
use crate::geometry::{CoordinateAxes, ExactDyadic, ExactRational, ExpansionBudget, Point, XY};

/// Immutable original cells and unresolved bindings, independent of construction.
pub(in crate::geometry) struct FrozenPlanarComplex {
    sources: SourceCatalog,
    drawing: FrozenDrawing,
}

/// One completed source drawing without inventory borrows or lazy recipes.
struct FrozenDrawing {
    cells: RoundedCells,
    rows: RowSupport,
    polygons: PolygonSupport,
    requests: CsrRows<RootRequest>,
    intervals: CsrRows<(RootId, [TraceParameter; 2])>,
    /// Original constructed events, independent of emitted-site field projections.
    ///
    /// Stored sites remain pinned in `cells`. Constructed sites retain the
    /// partition's homogeneous point so a later conditioned coordinate frame can
    /// be applied before narrowing the event to an absolute binary64 coordinate.
    events: Vec<(u32, [ExactDyadic; 3])>,
}

impl FrozenPlanarComplex {
    /// Construct once, freeze original bindings, then release construction state.
    ///
    /// No coordinate operation or field aggregation runs here. Recipient axes
    /// remain invocation-local, and both stored endpoints of collapsed edges
    /// survive through the canonical request producer.
    pub(in crate::geometry) fn build(
        inventory: ExactSourceInventory,
        operation: &'static str,
        budget: &mut ExpansionBudget,
    ) -> Result<Self> {
        let drawing =
            SelectedPlanarComplex::build_original(&inventory, operation, budget)?.freeze()?;
        Ok(Self {
            sources: inventory.source_catalog,
            drawing,
        })
    }

    /// Original records and source interpretation, before any field transport.
    pub(in crate::geometry) const fn sources(&self) -> &SourceCatalog {
        &self.sources
    }

    /// Existing canonical cells, with the original site and face namespaces.
    pub(in crate::geometry) const fn cells(&self) -> &RoundedCells {
        &self.drawing.cells
    }

    /// Borrow the original row labels without rebuilding or copying membership.
    pub(in crate::geometry) const fn row_support(&self) -> &RowSupport {
        &self.drawing.rows
    }

    /// Literal native site; no mapped chord supplies this coordinate.
    pub(in crate::geometry) fn node(&self, node: u32) -> Point {
        self.cells().graph.site_xy(node).point()
    }

    /// Original geometric event in the existing native site namespace.
    ///
    /// This is the partition's incidence point, not an original-record sampling
    /// projection onto the emitted drawing. Apply a conditioning affine to these
    /// rational coordinates before rounding; `node` remains the admitted literal
    /// drawing used by ordinary working-coordinate consumers.
    pub(in crate::geometry) fn exact_node(&self, node: u32) -> Result<[ExactRational; 2]> {
        if let Ok(index) = self
            .drawing
            .events
            .binary_search_by_key(&node, |&(site, _)| site)
        {
            #[expect(
                clippy::indexing_slicing,
                reason = "the successful search returns a slot in this same frozen event table"
            )]
            let [x, y, denominator] = &self.drawing.events[index].1;
            Ok([
                ExactRational::new(x.clone(), denominator.clone())?,
                ExactRational::new(y.clone(), denominator.clone())?,
            ])
        } else {
            let point = self.node(node);
            Ok([
                ExactRational::from_f64(point.x),
                ExactRational::from_f64(point.y),
            ])
        }
    }

    /// Closed original support before restriction and dimensional absorption.
    pub(in crate::geometry) fn conversion_selection(&self) -> CellSelection {
        CellSelection::overlay(&self.drawing.rows, crate::geometry::OverlayOp::Union)
    }

    /// Closed support of one original polygon, independent of feature-row union.
    pub(in crate::geometry) fn conversion_polygon_selection(
        &self,
        polygon: usize,
    ) -> CellSelection {
        self.drawing.polygons.selection(
            &self.drawing.rows,
            polygon,
            self.sources.polygon_row(polygon),
        )
    }

    /// All original-member areal walks without another construction or ring scan.
    #[cfg(test)]
    pub(in crate::geometry) fn conversion_polygon_areal_layouts(&self) -> Vec<SelectedLayout> {
        self.drawing.polygons.areal_layouts(
            self,
            &self.drawing.rows,
            self.sources.polygons.iter().map(|polygon| polygon.row),
        )
    }

    /// Lend prepared original membership with this frozen catalog and cells.
    pub(in crate::geometry) const fn conversion_polygon_support(&self) -> PolygonMembership<'_> {
        self.drawing
            .polygons
            .membership(&self.drawing.rows, &self.sources)
    }

    /// Occupied union for a whole-value source view.
    pub(in crate::geometry) fn selected_layout(&self) -> SelectedLayout {
        selected_layout(self, &self.conversion_selection())
    }

    /// Whether the original planar exterior is occupied.
    pub(in crate::geometry) fn exterior_selected(&self) -> bool {
        self.face_selected(0)
    }

    /// Independent recipient labels over the same frozen native cells.
    pub(in crate::geometry) fn conversion_row_selection(&self, row: usize) -> CellSelection {
        CellSelection::row(&self.drawing.rows, row)
    }

    /// Occupied relatively open original face.
    pub(in crate::geometry) fn face_selected(&self, face: u32) -> bool {
        self.drawing.rows.any_face(face)
    }

    /// Closed original span support, including selected areal closure.
    pub(in crate::geometry) fn span_selected(&self, span: usize) -> bool {
        self.drawing.rows.any_span(span)
    }

    /// Closed original site support before dimensional absorption.
    pub(in crate::geometry) fn node_selected(&self, node: u32) -> bool {
        self.drawing.rows.any_node(node as usize)
    }

    /// Whether this native site holds the named original edge endpoint. An
    /// exact parameter of zero or one from a generated projection is not enough.
    pub(in crate::geometry) fn has_retained_endpoint(
        &self,
        node: u32,
        root: RootId,
        end: bool,
    ) -> bool {
        self.requests_at(node).iter().any(|request| {
            request.root() == root
                && request.provenance() == RequestProvenance::Retained
                && if end {
                    request.parameter().is_one()
                } else {
                    request.parameter().is_zero()
                }
        })
    }

    /// Native site's original requests before invocation-specific field transport.
    fn requests_at(&self, node: u32) -> &[RootRequest] {
        self.drawing.requests.row(node as usize)
    }

    /// Copy original requests only for the actual recipients of this invocation.
    ///
    /// Full provenance is preserved, including generated exact projections that
    /// happen to equal zero or one. Axes do not alter source qualification.
    pub(in crate::geometry) fn node_requests(
        &self,
        nodes: &[u32],
        axes: CoordinateAxes,
    ) -> Vec<RequestRowInput> {
        nodes
            .iter()
            .map(|&node| RequestRowInput {
                axes,
                requests: self.requests_at(node).to_vec(),
            })
            .collect()
    }

    /// Distinct original geometric contributors to one canonical native span.
    ///
    /// These identities come from the retained partition's edge ownership.
    /// Reading them does not interpret field fractions or clone their payloads.
    pub(in crate::geometry) fn span_roots(
        &self,
        span: usize,
    ) -> impl ExactSizeIterator<Item = RootId> + '_ {
        self.drawing
            .intervals
            .row(span)
            .iter()
            .map(|(root, _)| *root)
    }

    /// Original contributor intervals in the requested native dart's direction.
    pub(in crate::geometry) fn span_sources(
        &self,
        dart: u32,
    ) -> Vec<(RootId, [TraceParameter; 2])> {
        let span = (dart / 2) as usize;
        self.drawing
            .intervals
            .row(span)
            .iter()
            .map(|(root, parameters)| {
                let mut parameters = parameters.clone();
                if dart & 1 != 0 {
                    parameters.reverse();
                }
                (*root, parameters)
            })
            .collect()
    }

    /// Literal endpoint pair in the requested native dart's direction.
    pub(in crate::geometry) fn span_endpoints(&self, dart: u32) -> [XY; 2] {
        let nodes = self.dart_nodes(dart);
        nodes.map(|node| self.cells().graph.site_xy(node))
    }
}

impl SelectedPlanarComplex<'_> {
    /// Consume the borrowed construction while its source derivations are live.
    fn freeze(self) -> Result<FrozenDrawing> {
        let mut events = Vec::new();
        for site in 0..self.node_count() {
            let site = u32::try_from(site).expect("admitted native site");
            let node = self.representative(site);
            if !self.partition.is_stored(node) {
                events.push((site, self.partition.exact(node)?.into_owned()));
            }
        }
        let nodes: Vec<_> = (0..self.node_count()).map(|node| node as u32).collect();
        let rows = self.node_requests(&nodes, CoordinateAxes::XY)?;
        drop(nodes);
        let count = rows
            .iter()
            .fold(0_usize, |count, row| count.wrapping_add(row.requests.len()));
        let mut requests = CsrBuilder::<_, usize>::with_capacity(count, rows.len());
        for row in rows {
            requests.push_row(row.requests)?;
        }
        let mut intervals = CsrBuilder::<_, usize>::with_capacity(0, self.span_count());
        for span in 0..self.span_count() {
            intervals.push_row(self.span_sources((span as u32).wrapping_mul(2))?)?;
        }
        let requests = requests.finish_rows()?;
        let intervals = intervals.finish_rows()?;
        let SelectedPlanarComplex {
            drawing,
            rows,
            polygons,
            partition,
            ..
        } = self;
        drop(partition);
        Ok(FrozenDrawing {
            cells: drawing.cells,
            rows,
            polygons: polygons.expect("the original-source constructor retains member support"),
            requests,
            intervals,
            events,
        })
    }
}

impl CellTopology for FrozenPlanarComplex {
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
    fn frozen_original_event_survives_absolute_coordinate_narrowing() {
        let shape = crate::io::parse_wkt(
            "MULTILINESTRING ((1000000000000000 -2000000000000000,\
              1000000000000001 1000000000000000),\
             (1000000000000000 0,1000000000000001 0))",
        )
        .unwrap();
        let inventory = ExactSourceInventory::from_shapes(&[shape]).unwrap();
        let mut budget = ExpansionBudget::new("to_space", "frozen geometric events");
        let source = FrozenPlanarComplex::build(inventory, "to_space", &mut budget).unwrap();
        let site = (0..source.node_count())
            .map(|node| node as u32)
            .find(|&node| {
                let point = source.node(node);
                point.y == 0.0 && point.x > 1e15 && point.x < 1e15 + 1.0
            })
            .expect("the two source lines share one constructed native site");
        let [x, y] = source.exact_node(site).unwrap();
        let grid_x = x
            .try_subtract(&ExactRational::from_f64(1e15))
            .unwrap()
            .try_product(&ExactRational::from_f64(256.0))
            .unwrap();
        let expected = ExactRational::from_f64(512.0)
            .try_quotient(&ExactRational::from_f64(3.0))
            .unwrap();
        assert!(grid_x.try_cmp(&expected).unwrap().is_eq());
        assert!(y.is_zero());
        assert_eq!(grid_x.round().unwrap().round(), 171.0);
        assert_ne!(((source.node(site).x - 1e15) * 256.0).round(), 171.0);
    }

    #[test]
    fn frozen_source_crossing_keeps_original_field_transport_after_thread_transfer() {
        let shape =
            crate::io::parse_wkt("POLYGON ZM ((0 0 10 0,4 4 20 10,0 4 30 20,4 0 40 30,0 0 10 0))")
                .unwrap();
        let inventory = ExactSourceInventory::from_shapes(&[shape]).unwrap();
        let mut budget = ExpansionBudget::new("to_space", "frozen source control");
        let source = FrozenPlanarComplex::build(inventory, "to_space", &mut budget).unwrap();
        let source = std::sync::Arc::new(source);
        std::thread::scope(|scope| {
            let worker = std::sync::Arc::clone(&source);
            scope
                .spawn(move || {
                    let center = worker
                        .cells()
                        .graph
                        .sites
                        .iter()
                        .position(|point| *point == XY::new(2.0, 2.0))
                        .unwrap();
                    let requests = worker.node_requests(
                        &[center as u32],
                        CoordinateAxes::new(HasZ(true), HasM(true)),
                    );
                    assert_eq!(
                        requests[0]
                            .requests
                            .iter()
                            .map(|request| (
                                request.root().index(),
                                request.parameter().round().unwrap()
                            ))
                            .collect::<Vec<_>>(),
                        [(0, 0.5), (2, 0.5)],
                    );
                    let mut states = RootEvaluationStates::default();
                    let context = SourceArcContext::<crate::crs::GeodesicMetric>::cartesian();
                    let values = RootEvaluationContext::new(
                        worker.sources(),
                        context.metric_access(),
                        &mut states,
                    )
                    .resolve_rows_with_z(
                        &requests,
                        &mut crate::work::Unmetered,
                        |_, _, _, _, _, z| Ok(z * z),
                    )
                    .unwrap();
                    assert_eq!(values[0].z_value(), Some(725.0));
                    assert_eq!(values[0].m_value(), None);
                })
                .join()
                .unwrap();
        });
    }

    #[test]
    fn frozen_collapsed_edges_keep_explicit_endpoint_qualification() {
        let shape = crate::io::parse_wkt("LINESTRING ZM (1 2 10 30,1 2 20 40)").unwrap();
        let inventory = ExactSourceInventory::from_shapes(&[shape]).unwrap();
        let mut budget = ExpansionBudget::new("to_space", "collapsed freeze control");
        let source = FrozenPlanarComplex::build(inventory, "to_space", &mut budget).unwrap();
        let requests = source.node_requests(&[0], CoordinateAxes::XY);
        let root = RootId::from_index(0);
        assert!(source.has_retained_endpoint(0, root, false));
        assert!(source.has_retained_endpoint(0, root, true));
        assert_eq!(
            requests[0].requests,
            [0.0, 1.0].map(|parameter| RootRequest::new_with_work(
                root,
                crate::geometry::ExactRational::from_f64(parameter),
                &mut crate::work::Unmetered,
            )
            .unwrap()),
        );
    }
}
