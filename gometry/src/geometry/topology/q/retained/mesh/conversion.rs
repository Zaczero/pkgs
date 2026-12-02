//! Whole-conversion reads of the one canonical selected Chart drawing.
//!
//! Mesh patch labels do not select whole output. Conversion borrows global row
//! support, real directed ports and unresolved original-root requests from the
//! same drawing; it never rebuilds its source or consumes aggregated ordinates.

use super::SelectedChartComplex;
use super::scaffold::MeshCut;
use crate::error::Result;
use crate::geometry::graph::{
    CellSelection, CellTopology, SelectedLayout, selected_layout, support,
};
use crate::geometry::ordinates::{RequestRowInput, RootId, RootRequest};
use crate::geometry::sources::{OriginalScope, SourceCatalog};
use crate::geometry::topology::ExactChartPoint;
use crate::geometry::topology::q::SourceEdgeId;
use crate::geometry::topology::q::ring_roles::round_canonical_longitude_with_work;
use crate::geometry::{CoordinateAxes, ExpansionBudget, OverlayOp, Point};
use crate::work::Unmetered;

mod cut;
pub(crate) use cut::SelectedChartCut;

impl SelectedChartComplex {
    /// Unoccupied original face at a fixed projection's native-source exclusion.
    ///
    /// This borrows the same drawing and RowSupport used for construction.
    /// Closed support, including residual lines and points, is checked before
    /// an incident open face can become the planar exterior reference.
    pub(in crate::geometry) fn conversion_excluded_point_face(&self, point: Point) -> Result<u32> {
        self.area_query()?
            .unoccupied_face_at(point)?
            .ok_or_else(|| {
                crate::geometry::GeometryErrorKind::projection_domain(
                    "to_space source support meets the selected projection's excluded point",
                )
            })
    }

    /// Unoccupied source face at an actually excluded physical pole.
    ///
    /// The closed-support node location rejects selected interior, boundary,
    /// residual-line and point contacts alike. Transparent scaffold meridians
    /// provide an incident face without a separate source membership graph.
    pub(in crate::geometry) fn conversion_excluded_pole_face(
        &self,
        pole: crate::geographic::GeodeticPole,
    ) -> Result<u32> {
        let latitude = self.frame().native_latitude_pole(pole);
        let node = self
            .drawing
            .cells
            .nodes
            .iter()
            .find(|node| {
                node.pole.is_some() && self.node(node.id.0).y.to_bits() == latitude.to_bits()
            })
            .expect("the canonical Chart scaffold retains both physical poles")
            .id
            .0;
        if self.rows.any_node(node as usize) {
            return Err(crate::geometry::GeometryErrorKind::projection_domain(
                "to_space source support contains the polar projection's excluded pole",
            ));
        }
        let dart = self
            .drawing
            .incident_darts(node)
            .next()
            .expect("computational meridians meet every source pole");
        Ok(self.drawing.left_face(dart))
    }

    /// Original curves and records before any coordinate or attribute operation.
    pub(in crate::geometry) const fn conversion_sources(&self) -> &SourceCatalog {
        &self.topology.sources.source_catalog
    }

    /// Borrow original row labels on the same native Q cells and source catalog.
    pub(in crate::geometry) const fn row_support(&self) -> &support::RowSupport {
        &self.rows
    }

    /// Global selected support, without the mesh's eight artificial patch labels.
    pub(in crate::geometry) fn conversion_layout(&self) -> SelectedLayout {
        selected_layout(
            &self.drawing,
            &CellSelection::overlay(&self.rows, OverlayOp::Union),
        )
    }

    /// Independent recipient labels over the unchanged native Q drawing.
    pub(in crate::geometry) fn conversion_row_selection(&self, row: usize) -> CellSelection {
        CellSelection::row(&self.rows, row)
    }

    /// Closed support of one original polygon before feature-row union.
    /// `None` means unrequested member preparation, not Empty polygon support.
    pub(in crate::geometry) fn conversion_polygon_selection(
        &self,
        polygon: usize,
    ) -> Option<CellSelection> {
        self.polygons.as_ref().map(|polygons| {
            polygons.selection(
                &self.rows,
                polygon,
                self.conversion_sources().polygon_row(polygon),
            )
        })
    }

    /// Lend the actual native membership arena behind an original scope.
    /// An absent scope means the union; only a polygon product can be unavailable.
    pub(in crate::geometry) fn conversion_scope_support(
        &self,
        scope: Option<OriginalScope>,
    ) -> Option<support::CellSupport<'_>> {
        match scope {
            None => Some(self.rows.scope(None)),
            Some(OriginalScope::Feature(row)) => Some(self.rows.scope(Some(row))),
            Some(OriginalScope::Polygon(polygon)) => self.polygons.as_ref().map(|polygons| {
                polygons.support(
                    &self.rows,
                    polygon,
                    self.conversion_sources().polygon_row(polygon),
                )
            }),
        }
    }

    /// Original-member areal walks on the same native quotient drawing.
    /// `None` distinguishes a row-only construction from prepared Empty members.
    #[cfg(test)]
    pub(in crate::geometry) fn conversion_polygon_areal_layouts(
        &self,
    ) -> Option<Vec<SelectedLayout>> {
        self.polygons.as_ref().map(|polygons| {
            polygons.areal_layouts(
                &self.drawing,
                &self.rows,
                self.conversion_sources()
                    .polygons
                    .iter()
                    .map(|polygon| polygon.row),
            )
        })
    }

    /// Borrow prepared member membership in the native quotient namespace.
    pub(in crate::geometry) fn conversion_polygon_support(
        &self,
    ) -> Option<support::PolygonMembership<'_>> {
        self.polygons
            .as_ref()
            .map(|polygons| polygons.membership(&self.rows, self.conversion_sources()))
    }

    /// Charge accepted source preparation and native growth to the live row account.
    ///
    /// Source preparation counts generated construction, not input ingestion.
    /// Its immutable snapshot is included once per original scope; the row does
    /// not inherit another optional allowance or fork its live refinement spend.
    pub(in crate::geometry) fn conversion_charge_growth(
        &self,
        budget: &mut ExpansionBudget,
    ) -> Result<()> {
        let prepared = self
            .topology
            .expansion_budget("to_space", "generated records");
        budget.add(prepared.used())?;
        self.drawing
            .charge_growth(&self.topology, budget, &mut Unmetered)
    }

    /// Real original-root requests, sorted by root and retaining endpoint meaning.
    pub(in crate::geometry) fn conversion_requests(
        &self,
        nodes: &[u32],
        axes: CoordinateAxes,
    ) -> Result<Vec<RequestRowInput>> {
        let sites = nodes
            .iter()
            .map(|&node| (node, axes, None))
            .collect::<Vec<_>>();
        let mut rows = self
            .drawing
            .source_requests(&self.topology, &sites, &mut Unmetered)?;
        for row in &mut rows {
            row.requests.sort_unstable_by_key(RootRequest::root);
        }
        Ok(rows)
    }

    /// Physical endpoint images from the original input namespace.
    ///
    /// Explicit point roots occupy the suffix after collapsed-line point uses;
    /// a generated projection rounded to zero or one does not alter these images.
    pub(in crate::geometry) fn conversion_original_images(&self, root: RootId) -> Option<[u32; 2]> {
        let source = root.index();
        let catalog = self.conversion_sources();
        let edges = catalog.edge_count();
        if source < edges {
            let edge =
                SourceEdgeId(u32::try_from(source).expect("admitted original source edge width"));
            return Some(self.drawing.source_edge_nodes(edge).map(|node| node.0));
        }
        let prefix = self
            .drawing
            .cells
            .source_point_ports
            .len()
            .checked_sub(catalog.points.len())?;
        let index = prefix.checked_add(source.wrapping_sub(edges))?;
        let port = *self.drawing.cells.source_point_ports.get(index)?;
        Some([self.drawing.cells.port(port).node.0; 2])
    }

    /// Exact endpoint lifts of one directed physical span in its actual Q ports.
    pub(in crate::geometry) fn conversion_exact_span_ports(
        &self,
        dart: u32,
    ) -> [ExactChartPoint; 2] {
        let dart = self.drawing.dart(dart);
        [dart.from_port, dart.to_port].map(|port| self.drawing.cells.port(port).point.clone())
    }

    /// Undo the Q drawing's one-turn lift at exact ordinary chart wall ports.
    /// The caller's complete original-span cover must exclude seam and pole uses.
    pub(in crate::geometry) fn conversion_ordinary_exact_span_points(
        &self,
        dart: u32,
    ) -> Result<[ExactChartPoint; 2]> {
        let dart = self.drawing.dart(dart);
        let axis = self.frame().longitude();
        let half = crate::geometry::ExactRational::from_f64(axis.half_period());
        let period = crate::geometry::ExactRational::from_f64(axis.period());
        let negative_half = crate::geometry::ExactRational::zero().try_subtract(&half)?;
        let [a, b] = [dart.from_port, dart.to_port].map(|port| -> Result<_> {
            let mut p = self.drawing.cells.port(port).point.clone();
            if p.x.try_cmp(&half)?.is_ge() {
                p.x = p.x.try_subtract(&period)?;
            } else if p.x.try_cmp(&negative_half)?.is_lt() {
                p.x = p.x.try_add(&period)?;
            }
            Ok(p)
        });
        Ok([a?, b?])
    }

    /// Working-native endpoint coordinates in this physical dart's actual ports.
    ///
    /// A pole's incoming longitude belongs to this directed use, not whichever
    /// coordinate port happens to be first in its physical node's port row.
    pub(in crate::geometry) fn conversion_span_points(&self, dart: u32) -> Result<[Point; 2]> {
        let dart = self.drawing.dart(dart);
        let [a, b] = [dart.from_port, dart.to_port].map(|port| -> Result<Point> {
            let point = &self.drawing.cells.port(port).point;
            Ok(Point::new_raw_xy(
                round_canonical_longitude_with_work(self.frame(), &point.x, &mut Unmetered)?,
                point.y.round()?,
            ))
        });
        Ok([a?, b?])
    }

    /// Original source fractions allowed on this actual routed span.
    pub(in crate::geometry) fn conversion_span_sources(
        &self,
        dart: u32,
    ) -> Result<Vec<(RootId, [f64; 2])>> {
        self.drawing
            .span_bindings(&self.topology, dart)
            .map(|binding| {
                let range = binding.source_interval(&mut Unmetered)?;
                Ok((RootId::from_index(binding.owner().source_edge.0), [
                    range.start.round()?,
                    range.end.round()?,
                ]))
            })
            .collect()
    }

    /// Transparent source-atlas walls, identified by their actual routed input uses.
    pub(in crate::geometry) fn conversion_is_guard(&self, dart: u32) -> bool {
        let span = self.drawing.dart(dart).span.0 as usize;
        self.drawing.span_atoms(span).iter().any(|&(atom, _)| {
            self.drawing
                .graph
                .atom_uses(self.drawing.graph.atom(atom))
                .iter()
                .any(|source| self.scaffold.role(source.input).is_some())
        })
    }

    /// Prescribed guards incident to a native site, independent of noding growth.
    ///
    /// Keys zero through three name the computational meridians, four the
    /// equator, and five the provider's fixed encoding seam. A source edge can
    /// consume a publication credit for each key only once.
    pub(in crate::geometry) fn conversion_guard_keys(&self, node: u32) -> Vec<u8> {
        let mut keys = Vec::new();
        for dart in self.drawing.incident_darts(node) {
            let span = self.drawing.dart(dart).span.0 as usize;
            for &(atom, _) in self.drawing.span_atoms(span) {
                for source in self.drawing.graph.atom_uses(self.drawing.graph.atom(atom)) {
                    if self.scaffold.native_seam_inputs.contains(&source.input) {
                        keys.push(5);
                    }
                    if let Some(role) = self.scaffold.role(source.input) {
                        keys.push(match role {
                            MeshCut::Meridian(index) => {
                                u8::try_from(index).expect("four prescribed source meridians")
                            },
                            MeshCut::Equator => 4,
                        });
                    }
                }
            }
        }
        keys.sort_unstable();
        keys.dedup();
        keys
    }
}

impl CellTopology for SelectedChartComplex {
    fn node_count(&self) -> usize {
        self.drawing.node_count()
    }
    fn span_count(&self) -> usize {
        self.drawing.span_count()
    }
    fn face_count(&self) -> usize {
        self.drawing.face_count()
    }
    fn span_nodes(&self, span: usize) -> [u32; 2] {
        self.drawing.span_nodes(span)
    }
    fn left_face(&self, dart: u32) -> u32 {
        self.drawing.left_face(dart)
    }
    fn successor(&self, dart: u32) -> u32 {
        self.drawing.successor(dart)
    }
    fn incident_darts(&self, node: u32) -> impl Iterator<Item = u32> + '_ {
        self.drawing.incident_darts(node)
    }
    fn isolated_hosts(&self) -> impl Iterator<Item = (u32, u32)> + '_ {
        self.drawing.isolated_hosts()
    }
}
