//! Original source records before model-specific subdivision, noding or publication.
//!
//! Paths share the input coordinate columns. Native fragment IDs refer to their
//! original edge ordinals; construction splits never create attribute weight.
//! XY-only collection retains endpoint parity without computing ordinate weights.

use std::ops::Range;

use crate::error::{ResourceError, Result};
use crate::geographic::GeographicFrame;
#[cfg(test)]
use crate::geometry::Shape;
use crate::geometry::constructive::PlanarGrid;
use crate::geometry::ordinates::{
    OriginalValueId, OriginalValueSite, RootCatalog, RootId, RootSourceData, SourceValue,
};
use crate::geometry::storage::areal::PolygonRegionRow;
use crate::geometry::storage::{PackedRow, ShapeRow};
use crate::geometry::tessellation::exact::ExactDyadic;
use crate::geometry::types::SurfaceSide;
use crate::geometry::{
    Component, CoordSeq, CoordWindow, CoordinateAxes, Coordinates as _, GeometryErrorKind,
    MOrdinate, Point, Polygon, TopologyDomain, ZOrdinate, for_each_parity_leaf_with_work,
    for_each_weighted_leaf_with_work,
};
use crate::work::{Unmetered, Work};

/// A stored component adds one record, plus a path slot per polygon ring.
fn charge_component(component: Component<'_>, work: &mut impl Work) -> Result<()> {
    work.charge_into_error(1)?;
    if let Component::Polygon(polygon) = component {
        work.charge_product_into_error(polygon.rings().len(), 1)?;
    }
    Ok(())
}

/// Original support requested independently of its derived model cells.
///
/// Feature rows keep operand semantics. A polygon names one catalog member
/// before the feature unions its shell, holes and independent primitives.
#[derive(Clone, Copy)]
pub(in crate::geometry) enum OriginalScope {
    /// All closed support belonging to an original feature row.
    Feature(usize),
    /// One original polygon, with its own composed shell and holes.
    Polygon(usize),
}

impl OriginalScope {
    /// Whether this same catalog's root belongs to the requested original scope.
    ///
    /// Eligibility still requires a live recipient. This only filters original
    /// identity; it does not establish support, bank or endpoint qualification.
    pub(in crate::geometry) fn includes_root(self, catalog: &SourceCatalog, root: RootId) -> bool {
        match self {
            Self::Feature(row) => catalog.source_row(root) == row,
            Self::Polygon(polygon) => catalog.source_polygon(root) == Some(polygon),
        }
    }
}

/// Stored inputs and identities shared by model-specific construction inventories.
///
/// Construction fragments refer back to these paths; they never become new
/// original records or change the source curve's interpretation.
#[derive(Debug)]
pub(super) struct SourceCatalog {
    /// Original curve interpretation, independent of the measuring surface.
    pub(super) domain: TopologyDomain,
    /// Number of operand rows, including rows with no occupied components.
    pub(super) row_count: usize,
    /// Original line and ring coordinate owners in first-occurrence order.
    pub(super) paths: Vec<SourcePath>,
    /// Present polygon records; a polygon with no rings is Full.
    pub(super) polygons: Vec<SourcePolygon>,
    /// Original explicit point records, including separately stored duplicates.
    pub(super) points: Vec<SourcePoint>,
    /// Interleaved record namespace used by source bindings.
    records: Vec<OriginalRecord>,
}

#[derive(Clone, Copy, Debug)]
enum OriginalRecord {
    /// A line or ring path in `SourceCatalog::paths`.
    Path(usize),
    /// An explicit point occurrence in `SourceCatalog::points`.
    Point(usize),
    /// A boundary removed by a certified operation-local face quotient.
    Retired,
}

/// Original directed path with its pre-construction edge identity interval.
#[derive(Debug)]
pub(super) struct SourcePath {
    /// Original-record identity shared by its adjacent edges.
    pub(super) record: usize,
    /// Stored coordinates, including original Z/M and the closing ring record.
    pub(super) coordinates: CoordSeq,
    /// Global original-edge ordinals assigned to this path's segment pairs.
    pub(super) edges: Range<usize>,
    /// Line or polygon-boundary semantics, never inferred from coordinates.
    pub(super) kind: SourcePathKind,
    /// Logical original-record multiplicity; absent when output is XY-only.
    pub(super) weight: Option<ExactDyadic>,
}

/// Identity of a stored vertex before construction splits its source.
/// Adjacent edges share a vertex; equal coordinates in separate records remain
/// distinct even when construction maps them to one site.
#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub(super) struct OriginalSourceVertex {
    /// Interleaved source-catalog record ID.
    pub(super) record: usize,
    pub(super) vertex: usize,
}

/// Original coordinate sequencing, independent of the construction model.
///
/// Edges have contiguous source ordinals. A ring's duplicate closing storage
/// names vertex zero; explicit points use the catalog's point-record owner.
#[derive(Clone, Copy)]
pub(super) enum OriginalSourcePathKind {
    Open {
        first_source: usize,
    },
    Ring {
        first_source: usize,
        vertices: usize,
    },
}

impl OriginalSourcePathKind {
    /// Resolve an admitted original edge endpoint, never a fragment ordinal.
    pub(super) fn endpoint_vertex(self, source: usize, end: bool) -> usize {
        let (first_source, closing) = match self {
            Self::Open { first_source } => (first_source, None),
            Self::Ring {
                first_source,
                vertices,
            } => (first_source, Some(vertices)),
        };
        let vertex = source
            .wrapping_sub(first_source)
            .wrapping_add(usize::from(end));
        if closing == Some(vertex) { 0 } else { vertex }
    }

    /// Bind a ring's stored closing XY to its first original record's attributes.
    ///
    /// The coordinate columns may retain a distinct closing spelling even
    /// though that endpoint has the same original-record identity as vertex 0.
    pub(super) fn edge_points(
        self,
        edge: usize,
        points: [Point; 2],
        first: Option<Point>,
    ) -> [Point; 2] {
        let [start, end] = points;
        if self.closes_ring(edge) {
            let first = first.expect("ring closure has its first original record");
            [start, bind_closing_attributes(end, first)]
        } else {
            points
        }
    }

    /// Whether the second stored endpoint repeats this ring's first record.
    fn closes_ring(self, edge: usize) -> bool {
        matches!(self, Self::Ring { .. }) && self.endpoint_vertex(edge, true) == 0
    }
}

/// Keep the closing coordinate spelling but take Z/M from the original vertex.
fn bind_closing_attributes(closing: Point, first: Point) -> Point {
    Point::new_raw_axes(
        closing.x,
        closing.y,
        ZOrdinate(first.z()),
        MOrdinate(first.m()),
    )
}

impl SourcePath {
    /// Rebase this path within a subset of the previously admitted edge census.
    const fn rebase_edges(&mut self, first: usize, count: usize) -> usize {
        let end = first.wrapping_add(count);
        self.edges = first..end;
        end
    }

    /// Stored records exclude the duplicate closing position of a ring.
    pub(super) fn vertex_count(&self) -> usize {
        match self.kind {
            SourcePathKind::Line { .. } => self.coordinates.coord_count(),
            SourcePathKind::Ring { .. } => self.edges.len(),
        }
    }

    /// Original vertex ordinal of an admitted edge endpoint.
    ///
    /// Ring closure names the first record even when closing XY uses a distinct
    /// equivalent spelling. Construction fragments must first recover their
    /// original edge ordinal.
    pub(super) fn endpoint_vertex(&self, edge: usize, end: bool) -> usize {
        debug_assert!(self.edges.contains(&edge));
        self.identity_layout().endpoint_vertex(edge, end)
    }

    /// Read just the requested authored endpoint of an admitted original edge.
    /// At closure, the last stored spelling keeps its XY and the first record owns Z/M.
    pub(super) fn edge_endpoint(&self, edge: usize, end: bool) -> Point {
        debug_assert!(self.edges.contains(&edge));
        let offset = edge
            .wrapping_sub(self.edges.start)
            .wrapping_add(usize::from(end));
        let point = self.coordinates.point_at(offset);
        if end && self.identity_layout().closes_ring(edge) {
            bind_closing_attributes(point, self.coordinates.point_at(0))
        } else {
            point
        }
    }

    /// Original endpoint data for an admitted edge, preserving its stored XY
    /// and the first original record's Z/M at ring closure.
    pub(super) fn edge_points(&self, edge: usize) -> [Point; 2] {
        debug_assert!(self.edges.contains(&edge));
        let offset = edge.wrapping_sub(self.edges.start);
        let points = [
            self.coordinates.point_at(offset),
            self.coordinates.point_at(offset.wrapping_add(1)),
        ];
        let layout = self.identity_layout();
        let first = layout
            .closes_ring(edge)
            .then(|| self.coordinates.point_at(0));
        layout.edge_points(edge, points, first)
    }

    fn identity_layout(&self) -> OriginalSourcePathKind {
        match self.kind {
            SourcePathKind::Line { .. } => OriginalSourcePathKind::Open {
                first_source: self.edges.start,
            },
            SourcePathKind::Ring { .. } => OriginalSourcePathKind::Ring {
                first_source: self.edges.start,
                vertices: self.edges.len(),
            },
        }
    }
}

/// Interpretation attached to a stored path before construction changes it.
#[derive(Clone, Copy, Debug)]
pub(super) enum SourcePathKind {
    /// Ordinary line endpoint semantics belong to this original path.
    Line {
        /// Operand whose occupied support contains this line.
        row: usize,
        /// Whether original path occurrences contribute ordinary boundary endpoints.
        endpoint_odd: bool,
    },
    /// A polygon-owned geographic boundary.
    Ring {
        /// Index in the present polygon records.
        polygon: usize,
        /// Whether this is a hole, which excludes the opposite interior side.
        hole: bool,
        /// Polygon-interior side of the stored traversal.
        interior: Option<SurfaceSide>,
    },
}

/// Present polygon ownership, independent of stored boundary count.
#[derive(Debug)]
pub(super) struct SourcePolygon {
    /// Operand containing this polygon.
    pub(super) row: usize,
    /// Original ring paths in shell-then-hole order.
    pub(super) paths: Range<usize>,
    /// Declared fields of this original member, independent of its sites.
    pub(super) axes: CoordinateAxes,
    /// Explicit Full or the certified outside label of a retired shell.
    shellless_full: bool,
}

impl SourcePolygon {
    pub(super) const fn new(row: usize, paths: Range<usize>, axes: CoordinateAxes) -> Self {
        Self {
            row,
            paths,
            axes,
            shellless_full: true,
        }
    }

    pub(super) fn full_without_rims(&self) -> bool {
        self.paths.is_empty() && self.shellless_full
    }
}

/// A proved operation-local disappearance, not a request to remove a path.
pub(super) enum BoundaryRetirement {
    Hole(usize),
    /// The entire original member, including every hole, contracts at once.
    Member {
        paths: Range<usize>,
        outside_selected: bool,
    },
}

/// Point root backed by an original explicit point or path vertex.
#[derive(Debug)]
pub(super) struct SourcePoint {
    /// Original-record identity for this explicit point.
    pub(super) record: usize,
    /// Vertex ordinal within the original record; explicit points use zero.
    pub(super) vertex: usize,
    /// Operand containing this original record.
    pub(super) row: usize,
    /// Stored coordinate and attributes, before angular publication.
    pub(super) point: Point,
    /// Logical original-record multiplicity; absent for XY-only output.
    pub(super) weight: Option<ExactDyadic>,
}

impl RootCatalog for SourceCatalog {
    /// Original edges occupy the first root interval, followed by explicit points.
    ///
    /// Native fragment subdivision does not change this namespace. Event binding
    /// supplies original angular parameters; literal vertex eligibility and
    /// logical multiplicities remain the original-record binding owner's job.
    fn source_root(&self, root: RootId) -> Option<RootSourceData<'_>> {
        let source = root.index();
        let edge_count = self.edge_count();
        if source >= edge_count {
            return self
                .points
                .get(source.wrapping_sub(edge_count))
                .map(|record| RootSourceData::Point(record.point));
        }
        let (_, path) = self.original_edge_path(source)?;
        let [start, end] = path.edge_points(source);
        Some(match &self.domain {
            TopologyDomain::Cartesian => RootSourceData::PlanarEdge([start, end]),
            TopologyDomain::Chart(frame) => RootSourceData::ChartEdge {
                frame,
                points: [start, end],
                longitude: None,
            },
            TopologyDomain::Spherical(frame) => RootSourceData::SphericalEdge {
                frame,
                points: [start, end],
            },
        })
    }

    fn source_record(&self, root: RootId) -> usize {
        self.original_edge_path(root.index()).map_or_else(
            || {
                self.points
                    .get(root.index().wrapping_sub(self.edge_count()))
                    .expect("point root was admitted by the catalog")
                    .record
            },
            |(_, path)| path.record,
        )
    }

    fn source_vertex(&self, root: RootId, end: bool) -> usize {
        self.original_edge_path(root.index()).map_or_else(
            || {
                self.points
                    .get(root.index().wrapping_sub(self.edge_count()))
                    .expect("point root was admitted by the catalog")
                    .vertex
            },
            |(_, path)| path.endpoint_vertex(root.index(), end),
        )
    }

    fn source_weight(&self, record: usize) -> Option<&ExactDyadic> {
        self.original_record_weight(record)
    }
}

impl SourceCatalog {
    /// Read an interleaved record ID issued by this catalogue.
    #[expect(
        clippy::indexing_slicing,
        reason = "original roots and path aliases retain record IDs in this catalogue"
    )]
    fn admitted_record(&self, record: usize) -> OriginalRecord {
        self.records[record]
    }

    /// Read a live path named by an original record in this catalogue.
    #[expect(
        clippy::indexing_slicing,
        reason = "original path records track the live path slot through boundary retirement"
    )]
    pub(super) fn admitted_path(&self, path: usize) -> &SourcePath {
        &self.paths[path]
    }

    /// Original feature row that owns this admitted polygon member.
    #[expect(
        clippy::indexing_slicing,
        reason = "member IDs are issued by this catalogue's original polygon census"
    )]
    pub(super) fn polygon_row(&self, polygon: usize) -> usize {
        self.polygons[polygon].row
    }

    /// Original shell and then holes of an admitted polygon member.
    #[expect(
        clippy::indexing_slicing,
        reason = "original members name their contiguous path ranges in this catalogue"
    )]
    pub(super) fn polygon_paths(&self, polygon: usize) -> &[SourcePath] {
        &self.paths[self.polygons[polygon].paths.clone()]
    }

    /// An eligible Chart seam point may have a signed alias of its pin.
    /// Refuse only when the one-period proof rules out every spelling.
    fn chart_grid_seam_pin_has_literal(
        frame: GeographicFrame,
        grid: PlanarGrid,
        point: Point,
        latitude: f64,
        work: &mut impl Work,
    ) -> Result<bool> {
        use crate::geometry::{ExactRational, same_topological_coordinate};
        let half = frame.longitude().half_period();
        let pole = frame.chart_pole_latitude(crate::geographic::ChartPole::North);
        if !frame.is_literal_seam(point.x) || point.y.abs() >= pole || latitude.abs() >= pole {
            return Ok(true);
        }
        let pin = grid.point_with_grid_latitude(point, latitude, work)?.x;
        let period = frame.longitude().period();
        if pin.abs() <= half || pin.abs() > half + period {
            return Ok(true);
        }
        let alias = ExactRational::from_f64(pin)
            .try_subtract_with_work(&ExactRational::from_f64(period.copysign(pin)), work)?;
        if alias.try_eq_with_work(
            &ExactRational::from_f64(grid.axis_literal_with_work(0, &alias, work)?),
            work,
        )? {
            return Ok(true);
        }
        let west = ExactRational::from_f64(-half);
        let east = ExactRational::from_f64(half);
        Ok(
            (alias.try_eq_with_work(&west, work)? || alias.try_eq_with_work(&east, work)?)
                && (same_topological_coordinate(
                    grid.axis_literal_with_work(0, &west, work)?,
                    -half,
                ) || same_topological_coordinate(
                    grid.axis_literal_with_work(0, &east, work)?,
                    half,
                )),
        )
    }

    /// Publish independent point latitudes in point-root order before any
    /// drawing is attempted. Missing entries belong to path-vertex aliases,
    /// which must not borrow an independent point's incompatibility proof.
    /// A missing vector proves an independent root has no admissible slot.
    /// Chart also checks eligible signed seam pins during this same traversal.
    pub(super) fn grid_point_latitudes(
        &self,
        frame: GeographicFrame,
        grid: PlanarGrid,
        work: &mut impl Work,
    ) -> Result<Option<Vec<Option<f64>>>> {
        let check_signed_pin =
            matches!(self.domain, TopologyDomain::Chart(_)) && frame == GeographicFrame::crs84();
        work.charge_product_into_error(self.points.len(), 1)?;
        let mut latitudes = Vec::with_capacity(self.points.len());
        for root in &self.points {
            if matches!(self.admitted_record(root.record), OriginalRecord::Point(_)) {
                let Some(literal) =
                    grid.geographic_stored_latitude_with_work(frame, root.point.y, work)?
                else {
                    return Ok(None);
                };
                if check_signed_pin
                    && !Self::chart_grid_seam_pin_has_literal(
                        frame, grid, root.point, literal, work,
                    )?
                {
                    return Ok(None);
                }
                latitudes.push(Some(literal));
            } else {
                latitudes.push(None);
            }
        }
        Ok(Some(latitudes))
    }

    /// Original input row containing an admitted source root.
    ///
    /// Construction nodes may combine roots from several recipients. Geometry
    /// shares their site, while publication uses this identity to keep their
    /// original records and ordinate eligibility separate.
    pub(super) fn source_row(&self, root: RootId) -> usize {
        self.original_edge_path(root.index()).map_or_else(
            || {
                self.admitted_point_record(root.index().wrapping_sub(self.edge_count()))
                    .row
            },
            |(_, path)| match path.kind {
                SourcePathKind::Line { row, .. } => row,
                SourcePathKind::Ring { polygon, .. } => self.polygon_row(polygon),
            },
        )
    }
    /// Original polygon owning an admitted ring root, before support selection.
    ///
    /// Point and line roots have no polygon member. This identity does not grant
    /// support, field eligibility or survival in a derived publication.
    pub(super) fn source_polygon(&self, root: RootId) -> Option<usize> {
        let OriginalRecord::Path(path) = self.admitted_record(self.source_record(root)) else {
            return None;
        };
        match self.admitted_path(path).kind {
            SourcePathKind::Ring { polygon, .. } => Some(polygon),
            SourcePathKind::Line { .. } => None,
        }
    }

    /// Stored vertex records before conditioning or noding. Ring closing
    /// storage names its first vertex; model identity and support eligibility
    /// belong to the canonical construction borrowing this catalog.
    pub(super) fn original_vertices(&self) -> impl Iterator<Item = Point> + '_ {
        self.records.iter().flat_map(|record| {
            let (path, point) = match *record {
                OriginalRecord::Path(index) => (Some(self.admitted_path(index)), None),
                OriginalRecord::Point(index) => {
                    (None, Some(self.admitted_point_record(index).point))
                },
                OriginalRecord::Retired => (None, None),
            };
            path.into_iter()
                .flat_map(|path| {
                    (0..path.vertex_count()).map(move |i| path.coordinates.point_at(i))
                })
                .chain(point)
        })
    }

    /// Resolve original fields at a source-plane position derived from retained
    /// parameters, not from rounded output coordinates. All incident original
    /// records remain eligible even when their winding contribution cancelled.
    /// Numerical inverse parameters never gain endpoint qualification here.
    pub(super) fn resolve_literal_position(
        &self,
        [x, y]: [crate::geometry::ExactRational; 2],
        point: Point,
        axes: CoordinateAxes,
        exact: bool,
    ) -> Result<Point> {
        use crate::geometry::ExactRational;
        use crate::geometry::ordinates::{
            RequestRowInput, RootRequest, SourceParameterUncertainty, resolve_request_rows,
        };
        if axes == CoordinateAxes::XY {
            return Ok(point.to_xy());
        }
        let mut work = crate::work::Unmetered;
        let mut requests = Vec::new();
        for source in 0..self.edge_count() {
            let (_, path) = self.original_edge_path(source).expect("catalog edge");
            let [start, end] = path.edge_points(source);
            let sx = ExactRational::from_f64(start.x);
            let sy = ExactRational::from_f64(start.y);
            let dx = ExactRational::from_f64(end.x).try_subtract(&sx)?;
            let dy = ExactRational::from_f64(end.y).try_subtract(&sy)?;
            let parameter = if !dx.is_zero() {
                x.try_subtract(&sx)?.try_quotient(&dx)?
            } else if !dy.is_zero() {
                y.try_subtract(&sy)?.try_quotient(&dy)?
            } else {
                ExactRational::zero()
            };
            if parameter.try_cmp(&ExactRational::zero())?.is_lt()
                || parameter.try_cmp(&ExactRational::one())?.is_gt()
                || !sx
                    .try_add(&dx.try_product(&parameter)?)?
                    .try_cmp(&x)?
                    .is_eq()
                || !sy
                    .try_add(&dy.try_product(&parameter)?)?
                    .try_cmp(&y)?
                    .is_eq()
            {
                continue;
            }
            let root = RootId::from_index(u32::try_from(source).expect("catalog source width"));
            if exact && dx.is_zero() && dy.is_zero() {
                // The exact source position is the image of the whole edge,
                // so retain both original vertices instead of choosing its
                // arbitrary zero projection parameter.
                for endpoint in [ExactRational::zero(), ExactRational::one()] {
                    requests.push(RootRequest::new_with_work(root, endpoint, &mut work)?);
                }
                continue;
            }
            requests.push(if exact {
                RootRequest::new_with_work(root, parameter, &mut work)?
            } else {
                RootRequest::projected_with_work(
                    root,
                    parameter,
                    SourceParameterUncertainty::Unqualified,
                    &mut work,
                )?
            });
        }
        for (index, source) in self.points.iter().enumerate() {
            if ExactRational::from_f64(source.point.x).try_cmp(&x)?.is_eq()
                && ExactRational::from_f64(source.point.y).try_cmp(&y)?.is_eq()
            {
                requests.push(RootRequest::new_with_work(
                    RootId::from_index(
                        u32::try_from(self.edge_count().wrapping_add(index))
                            .expect("catalog source width"),
                    ),
                    ExactRational::zero(),
                    &mut work,
                )?);
            }
        }
        if requests.is_empty() {
            return Ok(point);
        }
        let values = resolve_request_rows::<crate::crs::GeodesicMetric, _>(
            &[RequestRowInput { axes, requests }],
            self,
            None,
            &mut work,
        )?;
        let [value] = values.as_slice() else {
            unreachable!("one field request row produces one value")
        };
        Ok(Point::new_raw_axes(
            point.x,
            point.y,
            ZOrdinate(value.z_value()),
            MOrdinate(value.m_value()),
        ))
    }

    /// Start a model-specific inventory that will append original components
    /// during the same traversal that constructs its native graph.
    pub(super) const fn empty(domain: TopologyDomain, row_count: usize) -> Self {
        Self {
            domain,
            row_count,
            paths: Vec::new(),
            polygons: Vec::new(),
            points: Vec::new(),
            records: Vec::new(),
        }
    }

    /// Capture one coordinate path when a producer receives a borrowed point
    /// slice rather than the owning `CoordSeq`.
    pub(super) fn single_path(
        domain: TopologyDomain,
        coordinates: &CoordSeq,
        kind: SourcePathKind,
        weight: Option<&ExactDyadic>,
    ) -> Result<Self> {
        let mut catalog = Self::empty(domain, 1);
        let first = catalog.paths.len();
        catalog.append_path(coordinates, kind, weight)?;
        if let SourcePathKind::Ring { polygon, .. } = kind {
            debug_assert_eq!(polygon, 0);
            catalog.polygons.push(SourcePolygon::new(
                0,
                first..catalog.paths.len(),
                coordinates.axes(),
            ));
        }
        Ok(catalog)
    }

    /// Append one component while retaining its original coordinate owner.
    ///
    /// Graph collectors use this alongside model-specific edge/cut capture so
    /// every emitted source edge has the same ordinal in the shared catalog.
    pub(super) fn append_component(
        &mut self,
        component: Component<'_>,
        row: usize,
        weight: Option<&ExactDyadic>,
        endpoint_odd: bool,
    ) -> Result<()> {
        debug_assert!(row < self.row_count);
        self.append(component, row, weight, endpoint_odd)
    }

    pub(super) fn append_point_record(
        &mut self,
        point: Point,
        row: usize,
        weight: Option<&ExactDyadic>,
    ) -> usize {
        let record = self.records.len();
        self.push_point(point, 0, row, weight.cloned());
        record
    }

    /// Add a graph point that aliases one stored vertex of an existing path.
    ///
    /// Collapsed chart linework can publish point roots without creating a new
    /// original record or changing the vertex's occurrence weight.
    pub(super) fn append_point_alias(
        &mut self,
        point: Point,
        vertex: usize,
        row: usize,
        record: usize,
    ) {
        debug_assert!(row < self.row_count);
        debug_assert!(matches!(
            self.records.get(record),
            Some(OriginalRecord::Path(_))
        ));
        self.points.push(SourcePoint {
            record,
            vertex,
            row,
            point,
            weight: None,
        });
    }

    fn push_point(&mut self, point: Point, vertex: usize, row: usize, weight: Option<ExactDyadic>) {
        debug_assert!(row < self.row_count);
        let point_index = self.points.len();
        let record = self.records.len();
        self.points.push(SourcePoint {
            record,
            vertex,
            row,
            point,
            weight,
        });
        self.records.push(OriginalRecord::Point(point_index));
    }

    /// Frame of sources admitted to spherical construction.
    ///
    /// The operation's model dispatch must establish spherical interpretation
    /// before entering that construction body.
    pub(super) fn spherical_frame(&self) -> GeographicFrame {
        match self.domain {
            TopologyDomain::Spherical(frame) => frame,
            TopologyDomain::Cartesian | TopologyDomain::Chart(_) => {
                unreachable!("spherical construction requires spherical source interpretation")
            },
        }
    }

    /// Original path identity and coordinate owner for an original edge ordinal.
    ///
    /// Construction fragment IDs must first be mapped to their original edge.
    /// Explicit points and unknown edge ordinals have no path in this lookup.
    pub(super) fn original_edge_path(&self, source: usize) -> Option<(usize, &SourcePath)> {
        let index = self.paths.partition_point(|path| path.edges.end <= source);
        self.paths.get(index).map(|path| (index, path))
    }

    /// Resolve an edge already admitted by this catalog's original source domain.
    /// For cuts, point roots, or an unverified ordinal, use [`Self::original_edge_path`].
    pub(super) fn admitted_edge_path(&self, source: usize) -> (usize, &SourcePath) {
        self.original_edge_path(source)
            .expect("admitted edge belongs to this original source catalog")
    }

    /// Stored explicit point in this catalog's original point-occurrence order.
    /// This is neither a root ID nor a node or port in a derived drawing.
    #[expect(
        clippy::indexing_slicing,
        reason = "point occurrence IDs come from this original catalog and its retained origin records"
    )]
    pub(super) fn admitted_point_record(&self, point: usize) -> &SourcePoint {
        &self.points[point]
    }

    /// Read a stored point in the original-vertex binding namespace.
    ///
    /// Ring closing storage has no separate identity. Explicit point records
    /// have vertex zero; graph point aliases name the vertex in their path record.
    /// Interior events and unknown identities are not literal vertex records.
    pub(super) fn original_vertex_point(&self, id: OriginalValueId) -> Option<Point> {
        let OriginalValueSite::Vertex(vertex) = id.site else {
            return None;
        };
        let point = match self.records.get(id.record)? {
            OriginalRecord::Path(path) => {
                let path = self.paths.get(*path)?;
                (vertex < path.vertex_count()).then(|| path.coordinates.point_at(vertex))?
            },
            OriginalRecord::Point(point) => {
                let point = self.points.get(*point)?;
                (vertex == point.vertex).then_some(point.point)?
            },
            OriginalRecord::Retired => return None,
        };
        Some(point)
    }

    /// Read the literal attributes of an original vertex, without interpolation.
    pub(super) fn original_vertex_value(&self, id: OriginalValueId) -> Option<SourceValue> {
        let point = self.original_vertex_point(id)?;
        let OriginalValueSite::Vertex(vertex) = id.site else {
            return None;
        };
        Some(SourceValue::vertex(id.record, vertex, point))
    }

    /// Exact logical occurrence count for an original source record.
    ///
    /// Uses the same original-record namespace as literal binding. XY-only
    /// capture has no ordinate weights; an unknown record also returns `None`.
    pub(super) fn original_record_weight(&self, record: usize) -> Option<&ExactDyadic> {
        match self.records.get(record)? {
            OriginalRecord::Path(index) => self.paths.get(*index)?.weight.as_ref(),
            OriginalRecord::Point(index) => self.points.get(*index)?.weight.as_ref(),
            OriginalRecord::Retired => None,
        }
    }

    /// Fields requested by a point or line record, optionally scoped to row zero.
    pub(super) fn original_non_areal_axes(
        &self,
        record: usize,
        first_row_only: bool,
    ) -> Option<CoordinateAxes> {
        match self.records.get(record)? {
            OriginalRecord::Path(index) => {
                let path = self.paths.get(*index)?;
                match path.kind {
                    SourcePathKind::Line { row, .. } if !first_row_only || row == 0 => {
                        Some(path.coordinates.axes())
                    },
                    SourcePathKind::Line { .. } | SourcePathKind::Ring { .. } => None,
                }
            },
            OriginalRecord::Point(index) => {
                let point = self.points.get(*index)?;
                (!first_row_only || point.row == 0).then_some(point.point.axes())
            },
            OriginalRecord::Retired => None,
        }
    }

    /// Capture original records after Space and coordinate admission.
    ///
    /// Spherical polygons must already retain their directed side selections;
    /// chart paths preserve an absent side when their source is coordinate-plane
    /// interpreted. Typed empties contribute no source components; Full contributes a present
    /// polygon without manufacturing a path or coordinate. Attribute capture uses
    /// the shared weighted collection traversal, whose work follows stored owners
    /// rather than an expanded logical occurrence count.
    pub(super) fn collect<'a, R: Into<ShapeRow<'a>>>(
        domain: TopologyDomain,
        rows: impl ExactSizeIterator<Item = R>,
        output_axes: CoordinateAxes,
    ) -> Result<Self> {
        Self::collect_with_work(domain, rows, output_axes, &mut Unmetered)
    }

    /// Admit records and stored collection traversal to the operation account
    /// before allocation. Only borrow packed coordinate windows.
    pub(super) fn collect_with_work<'a, R: Into<ShapeRow<'a>>>(
        domain: TopologyDomain,
        rows: impl ExactSizeIterator<Item = R>,
        output_axes: CoordinateAxes,
        work: &mut impl Work,
    ) -> Result<Self> {
        let mut sources = Self::empty(domain, rows.len());
        let attributed = output_axes.has_z() || output_axes.has_m();
        for (row, input) in rows.enumerate() {
            work.charge_into_error(1)?;
            let input = input.into();
            let shape = match input {
                ShapeRow::Shape(shape) => shape,
                ShapeRow::Handle(handle) => handle.shape(),
                ShapeRow::Point(point) => {
                    sources.push_point(point, 0, row, attributed.then(ExactDyadic::one));
                    continue;
                },
                ShapeRow::Packed(packed) => {
                    if let PackedRow::Polygons {
                        rings_start,
                        rings_end,
                        ..
                    } = packed
                    {
                        work.charge_product_into_error(rings_end.wrapping_sub(rings_start), 1)?;
                    }
                    sources.append_packed(packed, row, attributed)?;
                    continue;
                },
            };
            if attributed {
                for_each_weighted_leaf_with_work(shape, work, |leaf, weight, work| {
                    leaf.try_for_each_component(&mut |component| {
                        charge_component(component, work)?;
                        sources.append(component, row, Some(weight), weight.is_odd_integer())
                    })
                })?;
            } else {
                for_each_parity_leaf_with_work(shape, work, |leaf, odd, work| {
                    leaf.try_for_each_component(&mut |component| {
                        charge_component(component, work)?;
                        sources.append(component, row, None, odd)
                    })
                })?;
            }
        }
        Ok(sources)
    }

    /// Capture admitted packed windows directly, without temporary polygons or
    /// per-row coordinate copies. The retained views keep their columns alive.
    fn append_packed(&mut self, packed: PackedRow<'_>, row: usize, attributed: bool) -> Result<()> {
        let weight = attributed.then(ExactDyadic::one);
        match packed {
            PackedRow::Points {
                coords, physical, ..
            } => {
                self.push_point(coords.point_at(physical), 0, row, weight);
            },
            PackedRow::Lines {
                coords,
                vertices_start,
                vertices_end,
                ..
            } => {
                if vertices_start != vertices_end {
                    let coordinates = coords.view(CoordWindow::from_range(
                        vertices_start..vertices_end,
                        coords.len(),
                    ));
                    self.append_path(
                        &coordinates,
                        SourcePathKind::Line {
                            row,
                            endpoint_odd: true,
                        },
                        weight.as_ref(),
                    )?;
                }
            },
            PackedRow::Polygons {
                coords,
                region,
                rings_start,
                rings_end,
                ..
            } => {
                if matches!(region, PolygonRegionRow::Empty) {
                    return Ok(());
                }
                if matches!(self.domain, TopologyDomain::Spherical(_))
                    && matches!(region, PolygonRegionRow::Planar)
                {
                    return Err(GeometryErrorKind::message(
                        "geographic source polygons require admitted interior sides",
                    ));
                }
                let polygon = self.polygons.len();
                let first = self.paths.len();
                let mut axes = CoordinateAxes::XY;
                self.paths.reserve(rings_end.wrapping_sub(rings_start));
                for (index, ring) in (rings_start..rings_end).enumerate() {
                    let coordinates = coords.view(CoordWindow::from_range(
                        packed
                            .polygon_ring_window(ring)
                            .expect("admitted polygon ring"),
                        coords.len(),
                    ));
                    axes = axes.union(coordinates.axes());
                    let interior = match region {
                        PolygonRegionRow::Surface(sides) => {
                            Some(*sides.get(index).expect("admitted ring side"))
                        },
                        PolygonRegionRow::Planar => None,
                        PolygonRegionRow::Empty | PolygonRegionRow::Full => {
                            unreachable!("boundary-free rows have no ring windows")
                        },
                    };
                    self.append_path(
                        &coordinates,
                        SourcePathKind::Ring {
                            polygon,
                            hole: index != 0,
                            interior,
                        },
                        weight.as_ref(),
                    )?;
                }
                self.polygons
                    .push(SourcePolygon::new(row, first..self.paths.len(), axes));
            },
        }
        Ok(())
    }

    /// Whether original polygon support can reuse its feature-row projection.
    ///
    /// Each polygon must have a distinct row without independent line or point
    /// records there. Empty feature slots and unrelated primitive rows retain
    /// their original indices; polygon IDs never become feature-row indices.
    pub(in crate::geometry) fn polygon_rows_are_scopes(&self) -> bool {
        if !self.polygons.array_windows().all(|[a, b]| a.row < b.row) {
            return false;
        }
        let polygon_row = |row| {
            self.polygons
                .binary_search_by_key(&row, |polygon| polygon.row)
                .is_ok()
        };
        !self
            .paths
            .iter()
            .any(|path| matches!(path.kind, SourcePathKind::Line { row, .. } if polygon_row(row)))
            && !self.points.iter().any(|point| polygon_row(point.row))
    }

    /// Retire certified vanished line paths without removing original records
    /// or row slots. The working edge namespace stays dense; surviving value
    /// identities still use the same record and local vertex ordinals.
    pub(super) fn retire_line_paths(
        &mut self,
        ordered_paths: &[usize],
        work: &mut impl Work,
    ) -> Result<()> {
        if ordered_paths.is_empty() {
            return Ok(());
        }
        work.charge_product_into_error(self.paths.len(), 1)?;
        let mut retired = ordered_paths.iter().copied().peekable();
        let mut next = 0;
        for (index, path) in self.paths.iter_mut().enumerate() {
            let len = if retired.next_if_eq(&index).is_some() {
                debug_assert!(matches!(path.kind, SourcePathKind::Line { .. }));
                0
            } else {
                path.edges.len()
            };
            next = path.rebase_edges(next, len);
        }
        debug_assert_eq!(retired.len(), 0);
        Ok(())
    }

    /// Apply a certified boundary-face quotient. Preserve all surviving original
    /// record IDs and row/member slots; retired rims supply neither edges nor
    /// stored field votes. Working path and edge ordinals are rebased once.
    #[expect(
        clippy::debug_assert_with_mut_call,
        reason = "the pure retirement iterator is discarded immediately after checking for a leftover path"
    )]
    pub(super) fn retire_boundary_paths(
        &mut self,
        ordered_paths: &[BoundaryRetirement],
        work: &mut impl Work,
    ) -> Result<()> {
        // One prefix offset per path, plus the exclusive terminal boundary.
        let offset_count = self.paths.len().wrapping_add(1);
        work.charge_product_into_error(offset_count, 2)?;
        work.charge_product_into_error(self.polygons.len(), 1)?;
        let mut retired = ordered_paths
            .iter()
            .flat_map(|proof| {
                let (paths, background) = match proof {
                    BoundaryRetirement::Hole(path) => (*path..path.wrapping_add(1), None),
                    BoundaryRetirement::Member {
                        paths,
                        outside_selected,
                    } => (paths.clone(), Some(*outside_selected)),
                };
                let first = paths.start;
                paths.map(move |index| (index, background.filter(|_| index == first)))
            })
            .peekable();
        let mut path_offsets = Vec::with_capacity(offset_count);
        // Each distinct certified retirement accounts for at least one path.
        let mut live = Vec::with_capacity(self.paths.len().wrapping_sub(ordered_paths.len()));
        let mut edge = 0;
        for (index, mut path) in std::mem::take(&mut self.paths).into_iter().enumerate() {
            path_offsets.push(live.len());
            #[expect(
                clippy::indexing_slicing,
                reason = "the stored path record ID survives rebasing or retirement of the moving path"
            )]
            let record = &mut self.records[path.record];
            if let Some((_, background)) = retired.next_if(|&(path, _)| path == index) {
                match (background, path.kind) {
                    (None, SourcePathKind::Ring { hole: true, .. }) => {},
                    (
                        Some(outside_selected),
                        SourcePathKind::Ring {
                            polygon,
                            hole: false,
                            ..
                        },
                    ) => {
                        #[expect(
                            clippy::indexing_slicing,
                            reason = "the original ring owns an admitted polygon member that is not removed"
                        )]
                        let member = &mut self.polygons[polygon];
                        member.shellless_full = outside_selected;
                    },
                    _ => unreachable!("boundary quotient proof of the original path kind"),
                }
                *record = OriginalRecord::Retired;
            } else {
                *record = OriginalRecord::Path(live.len());
                edge = path.rebase_edges(edge, path.edges.len());
                live.push(path);
            }
        }
        debug_assert!(retired.next().is_none());
        path_offsets.push(live.len());
        for polygon in &mut self.polygons {
            #[expect(
                clippy::indexing_slicing,
                reason = "the original member range uses boundaries in this complete prefix census"
            )]
            let [first, last] =
                [polygon.paths.start, polygon.paths.end].map(|index| path_offsets[index]);
            polygon.paths = first..last;
        }
        self.paths = live;
        Ok(())
    }

    /// Original edge count, including constant edges and separately stored duplicates.
    pub(super) fn edge_count(&self) -> usize {
        self.paths.last().map_or(0, |path| path.edges.end)
    }

    /// Dense edge ordinals with their original path owners, without an edge index.
    pub(super) fn edge_paths(&self) -> impl Iterator<Item = (usize, &SourcePath)> + '_ {
        self.paths
            .iter()
            .flat_map(|path| path.edges.clone().map(move |edge| (edge, path)))
    }

    /// Borrow original endpoint attributes without staging a second edge pool.
    pub(super) fn edges(&self) -> impl Iterator<Item = [Point; 2]> + '_ {
        self.edge_paths().map(|(edge, path)| path.edge_points(edge))
    }

    pub(super) fn source_edges(&self) -> impl Iterator<Item = (usize, usize, [Point; 2])> + '_ {
        self.edge_paths()
            .map(|(edge, path)| (edge, path.record, path.edge_points(edge)))
    }

    /// Explicit Point records, excluding point aliases of original line/ring paths.
    ///
    /// Paths retain their strictly increasing interleaved record IDs. Their
    /// collapsed vertices remain with the path owner rather than supplying an
    /// extra independent point merely because native conditioning recorded one.
    pub(super) fn explicit_points(&self) -> impl Iterator<Item = &SourcePoint> + '_ {
        self.points.iter().filter(|point| {
            self.paths
                .binary_search_by_key(&point.record, |path| path.record)
                .is_err()
        })
    }

    fn append(
        &mut self,
        component: Component<'_>,
        row: usize,
        weight: Option<&ExactDyadic>,
        endpoint_odd: bool,
    ) -> Result<()> {
        match component {
            Component::Point(point) => {
                self.push_point(point, 0, row, weight.cloned());
                Ok(())
            },
            Component::LineString(line) => self
                .append_path(
                    line.as_coords(),
                    SourcePathKind::Line { row, endpoint_odd },
                    weight,
                )
                .map(|_| ()),
            Component::Polygon(polygon) => self.append_polygon(polygon, row, weight),
        }
    }

    pub(super) fn append_path(
        &mut self,
        coordinates: &CoordSeq,
        kind: SourcePathKind,
        weight: Option<&ExactDyadic>,
    ) -> Result<usize> {
        debug_assert!(match kind {
            SourcePathKind::Line { row, .. } => row < self.row_count,
            SourcePathKind::Ring { polygon, .. } => polygon == self.polygons.len(),
        });
        let start = self.edge_count();
        let end = start
            .checked_add(coordinates.coord_count().saturating_sub(1))
            .ok_or(ResourceError::SizeOverflow)?;
        let record = self.records.len();
        let path_index = self.paths.len();
        self.paths.push(SourcePath {
            record,
            coordinates: coordinates.clone(),
            edges: start..end,
            kind,
            weight: weight.cloned(),
        });
        self.records.push(OriginalRecord::Path(path_index));
        Ok(record)
    }

    fn append_polygon(
        &mut self,
        polygon: &Polygon,
        row: usize,
        weight: Option<&ExactDyadic>,
    ) -> Result<()> {
        if matches!(self.domain, TopologyDomain::Spherical(_)) && !polygon.is_surface() {
            return Err(GeometryErrorKind::message(
                "geographic source polygons require admitted interior sides",
            ));
        }
        let owner = self.polygons.len();
        let start = self.paths.len();
        let mut axes = CoordinateAxes::XY;
        self.paths.reserve(polygon.rings().len());
        for (index, ring) in polygon.rings().enumerate() {
            axes = axes.union(ring.coords().axes());
            self.append_path(
                ring.coords(),
                SourcePathKind::Ring {
                    polygon: owner,
                    hole: index != 0,
                    interior: polygon.ring_interior(index),
                },
                weight,
            )?;
        }
        self.polygons
            .push(SourcePolygon::new(row, start..self.paths.len(), axes));
        Ok(())
    }
}

crate::heapless!(OriginalRecord, SourcePolygon);

impl crate::HeapSize for SourcePath {
    fn heap_bytes(&self) -> usize {
        self.coordinates
            .logical_heap_bytes_saturating()
            .saturating_add(self.weight.heap_bytes())
    }
}

impl crate::HeapSize for SourcePoint {
    fn heap_bytes(&self) -> usize {
        self.weight.heap_bytes()
    }
}

impl crate::HeapSize for SourceCatalog {
    fn heap_bytes(&self) -> usize {
        self.paths
            .heap_bytes()
            .saturating_add(self.polygons.heap_bytes())
            .saturating_add(self.points.heap_bytes())
            .saturating_add(self.records.heap_bytes())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::geometry::ordinates::{
        NodeOrdinates, RequestRowInput, RootEvaluationContext, RootEvaluationStates, RootRequest,
        SourceParameterUncertainty,
    };
    use crate::geometry::types::SurfaceRing;
    use crate::geometry::{ExactRational, GeometryKind, LineSeq, ordinates};

    fn spherical_sources<'a>(
        frame: GeographicFrame,
        rows: impl ExactSizeIterator<Item = &'a Shape>,
        axes: CoordinateAxes,
    ) -> Result<SourceCatalog> {
        SourceCatalog::collect(TopologyDomain::Spherical(frame), rows, axes)
    }

    fn resolve_edge(
        sources: &SourceCatalog,
        root: RootId,
        axes: CoordinateAxes,
        parameter: ExactRational,
        metric: Option<&crate::crs::GeodesicMetric>,
    ) -> NodeOrdinates {
        let access = || Ok(metric.expect("this request requires source metric authority"));
        let mut states = RootEvaluationStates::default();
        let mut context = RootEvaluationContext::new(
            sources,
            metric.map(|_| &access as &ordinates::SourceArcMetricAccess<'_, '_, _>),
            &mut states,
        );
        context
            .resolve_rows(
                &[RequestRowInput {
                    axes,
                    requests: vec![
                        RootRequest::new_with_work(root, parameter, &mut Unmetered).unwrap(),
                    ],
                }],
                &mut Unmetered,
            )
            .unwrap()
            .pop()
            .unwrap()
    }

    #[test]
    fn full_and_directed_boundaries_retain_distinct_source_ownership() {
        let Shape::Polygon(raw) =
            crate::io::parse_wkt("POLYGON((0 0,4 0,4 4,0 4,0 0),(1 1,1 2,2 2,2 1,1 1))").unwrap()
        else {
            unreachable!();
        };
        let polygon = Polygon::surface(
            SurfaceRing::new(raw.shell().unwrap().clone(), SurfaceSide::Right),
            vec![SurfaceRing::new(
                raw.holes().next().unwrap().clone(),
                SurfaceSide::Left,
            )],
        );
        let original_x = polygon.shell().unwrap().coords().xs().as_ptr();
        let rows = [
            Shape::typed_empty(GeometryKind::Polygon, CoordinateAxes::XY),
            Shape::Polygon(Polygon::full()),
            Shape::Polygon(polygon),
        ];
        let sources =
            spherical_sources(GeographicFrame::crs84(), rows.iter(), CoordinateAxes::XY).unwrap();
        drop(rows);
        assert_eq!(sources.row_count, 3);
        assert_eq!(sources.polygons.len(), 2);
        assert_eq!(sources.polygons[0].row, 1);
        assert!(sources.polygons[0].paths.is_empty());
        assert_eq!(sources.polygons[1].row, 2);
        assert_eq!(sources.polygons[1].paths, 0..2);
        assert_eq!(sources.paths[0].coordinates.xs().as_ptr(), original_x);
        assert_eq!(sources.paths[0].coordinates.point_at(1).x, 4.0);
        assert!(sources.paths.iter().all(|path| path.weight.is_none()));
        assert!(matches!(sources.paths[0].kind, SourcePathKind::Ring {
            polygon: 1,
            hole: false,
            interior: Some(SurfaceSide::Right)
        }));
        assert!(matches!(sources.paths[1].kind, SourcePathKind::Ring {
            polygon: 1,
            hole: true,
            interior: Some(SurfaceSide::Left)
        }));
        assert_eq!(sources.paths[0].edges, 0..4);
        assert_eq!(sources.paths[1].edges, 4..8);
        assert_eq!(sources.edges().count(), 8);
        assert!(sources.points.is_empty());
    }

    #[test]
    fn attributed_shared_paths_keep_large_weights_without_expanding_source_edges() {
        let line = crate::io::parse_wkt("LINESTRING Z(0 0 10,1 0 20)").unwrap();
        let mut shared = Shape::geometry_collection(vec![line]).unwrap();
        for _ in 0..127 {
            shared = Shape::geometry_collection(vec![shared.clone(), shared]).unwrap();
        }
        let collect = |axes| {
            spherical_sources(GeographicFrame::crs84(), std::iter::once(&shared), axes).unwrap()
        };
        let xy = collect(CoordinateAxes::XY);
        assert_eq!(xy.paths.len(), 1);
        assert_eq!(xy.edge_count(), 1);
        assert!(xy.paths[0].weight.is_none());
        assert!(matches!(xy.paths[0].kind, SourcePathKind::Line {
            endpoint_odd: false,
            ..
        }));
        let attributed = collect(CoordinateAxes::XYZ);
        assert_eq!(attributed.paths.len(), 1);
        assert_eq!(attributed.edge_count(), 1);
        let weight = attributed.paths[0].weight.as_ref().unwrap();
        assert!(
            weight
                .cmp_magnitude(&ExactDyadic::from_f64(2.0_f64.powi(127)))
                .is_eq()
        );
        let [start, end] = attributed.edges().next().unwrap();
        assert_eq!((start.z(), end.z()), (Some(10.0), Some(20.0)));
    }

    #[test]
    fn root_row_resolves_weighted_original_records_after_coalescing() {
        let repeated_point = |value: f64, doublings| {
            let leaf = Shape::geometry_collection(vec![Shape::Point(Point::new_raw_axes(
                0.0,
                0.0,
                ZOrdinate(Some(value)),
                MOrdinate(None),
            ))])
            .unwrap();
            let mut shared = Shape::geometry_collection(vec![leaf; 4]).unwrap();
            for _ in 2..doublings {
                shared = Shape::geometry_collection(vec![shared.clone(), shared]).unwrap();
            }
            shared
        };
        let rows = [repeated_point(0.0, 128), repeated_point(90.0, 127)];
        let sources = SourceCatalog::collect(
            TopologyDomain::Spherical(GeographicFrame::crs84()),
            rows.iter(),
            CoordinateAxes::XYZ,
        )
        .unwrap();
        let mut work = Unmetered;
        let requests = vec![
            RootRequest::new_with_work(RootId::from_index(0), ExactRational::zero(), &mut work)
                .unwrap(),
            RootRequest::new_with_work(RootId::from_index(1), ExactRational::zero(), &mut work)
                .unwrap(),
        ];

        let resolved = ordinates::resolve_request_rows::<crate::crs::GeodesicMetric, _>(
            &[RequestRowInput {
                axes: CoordinateAxes::XYZ,
                requests,
            }],
            &sources,
            None,
            &mut work,
        )
        .unwrap();

        assert_eq!(resolved[0].z_value(), Some(30.0));
    }

    #[test]
    fn root_row_averages_crossing_z_and_drops_conflicting_m_once() {
        let first = crate::io::parse_wkt("LINESTRING ZM (0 0 10 1, 2 0 20 2)").unwrap();
        let second = crate::io::parse_wkt("LINESTRING ZM (0 1 30 9, 2 1 40 10)").unwrap();
        let sources = SourceCatalog::collect(
            TopologyDomain::Cartesian,
            [&first, &second].into_iter(),
            CoordinateAxes::XYZM,
        )
        .unwrap();
        let mut work = Unmetered;
        let requests = [0_u32, 1]
            .into_iter()
            .map(|root| {
                RootRequest::new_with_work(
                    RootId::from_index(root),
                    ExactRational::from_f64(0.5),
                    &mut work,
                )
                .unwrap()
            })
            .collect();
        let resolved = ordinates::resolve_request_rows::<crate::crs::GeodesicMetric, _>(
            &[RequestRowInput {
                axes: CoordinateAxes::XYZM,
                requests,
            }],
            &sources,
            None,
            &mut work,
        )
        .unwrap();

        assert_eq!(resolved[0].z_value(), Some(25.0));
        assert_eq!(resolved[0].m_value(), None);
    }

    #[test]
    fn adjacent_edges_bind_their_shared_vertex_record_once() {
        let line = crate::io::parse_wkt("LINESTRING Z(0 0 10,1 0 20,2 0 30)").unwrap();
        let crossing_source = crate::io::parse_wkt("LINESTRING Z(1 0 100,1 1 110)").unwrap();
        let sources = SourceCatalog::collect(
            TopologyDomain::Cartesian,
            [&line, &crossing_source].into_iter(),
            CoordinateAxes::XYZ,
        )
        .unwrap();
        let mut work = Unmetered;
        let requests = [
            (RootId::from_index(0), ExactRational::one()),
            (RootId::from_index(1), ExactRational::zero()),
            (RootId::from_index(2), ExactRational::zero()),
        ]
        .into_iter()
        .map(|(root, parameter)| RootRequest::new_with_work(root, parameter, &mut work).unwrap())
        .collect();
        let resolved = ordinates::resolve_request_rows::<crate::crs::GeodesicMetric, _>(
            &[RequestRowInput {
                axes: CoordinateAxes::XYZ,
                requests,
            }],
            &sources,
            None,
            &mut work,
        )
        .unwrap();

        assert_eq!(resolved[0].z_value(), Some(60.0));
    }

    #[test]
    fn separate_request_rows_keep_shared_site_attributes_scoped() {
        let rows = [
            crate::io::parse_wkt("POINT Z(0 0 10)").unwrap(),
            crate::io::parse_wkt("POINT Z(360 0 90)").unwrap(),
        ];
        let sources = SourceCatalog::collect(
            TopologyDomain::Chart(GeographicFrame::crs84()),
            rows.iter(),
            CoordinateAxes::XYZ,
        )
        .unwrap();
        let mut work = Unmetered;
        let request = |root, work: &mut Unmetered| {
            RootRequest::new_with_work(root, ExactRational::zero(), work).unwrap()
        };
        let requests = [
            RequestRowInput {
                axes: CoordinateAxes::XYZ,
                requests: vec![request(RootId::from_index(0), &mut work)],
            },
            RequestRowInput {
                axes: CoordinateAxes::XYZ,
                requests: vec![request(RootId::from_index(1), &mut work)],
            },
        ];
        let resolved = ordinates::resolve_request_rows::<crate::crs::GeodesicMetric, _>(
            &requests, &sources, None, &mut work,
        )
        .unwrap();

        assert_eq!(
            resolved
                .iter()
                .map(|value| value.z_value())
                .collect::<Vec<_>>(),
            [Some(10.0), Some(90.0)]
        );
    }

    #[test]
    fn source_line_endpoint_parity_counts_shared_owners_without_ordinate_weights() {
        let leaf = Shape::geometry_collection(vec![
            crate::io::parse_wkt("LINESTRING Z(0 0 10,1 0 20)").unwrap(),
        ])
        .unwrap();
        for (count, odd) in [(2, false), (3, true)] {
            let repeated = Shape::geometry_collection(vec![leaf.clone(); count]).unwrap();
            for axes in [CoordinateAxes::XY, CoordinateAxes::XYZ] {
                let sources =
                    spherical_sources(GeographicFrame::crs84(), std::iter::once(&repeated), axes)
                        .unwrap();
                assert_eq!(sources.paths.len(), 1);
                assert_eq!(sources.edge_count(), 1);
                assert!(matches!(
                    sources.paths[0].kind,
                    SourcePathKind::Line {
                        row: 0,
                        endpoint_odd
                    } if endpoint_odd == odd
                ));
                assert_eq!(sources.paths[0].weight.is_some(), axes.has_z());
            }
        }
    }

    #[test]
    fn roots_keep_interleaved_point_and_path_record_ids() {
        let rows = [
            crate::io::parse_wkt("POINT Z(0 0 10)").unwrap(),
            crate::io::parse_wkt("LINESTRING Z(1 0 20,2 0 30)").unwrap(),
            crate::io::parse_wkt("POINT Z(3 0 40)").unwrap(),
        ];
        let sources =
            spherical_sources(GeographicFrame::crs84(), rows.iter(), CoordinateAxes::XYZ).unwrap();
        assert_eq!(sources.paths[0].record, 1);
        assert_eq!(sources.points[0].record, 0);
        assert_eq!(sources.points[1].record, 2);
        assert_eq!(
            RootCatalog::source_record(&sources, RootId::from_index(1)),
            0
        );
        assert_eq!(
            RootCatalog::source_record(&sources, RootId::from_index(2)),
            2
        );
        assert_eq!(
            RootCatalog::source_vertex(&sources, RootId::from_index(0), true),
            1
        );
    }

    #[test]
    fn exact_collapsed_source_position_retains_both_original_endpoints() {
        for (end_measure, expected_measure) in [(7.0, Some(7.0)), (20.0, None)] {
            let source =
                crate::io::parse_wkt(&format!("LINESTRING ZM (0 0 10 7,0 0 20 {end_measure})"))
                    .unwrap();
            let catalog = SourceCatalog::collect(
                TopologyDomain::Cartesian,
                std::iter::once(&source),
                source.axes(),
            )
            .unwrap();
            let point = catalog
                .resolve_literal_position(
                    [ExactRational::zero(), ExactRational::zero()],
                    Point::new_raw_xy(0.0, 0.0),
                    CoordinateAxes::XYZM,
                    true,
                )
                .unwrap();
            assert_eq!((point.z(), point.m()), (Some(15.0), expected_measure));
            let estimated = catalog
                .resolve_literal_position(
                    [ExactRational::zero(), ExactRational::zero()],
                    Point::new_raw_xy(0.0, 0.0),
                    CoordinateAxes::XYZM,
                    false,
                )
                .unwrap();
            assert_eq!((estimated.z(), estimated.m()), (Some(10.0), Some(7.0)));
        }
    }

    #[test]
    fn collapsed_point_roots_alias_their_original_path_vertex() {
        let coordinates = CoordSeq::try_from_points(&[
            Point::new_raw_axes(0.0, 0.0, ZOrdinate(Some(10.0)), MOrdinate(Some(1.0))),
            Point::new_raw_axes(1.0, 0.0, ZOrdinate(Some(20.0)), MOrdinate(Some(2.0))),
        ])
        .unwrap();
        let mut sources = SourceCatalog::empty(TopologyDomain::Chart(GeographicFrame::crs84()), 1);
        let record = sources
            .append_path(
                &coordinates,
                SourcePathKind::Line {
                    row: 0,
                    endpoint_odd: true,
                },
                None,
            )
            .unwrap();
        sources.append_point_alias(coordinates.point_at(1), 1, 0, record);
        let edge = RootId::from_index(0);
        let point = RootId::from_index(1);

        assert_eq!(
            RootCatalog::source_value_id(
                &sources,
                edge,
                &ExactRational::one(),
                false,
                ordinates::RequestProvenance::Retained,
            ),
            RootCatalog::source_value_id(
                &sources,
                point,
                &ExactRational::zero(),
                true,
                ordinates::RequestProvenance::Retained,
            )
        );
        assert_ne!(
            RootCatalog::source_value_id(
                &sources,
                edge,
                &ExactRational::one(),
                false,
                ordinates::RequestProvenance::Projected(
                    ordinates::SourceParameterUncertainty::Exact,
                ),
            ),
            RootCatalog::source_value_id(
                &sources,
                point,
                &ExactRational::zero(),
                true,
                ordinates::RequestProvenance::Retained,
            )
        );
    }

    #[test]
    fn projected_endpoints_keep_generated_identity_and_parameter_accuracy() {
        let line = Shape::LineString(
            LineSeq::try_new(
                CoordSeq::try_from_points(&[
                    Point::new_raw_axes(0.0, 0.0, ZOrdinate(Some(10.0)), MOrdinate(Some(-0.0))),
                    Point::new_raw_axes(1.0, 0.0, ZOrdinate(Some(20.0)), MOrdinate(Some(2.0))),
                    Point::new_raw_axes(2.0, 0.0, ZOrdinate(Some(30.0)), MOrdinate(Some(4.0))),
                ])
                .unwrap(),
            )
            .unwrap(),
        );
        let point = Shape::Point(Point::new_raw_axes(
            0.0,
            0.0,
            ZOrdinate(Some(90.0)),
            MOrdinate(Some(0.0)),
        ));
        let shared_vertex_point = Shape::Point(Point::new_raw_axes(
            1.0,
            0.0,
            ZOrdinate(Some(100.0)),
            MOrdinate(Some(2.0)),
        ));
        let bounded_point = Shape::Point(Point::new_raw_axes(
            0.0,
            0.0,
            ZOrdinate(Some(90.0)),
            MOrdinate(Some(0.01)),
        ));
        let sources = SourceCatalog::collect(
            TopologyDomain::Cartesian,
            [&line, &point, &shared_vertex_point, &bounded_point].into_iter(),
            CoordinateAxes::XYZM,
        )
        .unwrap();
        let mut work = Unmetered;
        let retained =
            RootRequest::new_with_work(RootId::from_index(0), ExactRational::zero(), &mut work)
                .unwrap();
        let literal =
            RootRequest::new_with_work(RootId::from_index(2), ExactRational::zero(), &mut work)
                .unwrap();
        let projected_exact = RootRequest::projected_with_work(
            RootId::from_index(0),
            ExactRational::zero(),
            SourceParameterUncertainty::Exact,
            &mut work,
        )
        .unwrap();
        let projected_unqualified = RootRequest::projected_with_work(
            RootId::from_index(0),
            ExactRational::zero(),
            SourceParameterUncertainty::Unqualified,
            &mut work,
        )
        .unwrap();
        let projected_bounded = RootRequest::projected_with_work(
            RootId::from_index(0),
            ExactRational::zero(),
            SourceParameterUncertainty::Bounded(0.01),
            &mut work,
        )
        .unwrap();
        let bounded_literal =
            RootRequest::new_with_work(RootId::from_index(4), ExactRational::zero(), &mut work)
                .unwrap();
        let adjacent_end =
            RootRequest::new_with_work(RootId::from_index(0), ExactRational::one(), &mut work)
                .unwrap();
        let adjacent_projection = RootRequest::projected_with_work(
            RootId::from_index(1),
            ExactRational::zero(),
            SourceParameterUncertainty::Exact,
            &mut work,
        )
        .unwrap();
        let shared_vertex =
            RootRequest::new_with_work(RootId::from_index(3), ExactRational::zero(), &mut work)
                .unwrap();
        let rows = [
            RequestRowInput {
                axes: CoordinateAxes::XYZM,
                requests: vec![retained, projected_exact.clone(), literal.clone()],
            },
            RequestRowInput {
                axes: CoordinateAxes::XYZM,
                requests: vec![projected_exact, literal.clone()],
            },
            RequestRowInput {
                axes: CoordinateAxes::XYZM,
                requests: vec![projected_bounded, bounded_literal],
            },
            RequestRowInput {
                axes: CoordinateAxes::XYZM,
                requests: vec![projected_unqualified.clone(), literal],
            },
            RequestRowInput {
                axes: CoordinateAxes::XYZM,
                requests: vec![projected_unqualified],
            },
            RequestRowInput {
                axes: CoordinateAxes::XYZM,
                requests: vec![adjacent_end, adjacent_projection, shared_vertex],
            },
        ];
        let resolved = ordinates::resolve_request_rows::<crate::crs::GeodesicMetric, _>(
            &rows, &sources, None, &mut work,
        )
        .unwrap();

        assert_eq!(resolved[0].z_value(), Some(50.0));
        assert_eq!(resolved[1].z_value(), Some(50.0));
        assert_eq!(resolved[2].z_value(), Some(50.0));
        assert_eq!(resolved[3].z_value(), Some(50.0));
        assert_eq!(resolved[4].z_value(), Some(10.0));
        assert_eq!(resolved[5].z_value(), Some(60.0));
        assert_eq!(resolved[0].m_value(), Some(0.0));
        assert_eq!(resolved[1].m_value(), Some(0.0));
        assert_eq!(resolved[2].m_value(), Some(0.01));
        assert_eq!(resolved[3].m_value(), None);
        assert_eq!(
            resolved[4].m_value().unwrap().to_bits(),
            (-0.0_f64).to_bits()
        );
        assert_eq!(resolved[5].m_value(), Some(2.0));
    }

    #[test]
    fn chart_parameter_radius_reaches_final_measure_agreement() {
        let frame = GeographicFrame::crs84();
        let line = crate::io::parse_wkt("LINESTRING M(0 0 10,90 0 30)").unwrap();
        let point = Shape::Point(Point::new_raw_axes(
            45.0,
            0.0,
            ZOrdinate(None),
            MOrdinate(Some(20.0001)),
        ));
        let sources = SourceCatalog::collect(
            TopologyDomain::Chart(frame),
            [&line, &point].into_iter(),
            CoordinateAxes::XYM,
        )
        .unwrap();
        let metric = crate::crs::GeodesicMetric::from_model(
            &crate::crs::metric_model(Some("OGC:CRS84")).unwrap(),
        )
        .unwrap();
        let metric_access = || Ok(&metric);
        let mut work = Unmetered;
        let requests = [RequestRowInput {
            axes: CoordinateAxes::XYM,
            requests: vec![
                RootRequest::projected_with_work(
                    RootId::from_index(0),
                    ExactRational::from_f64(0.5),
                    SourceParameterUncertainty::Bounded(0.01),
                    &mut work,
                )
                .unwrap(),
                RootRequest::new_with_work(RootId::from_index(1), ExactRational::zero(), &mut work)
                    .unwrap(),
            ],
        }];
        let resolved = ordinates::resolve_request_rows::<crate::crs::GeodesicMetric, _>(
            &requests,
            &sources,
            Some(&metric_access),
            &mut work,
        )
        .unwrap();

        assert_eq!(resolved[0].m_value(), Some(20.0001));
    }

    #[test]
    fn scalar_and_packed_source_bindings_resolve_the_same_cancellation_measure() {
        let coordinates = CoordSeq::try_from_points(&[
            Point::new_raw_axes(0.0, 0.0, ZOrdinate(Some(10.0)), MOrdinate(Some(-1e300))),
            Point::new_raw_axes(1.0, 0.0, ZOrdinate(Some(90.0)), MOrdinate(Some(1e300))),
        ])
        .unwrap();
        let shape = Shape::LineString(LineSeq::try_new(coordinates.clone()).unwrap());
        let scalar = SourceCatalog::collect(
            TopologyDomain::Cartesian,
            std::iter::once(&shape),
            CoordinateAxes::XYZM,
        )
        .unwrap();
        let packed_row = ShapeRow::Packed(crate::geometry::storage::PackedRow::Lines {
            logical: 0,
            coords: &coordinates,
            vertices_start: 0,
            vertices_end: 2,
        });
        let packed = SourceCatalog::collect(
            TopologyDomain::Cartesian,
            std::iter::once(packed_row),
            CoordinateAxes::XYZM,
        )
        .unwrap();
        let mut work = Unmetered;
        let resolve = |sources: &SourceCatalog, work: &mut Unmetered| {
            ordinates::resolve_request_rows::<crate::crs::GeodesicMetric, _>(
                &[RequestRowInput {
                    axes: CoordinateAxes::XYZM,
                    requests: vec![
                        RootRequest::new_with_work(
                            RootId::from_index(0),
                            ExactRational::from_f64(0.5),
                            work,
                        )
                        .unwrap(),
                    ],
                }],
                sources,
                None,
                work,
            )
            .unwrap()
            .pop()
            .unwrap()
        };

        let scalar = resolve(&scalar, &mut work);
        let packed = resolve(&packed, &mut work);
        assert_eq!(scalar.z_value(), Some(50.0));
        assert_eq!(packed.z_value(), scalar.z_value());
        assert_eq!(scalar.m_value(), Some(0.0));
        assert_eq!(packed.m_value(), scalar.m_value());
    }

    #[rstest::rstest]
    #[case::quarter(0.25, 0.244_238_638_523_721_1)]
    #[case::half(0.5, 0.493_258_756_315_054_1)]
    #[case::near_start(1e-10, 9.704_670_472_213_267e-11)]
    #[cfg_attr(miri, ignore = "Miri cannot execute source CRS provider FFI")]
    fn original_root_attributes_follow_normal_arc_source_arclength(
        #[case] parameter: f64,
        #[case] expected_fraction: f64,
    ) {
        let metric = crate::crs::GeodesicMetric::from_model(
            &crate::crs::metric_model(Some("+proj=longlat +a=7 +rf=50 +type=crs")).unwrap(),
        )
        .unwrap();
        let grad = crate::geographic::AngularFactor::try_new("grad", std::f64::consts::PI / 200.0)
            .unwrap();
        for (frame, scale) in [
            (GeographicFrame::crs84(), 1.0),
            (
                GeographicFrame::try_new(grad, grad, 17.5).unwrap(),
                1.0 / 0.9,
            ),
        ] {
            for reverse in [false, true] {
                let mut records = [
                    Point::new_raw_axes(
                        0.0,
                        10.0 * scale,
                        ZOrdinate(Some(10.0)),
                        MOrdinate(Some(0.0)),
                    ),
                    Point::new_raw_axes(
                        130.0 * scale,
                        55.0 * scale,
                        ZOrdinate(Some(110.0)),
                        MOrdinate(Some(100.0)),
                    ),
                ];
                let mut parameter = ExactRational::from_f64(parameter);
                if reverse {
                    records.reverse();
                    parameter = ExactRational::one()
                        .try_subtract_with_work(&parameter, &mut Unmetered)
                        .unwrap();
                }
                let shape = Shape::LineString(
                    LineSeq::try_new(CoordSeq::try_from_points(&records).unwrap()).unwrap(),
                );
                let sources =
                    spherical_sources(frame, std::iter::once(&shape), CoordinateAxes::XYZM)
                        .unwrap();
                drop(shape);
                let values = resolve_edge(
                    &sources,
                    RootId::from_index(0),
                    CoordinateAxes::XYZM,
                    parameter,
                    Some(&metric),
                );
                // Independent 100-decimal central-section ellipse reference in
                // session/normal-fraction-reference.py. The 32-epsilon allowance
                // covers two numerical integrals, source basis and their ratio.
                approx::assert_relative_eq!(
                    values.m_value().unwrap(),
                    100.0 * expected_fraction,
                    epsilon = 0.0,
                    max_relative = 32.0 * f64::EPSILON,
                );
                approx::assert_relative_eq!(
                    values.z_value().unwrap(),
                    10.0 + 100.0 * expected_fraction,
                    epsilon = 0.0,
                    max_relative = 32.0 * f64::EPSILON,
                );
            }
        }
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute source CRS provider FFI")]
    fn spherical_root_keeps_an_exact_parameter_below_binary64_range() {
        let metric = crate::crs::GeodesicMetric::from_model(
            &crate::crs::metric_model(Some("+proj=longlat +R=7 +type=crs")).unwrap(),
        )
        .unwrap();
        let tiny = ExactRational::from_f64(f64::from_bits(1))
            .try_product_with_work(&ExactRational::from_f64(0.25), &mut Unmetered)
            .unwrap();
        for reverse in [false, true] {
            let mut records = [
                Point::new_raw_axes(0.0, 0.0, ZOrdinate(None), MOrdinate(Some(0.0))),
                Point::new_raw_axes(
                    90.0,
                    0.0,
                    ZOrdinate(None),
                    MOrdinate(Some(2.0_f64.powi(1000))),
                ),
            ];
            let parameter = if reverse {
                records.reverse();
                ExactRational::one()
                    .try_subtract_with_work(&tiny, &mut Unmetered)
                    .unwrap()
            } else {
                tiny.clone()
            };
            let shape = Shape::LineString(
                LineSeq::try_new(CoordSeq::try_from_points(&records).unwrap()).unwrap(),
            );
            let sources = spherical_sources(
                GeographicFrame::crs84(),
                std::iter::once(&shape),
                CoordinateAxes::XYM,
            )
            .unwrap();
            let values = resolve_edge(
                &sources,
                RootId::from_index(0),
                CoordinateAxes::XYM,
                parameter,
                Some(&metric),
            );
            // 2^-1076 × 2^1000 is an ordinary representable field value.
            assert_eq!(values.m_value(), Some(2.0_f64.powi(-76)));
        }
    }

    #[test]
    fn spherical_literal_root_endpoints_require_no_metric_authority() {
        let shape = crate::io::parse_wkt("LINESTRING M(0 0 -0,90 0 7)").unwrap();
        let sources = spherical_sources(
            GeographicFrame::crs84(),
            std::iter::once(&shape),
            CoordinateAxes::XYM,
        )
        .unwrap();
        let start = resolve_edge(
            &sources,
            RootId::from_index(0),
            CoordinateAxes::XYM,
            ExactRational::zero(),
            None,
        );
        let end = resolve_edge(
            &sources,
            RootId::from_index(0),
            CoordinateAxes::XYM,
            ExactRational::one(),
            None,
        );
        assert_eq!(start.m_value().unwrap().to_bits(), (-0.0_f64).to_bits());
        assert_eq!(end.m_value(), Some(7.0));
    }

    #[test]
    fn spherical_ring_closing_root_uses_the_first_original_attribute_record() {
        let Shape::Polygon(raw) =
            crate::io::parse_wkt("POLYGON ZM((0 0 -0 -0,2 0 1 1,0 2 2 2,0 0 0 0))").unwrap()
        else {
            unreachable!();
        };
        let shape = Shape::Polygon(Polygon::surface(
            SurfaceRing::new(raw.shell().unwrap().clone(), SurfaceSide::Left),
            Vec::new(),
        ));
        let sources = spherical_sources(
            GeographicFrame::crs84(),
            std::iter::once(&shape),
            CoordinateAxes::XYZM,
        )
        .unwrap();
        drop(shape);
        for (root, parameter) in [
            (RootId::from_index(0), ExactRational::zero()),
            (RootId::from_index(2), ExactRational::one()),
        ] {
            let value = resolve_edge(&sources, root, CoordinateAxes::XYZM, parameter, None);
            assert_eq!(value.z_value().unwrap().to_bits(), (-0.0_f64).to_bits());
            assert_eq!(value.m_value().unwrap().to_bits(), (-0.0_f64).to_bits());
        }
        let path = sources.paths.first().expect("one original shell");
        let closing_edge = path.edges.end.wrapping_sub(1);
        let closing = path.edge_endpoint(closing_edge, true);
        assert_eq!(closing.z().unwrap().to_bits(), (-0.0_f64).to_bits());
        assert_eq!(closing.m().unwrap().to_bits(), (-0.0_f64).to_bits());
        assert_eq!(path.edge_endpoint(closing_edge, false).m(), Some(2.0));
        // Source capture still shares the original coordinate storage.
        assert_eq!(
            sources.paths[0]
                .coordinates
                .point_at(3)
                .m()
                .unwrap()
                .to_bits(),
            0.0_f64.to_bits()
        );
    }

    #[test]
    fn ring_closure_binds_first_attributes_without_replacing_stored_xy() {
        let layout = OriginalSourcePathKind::Ring {
            first_source: 4,
            vertices: 3,
        };
        let start = Point::new_raw_axes(0.0, 2.0, ZOrdinate(Some(8.0)), MOrdinate(Some(9.0)));
        let first = Point::new_raw_axes(0.0, 0.0, ZOrdinate(Some(-0.0)), MOrdinate(Some(-0.0)));
        let closing = Point::new_raw_axes(-0.0, -0.0, ZOrdinate(Some(80.0)), MOrdinate(Some(90.0)));

        let [actual_start, actual_end] = layout.edge_points(6, [start, closing], Some(first));

        assert_eq!((actual_start.x, actual_start.y), (start.x, start.y));
        assert_eq!(actual_end.x.to_bits(), closing.x.to_bits());
        assert_eq!(actual_end.y.to_bits(), closing.y.to_bits());
        assert_eq!(actual_end.z().unwrap().to_bits(), (-0.0_f64).to_bits());
        assert_eq!(actual_end.m().unwrap().to_bits(), (-0.0_f64).to_bits());
    }
}
