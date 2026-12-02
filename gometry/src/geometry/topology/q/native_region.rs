//! Native support views and areal queries on one existing encoded Q drawing.
//!
//! The spatial indexes borrow incidence by ordinal. They neither node emitted
//! rings nor reconstruct membership from unsigned source-ring interiors.

use super::host_sweep::{compare_spans_at, east_face_of_span, span_x_slope};
use super::{
    ChartPole, ExactGeographicRectangleLocation, ExactGeographicTopology, GeometryErrorKind, Loc,
    Point, QNodeId, Result, RetainedQDrawing, lift_query_point, point_on_exact_segment,
};
use crate::geographic::{GeographicFrame, ScalarGeographicView};
use crate::geometry::graph::CellTopology;
use crate::geometry::graph::support::{
    OriginalSupport, PolygonMembership, PolygonSupport, RowSupport,
};
use crate::geometry::interval::Interval;
use crate::geometry::segment_index::YStabbingIndex;
use crate::geometry::source_support::SourcePointLocation;
use crate::geometry::sources::SourceCatalog;
use crate::geometry::topology::ExactChartPoint;
use crate::geometry::{Shape, canonical_f64_bits};
use crate::work::Unmetered;

/// A directed native curve with its source-row areal-boundary label.
///
/// Add `frame.longitude().period() * turns` symbolically. Physical incidence
/// also contains structural meridians; callers select source support separately.
#[derive(Clone, Copy, Debug)]
pub(crate) struct NativeChartCurve {
    pub(crate) points: [Point; 2],
    pub(crate) turns: [u8; 2],
    /// Whether the two sides differ in area membership, independently of line selection.
    pub(crate) areal: bool,
    /// Actual directed physical curve use in the owning native drawing.
    pub(crate) dart: u32,
}

/// A light canonical source owner for consumers that need no mesh scaffold.
pub(crate) struct NativeChartSource {
    topology: ExactGeographicTopology,
    drawing: RetainedQDrawing,
    rows: RowSupport,
    /// Original polygon-member projection, prepared only by `build_original`.
    polygons: Option<PolygonSupport>,
}

/// Selected native Chart support with operation-local derived query indexes.
///
/// The canonical owner supplies its topology, drawing and row-zero support
/// together. Query indexes cannot outlive that owner. Mesh consumers borrow
/// their existing construction; grid consumers may use `NativeChartSource`.
pub(crate) struct NativeChartQuery<'a> {
    topology: &'a ExactGeographicTopology,
    drawing: &'a RetainedQDrawing,
    rows: &'a RowSupport,
    nodes: Vec<((u64, u64), u32)>,
    spans: YStabbingIndex<usize>,
    curves: Vec<NativeChartCurve>,
    isolated: Vec<Point>,
    extent: AreaExtent,
}

/// Constant selected support is sealed while the native face labels are built.
#[derive(Clone, Copy, PartialEq, Eq)]
enum AreaExtent {
    Empty,
    Partial,
    Full,
}

/// Canonical incidence at a query, before applying an operand or partition label.
enum NativeChartCell {
    Node(u32),
    Span(usize),
    Face(u32),
}

impl std::fmt::Debug for NativeChartQuery<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("NativeChartQuery")
            .field("nodes", &self.drawing.node_count())
            .field("curves", &self.curves.len())
            .finish_non_exhaustive()
    }
}

impl NativeChartSource {
    /// Prepare one standalone operand in its actual angular frame.
    pub(crate) fn build(shape: &Shape, frame: GeographicFrame) -> Result<Self> {
        Self::build_with_support::<false>(shape, frame, "source query")
    }

    /// Retain original polygon membership on the same light native construction.
    ///
    /// Independent lines and points remain in the feature's closed support but
    /// do not enter polygon membership. Collapsed polygon support is retained.
    /// No mesh scaffold or second source inventory is built. Native construction
    /// failures retain the invoking `operation`.
    pub(in crate::geometry) fn build_original(
        shape: &Shape,
        frame: GeographicFrame,
        operation: &'static str,
    ) -> Result<Self> {
        Self::build_with_support::<true>(shape, frame, operation)
    }

    fn build_with_support<const MEMBERS: bool>(
        shape: &Shape,
        frame: GeographicFrame,
        operation: &'static str,
    ) -> Result<Self> {
        let view = ScalarGeographicView::try_new(frame, shape)
            .map_err(|error| GeometryErrorKind::message(error.to_string()))?;
        let topology = ExactGeographicTopology::from_views(frame, std::iter::once(view))?;
        let drawing = RetainedQDrawing::build(&topology, operation, &mut Unmetered)?;
        let (rows, polygons) = if MEMBERS {
            let OriginalSupport { rows, polygons } =
                drawing.original_support(&topology, &mut Unmetered)?;
            (rows, Some(polygons))
        } else {
            (drawing.row_support(&topology, &mut Unmetered)?, None)
        };
        Ok(Self {
            topology,
            drawing,
            rows,
            polygons,
        })
    }

    /// Borrow this source's actual encoded nodes, directed spans and global faces.
    pub(in crate::geometry) fn cells(&self) -> &impl CellTopology {
        &self.drawing
    }

    /// Original records and member identities from this same construction.
    pub(in crate::geometry) const fn source_catalog(&self) -> &SourceCatalog {
        &self.topology.sources.source_catalog
    }

    /// Closed polygon-only membership, when requested by `build_original`.
    ///
    /// `None` means membership was not prepared. An original source without
    /// polygons instead returns a membership whose union is empty. Its cell
    /// ordinals belong to `cells()`, including residual spans and points.
    pub(in crate::geometry) fn polygon_membership(&self) -> Option<PolygonMembership<'_>> {
        self.polygons
            .as_ref()
            .map(|polygons| polygons.membership(&self.rows, self.source_catalog()))
    }

    /// Actual directed native endpoints and integral lifts for an owner-issued dart.
    ///
    /// The native encoder supplies the branch and pole gauges. No rounded source
    /// parameter or original-field eligibility is inferred from these coordinates.
    /// An incident physical dart need not be selected source support: structural
    /// seam guards have coordinates but no original source binding.
    pub(in crate::geometry) fn curve(&self, dart: u32) -> NativeChartCurve {
        let areal = self.rows.face(0, self.drawing.left_face(dart))
            != self.rows.face(0, self.drawing.left_face(dart ^ 1));
        self.drawing.encoded_curve(dart, areal)
    }

    /// One actual native spelling of a current point support, without fields.
    ///
    /// Curve traversal uses `curve()` to retain each directed bank and pole gauge.
    pub(in crate::geometry) fn point(&self, node: u32) -> Point {
        self.drawing.node_point(node)
    }

    /// Query indexes borrow the canonical owner and end before it is dropped.
    pub(crate) fn query(&self) -> Result<NativeChartQuery<'_>> {
        NativeChartQuery::borrow(&self.topology, &self.drawing, &self.rows)
    }
}

impl RetainedQDrawing {
    /// Issue a directed branch with actual port spellings, without endpoint refitting.
    pub(in crate::geometry::topology) fn encoded_curve(
        &self,
        dart: u32,
        areal: bool,
    ) -> NativeChartCurve {
        let record = self.dart(dart);
        let ports = [record.from_port.0, record.to_port.0];
        NativeChartCurve {
            points: ports.map(|port| {
                let point = self.graph.site_xy(port);
                Point::new_raw_xy(point.x, point.y)
            }),
            turns: ports.map(|port| self.graph.longitude_turn(port)),
            areal,
            dart,
        }
    }
}

#[expect(
    clippy::indexing_slicing,
    reason = "all node, port, span and face ordinals come from this one immutable drawing; its row products and derived indexes share those domains"
)]
impl<'a> NativeChartQuery<'a> {
    /// Derive indexes from one existing canonical operand without rebuilding it.
    pub(in crate::geometry::topology) fn borrow(
        topology: &'a ExactGeographicTopology,
        drawing: &'a RetainedQDrawing,
        rows: &'a RowSupport,
    ) -> Result<Self> {
        let frame = topology.sources.frame;
        let mut nodes = Vec::with_capacity(drawing.cells.ports.len());
        for port in &drawing.cells.ports {
            let point = drawing.graph.sites[port.id.0 as usize];
            let longitude = frame
                .longitude()
                .canonicalize(point.x)
                .map_err(|error| GeometryErrorKind::message(error.to_string()))?
                .get();
            nodes.push((
                (canonical_f64_bits(longitude), canonical_f64_bits(point.y)),
                port.node.0,
            ));
        }
        nodes.sort_unstable();
        nodes.dedup_by_key(|(point, _)| *point);
        let mut curves = Vec::with_capacity(drawing.span_count());
        let mut indexed = Vec::with_capacity(drawing.cells.spans.len());
        for (span, sides) in drawing.faces.span_global_faces.iter().enumerate() {
            let Some([left, right]) = *sides else {
                continue;
            };
            indexed.push(span);
            let dart = drawing.cells.span_darts[span].expect("physical span has a directed use");
            let areal = rows.face(0, left.0) != rows.face(0, right.0);
            if areal
                || (!rows.face(0, left.0) && rows.span(0, dart.0 as usize / 2) != Loc::Exterior)
            {
                curves.push(drawing.encoded_curve(dart.0, areal));
            }
        }
        let mut isolated = Vec::new();
        for node in &drawing.cells.nodes {
            if rows.node(0, node.id.0 as usize) == Loc::Exterior {
                continue;
            }
            let absorbed = drawing.incident_darts(node.id.0).any(|dart| {
                rows.face(0, drawing.left_face(dart))
                    || rows.span(0, dart as usize / 2) != Loc::Exterior
            });
            let host = drawing.faces.source_node_host(node.id);
            if absorbed || host.is_some_and(|host| rows.face(0, host.0)) {
                continue;
            }
            let port = drawing.cells.first_node_port(node.id);
            let point = drawing.graph.sites[port.0 as usize];
            isolated.push(Point::new_raw_xy(point.x, point.y));
        }
        let spans = YStabbingIndex::build(indexed, |&span| {
            let ends = drawing
                .cells
                .span_at(span)
                .ports
                .map(|port| drawing.graph.sites[port.0 as usize]);
            let [a, b] = ends;
            // Only Y participates in stabbing. Native source coordinates are
            // finite stored doubles, so these latitude extents are exact.
            (a.x.min(b.x), a.x.max(b.x), a.y.min(b.y), a.y.max(b.y))
        })?;
        let covered = (0..drawing.face_count())
            .filter(|&face| {
                rows.face(
                    0,
                    u32::try_from(face).expect("native faces have admitted u32 IDs"),
                )
            })
            .count();
        let extent = if covered == 0 {
            AreaExtent::Empty
        } else if covered == drawing.face_count() {
            AreaExtent::Full
        } else {
            AreaExtent::Partial
        };
        Ok(Self {
            topology,
            drawing,
            rows,
            nodes,
            spans,
            curves,
            isolated,
            extent,
        })
    }

    pub(crate) fn curves(&self) -> &[NativeChartCurve] {
        &self.curves
    }

    pub(crate) const fn frame(&self) -> GeographicFrame {
        self.topology.sources.frame
    }

    /// Continuous encoded curve with its retained branch, independent of the
    /// selected measuring surface. `curve` is an ordinal in `curves()`.
    /// Original contributor bindings remain with the canonical source catalogue.
    #[cfg(test)]
    pub(crate) fn metric_curve(&self, curve: usize) -> Result<crate::crs::ChartEdge> {
        let curve = self.curves.get(curve).ok_or_else(|| {
            GeometryErrorKind::message("native Chart curve index is out of range")
        })?;
        let frame = self.frame();
        let [start, end] = curve.points;
        let endpoints = [
            frame.longitude().canonicalize(start.x),
            frame.longitude().canonicalize(end.x),
        ];
        let [first, last] = endpoints;
        let first = first.map_err(|error| GeometryErrorKind::message(error.to_string()))?;
        let last = last.map_err(|error| GeometryErrorKind::message(error.to_string()))?;
        let [first_turn, last_turn] = curve.turns;
        let displacement = crate::geographic::RetainedChartDisplacement::from_native_endpoints(
            [first, last],
            i64::from(last_turn).wrapping_sub(i64::from(first_turn)),
        );
        crate::crs::ChartEdge::from_retained(start, end, frame, displacement)
    }

    /// Conservative closed-area relation for ordered bounds in native angular units.
    /// Native longitude windows may use any integral bank; uncertainty retains
    /// the candidate. This does not substitute for exact area membership.
    #[cfg(test)]
    pub(crate) fn may_intersect(&self, bounds: crate::geometry::Bounds) -> Result<bool> {
        self.candidate_intersects(bounds, false)
    }

    /// Candidate admission for the complete closed support, including residual
    /// lines and isolated points. True results require ordinary refinement.
    pub(crate) fn support_may_intersect(&self, bounds: crate::geometry::Bounds) -> Result<bool> {
        self.candidate_intersects(bounds, true)
    }

    /// Prove complete closed-area coverage of an ordered native rectangle.
    /// False requests boundary refinement and does not establish noncoverage.
    pub(crate) fn area_covers_bounds(&self, bounds: crate::geometry::Bounds) -> Result<bool> {
        let frame = self.frame();
        let south = frame.chart_pole_latitude(ChartPole::South);
        let north = frame.chart_pole_latitude(ChartPole::North);
        if !self.has_area()
            || [bounds.minx(), bounds.miny(), bounds.maxx(), bounds.maxy()]
                .iter()
                .any(|coordinate| !coordinate.is_finite())
            || bounds.miny() < south
            || bounds.maxy() > north
            || bounds.minx() >= bounds.maxx()
            || bounds.miny() >= bounds.maxy()
        {
            return Ok(false);
        }
        if self.is_full() {
            return Ok(true);
        }
        let x = f64::midpoint(bounds.minx(), bounds.maxx());
        let y = f64::midpoint(bounds.miny(), bounds.maxy());
        if self.area_location(Point::new_raw_xy(x, y))? != Loc::Interior {
            return Ok(false);
        }
        for pole in [south, north] {
            if bounds.miny() <= pole
                && pole <= bounds.maxy()
                && self.area_location(Point::new_raw_xy(x, pole))? == Loc::Exterior
            {
                return Ok(false);
            }
        }
        for curve in self.curves.iter().filter(|curve| curve.areal) {
            let [a, b] = curve.points;
            // The area is closed. Boundary along a rectangle side cannot
            // remove its closure once the connected open rectangle is filled.
            if a.y.max(b.y) <= bounds.miny() || a.y.min(b.y) >= bounds.maxy() {
                continue;
            }
            let width = Interval::exact(bounds.maxx()).sub(Interval::exact(bounds.minx()));
            if canonical_f64_bits(a.x) == canonical_f64_bits(b.x)
                && curve.turns[0] == curve.turns[1]
                && width.upper() < frame.longitude().period()
            {
                let longitude = frame
                    .longitude()
                    .canonicalize(a.x)
                    .map_err(|error| GeometryErrorKind::message(error.to_string()))?;
                let left = frame
                    .longitude()
                    .canonicalize(bounds.minx())
                    .map_err(|error| GeometryErrorKind::message(error.to_string()))?;
                let right = frame
                    .longitude()
                    .canonicalize(bounds.maxx())
                    .map_err(|error| GeometryErrorKind::message(error.to_string()))?;
                if longitude == left || longitude == right {
                    continue;
                }
            }
            if curve_may_intersect(curve, bounds, frame.longitude().period()) {
                return Ok(false);
            }
        }
        Ok(true)
    }

    /// Exact closed-support relation to one ordered rectangle when its
    /// longitude banks fit the retained native query's rectangle proof.
    ///
    /// `None` retains the candidate for the ordinary source-query refinement.
    pub(crate) fn classify_bounds(
        &self,
        bounds: crate::geometry::Bounds,
    ) -> Result<Option<ExactGeographicRectangleLocation>> {
        self.topology.classify_rectangle(bounds)
    }

    fn candidate_intersects(&self, bounds: crate::geometry::Bounds, lower: bool) -> Result<bool> {
        if !lower && !self.has_area() {
            return Ok(false);
        }
        if [bounds.minx(), bounds.miny(), bounds.maxx(), bounds.maxy()]
            .iter()
            .any(|value| !value.is_finite())
        {
            return Ok(true);
        }
        let frame = self.frame();
        let south = frame.chart_pole_latitude(ChartPole::South);
        let north = frame.chart_pole_latitude(ChartPole::North);
        if bounds.maxy() < south || bounds.miny() > north {
            return Ok(false);
        }
        if self.is_full() {
            return Ok(true);
        }
        let center = Point::new_raw_xy(
            f64::midpoint(bounds.minx(), bounds.maxx()),
            f64::midpoint(bounds.miny().max(south), bounds.maxy().min(north)),
        );
        if if lower {
            self.covers(center)?
        } else {
            self.area_location(center)? != Loc::Exterior
        } {
            return Ok(true);
        }
        // A pole belongs to every closed longitude window reaching that
        // latitude, including when its incident curve uses a distant port.
        for pole in [south, north] {
            if bounds.miny() <= pole && pole <= bounds.maxy() {
                let point = Point::new_raw_xy(center.x, pole);
                if if lower {
                    self.covers(point)?
                } else {
                    self.area_location(point)? != Loc::Exterior
                } {
                    return Ok(true);
                }
            }
        }
        let period = Interval::exact(frame.longitude().period());
        for curve in self.curves.iter().filter(|curve| lower || curve.areal) {
            if curve_may_intersect(curve, bounds, frame.longitude().period()) {
                return Ok(true);
            }
        }
        if lower {
            for point in &self.isolated {
                if point.y < bounds.miny() || point.y > bounds.maxy() {
                    continue;
                }
                if point.y.to_bits() == north.to_bits() || point.y.to_bits() == south.to_bits() {
                    return Ok(true);
                }
                let copies = Interval::exact(point.x)
                    .sub(Interval::from_bounds(bounds.minx(), bounds.maxx()))
                    .div(period);
                if may_contain_integer_copy(copies) {
                    return Ok(true);
                }
            }
        }
        Ok(false)
    }

    pub(crate) fn isolated_points(&self) -> &[Point] {
        &self.isolated
    }

    pub(crate) fn has_area(&self) -> bool {
        self.extent != AreaExtent::Empty
    }

    pub(crate) fn is_full(&self) -> bool {
        self.extent == AreaExtent::Full
    }

    /// Area membership excludes residual points and lines at the query.
    pub(crate) fn area_location(&self, point: Point) -> Result<Loc> {
        self.locate(point)
            .map(|(location, _)| location.edge_atom_location())
    }

    /// Closed membership includes unabsorbed lower-dimensional source support.
    pub(crate) fn covers(&self, point: Point) -> Result<bool> {
        self.locate(point)
            .map(|(location, _)| location.location != Loc::Exterior)
    }

    /// Closed area membership for a face selection over this same drawing.
    ///
    /// A shared locator serves every partition label. No per-component copy of
    /// world-sized row-support columns or a second incidence construction is needed.
    pub(in crate::geometry::topology) fn covers_face_selection(
        &self,
        point: Point,
        selected: impl Fn(u32) -> bool,
    ) -> Result<bool> {
        let drawing = self.drawing;
        Ok(match self.locate_cell(point)? {
            NativeChartCell::Face(face) => selected(face),
            NativeChartCell::Span(span) => drawing.faces.span_global_faces[span]
                .expect("physical span has its two faces")
                .into_iter()
                .any(|face| selected(face.0)),
            NativeChartCell::Node(node) => {
                let mut darts = drawing.incident_darts(node).peekable();
                if darts.peek().is_some() {
                    darts.any(|dart| selected(drawing.left_face(dart)))
                } else {
                    selected(
                        drawing
                            .faces
                            .source_node_host(QNodeId(node))
                            .expect("isolated node has its host")
                            .0,
                    )
                }
            },
        })
    }

    fn locate(&self, point: Point) -> Result<(SourcePointLocation, u32)> {
        let (drawing, rows) = (self.drawing, self.rows);
        Ok(match self.locate_cell(point)? {
            NativeChartCell::Face(face) => self.face_location(face),
            NativeChartCell::Span(span) => {
                let [left, right] =
                    drawing.faces.span_global_faces[span].expect("physical span has its two faces");
                let dart =
                    drawing.cells.span_darts[span].expect("physical span has its directed use");
                (
                    SourcePointLocation {
                        location: rows.span(0, dart.0 as usize / 2),
                        area: rows.face(0, left.0) || rows.face(0, right.0),
                    },
                    left.0,
                )
            },
            NativeChartCell::Node(node) => {
                let mut darts = drawing.incident_darts(node);
                let (area, face) = darts.next().map_or_else(
                    || {
                        let face = drawing
                            .faces
                            .source_node_host(QNodeId(node))
                            .expect("isolated native node has its host face")
                            .0;
                        (rows.face(0, face), face)
                    },
                    |dart| {
                        let face = drawing.left_face(dart);
                        (
                            rows.face(0, face)
                                || darts.any(|dart| rows.face(0, drawing.left_face(dart))),
                            face,
                        )
                    },
                );
                (
                    SourcePointLocation {
                        location: rows.node(0, node as usize),
                        area,
                    },
                    face,
                )
            },
        })
    }

    /// Original face germ outside the complete union of this drawing's rows.
    ///
    /// Node and span contacts choose an incident face only after closed
    /// membership establishes that every incident selected cell is absent.
    /// The returned face belongs to this query's borrowed native drawing.
    pub(crate) fn unoccupied_face_at(&self, point: Point) -> Result<Option<u32>> {
        Ok(match self.locate_cell(point)? {
            NativeChartCell::Face(face) => (!self.rows.any_face(face)).then_some(face),
            NativeChartCell::Span(span) => {
                let dart = self.drawing.cells.span_darts[span]
                    .expect("physical span has its directed use");
                (!self.rows.any_span(dart.0 as usize / 2)).then(|| {
                    self.drawing.faces.span_global_faces[span]
                        .expect("physical span has its two faces")[0]
                        .0
                })
            },
            NativeChartCell::Node(node) => {
                if self.rows.any_node(node as usize) {
                    None
                } else {
                    Some(self.drawing.incident_darts(node).next().map_or_else(
                        || {
                            self.drawing
                                .faces
                                .source_node_host(QNodeId(node))
                                .expect("isolated node has its host face")
                                .0
                        },
                        |dart| self.drawing.left_face(dart),
                    ))
                }
            },
        })
    }

    fn locate_cell(&self, point: Point) -> Result<NativeChartCell> {
        let (topology, drawing) = (self.topology, self.drawing);
        let frame = topology.sources.frame;
        let longitude = frame
            .longitude()
            .canonicalize(point.x)
            .map_err(|error| GeometryErrorKind::message(error.to_string()))?
            .get();
        let point = Point::new_raw_xy(longitude, point.y);
        let pole = frame.chart_pole_at(point.y);
        let node = pole.map_or_else(
            || {
                self.nodes
                    .binary_search_by_key(
                        &(canonical_f64_bits(point.x), canonical_f64_bits(point.y)),
                        |&(point, _)| point,
                    )
                    .ok()
                    .map(|index| self.nodes[index].1)
            },
            |pole| {
                drawing
                    .cells
                    .nodes
                    .iter()
                    .find(|node| node.pole == Some(pole))
                    .map(|node| node.id.0)
            },
        );
        if let Some(node) = node {
            return Ok(NativeChartCell::Node(node));
        }
        let point = super::super::exact::source_chart_point(frame, point);
        let point = lift_query_point(frame, &drawing.cells.cut, &point)?;
        if let Some(pole) = pole {
            let interval = drawing.cells.cut_index.pole_interval_id(pole)?;
            return Ok(NativeChartCell::Face(
                drawing.faces.cut_interval_faces[interval.0 as usize].0,
            ));
        }
        self.locate_lifted_cell(&point)
    }

    /// Connected original faces immediately left and right of a whole ordinary
    /// directed chord. An interior contact or change of lifted sheet requires
    /// subdivision. This queries the original partition, not selected occupancy.
    pub(in crate::geometry) fn exact_directed_fragment_faces(
        &self,
        source: &[[crate::geometry::ExactRational; 2]; 2],
    ) -> Result<Option<[u32; 2]>> {
        use crate::geometry::topology::exact::exact_segment_contacts;
        let frame = self.topology.sources.frame;
        let cut = &self.drawing.cells.cut;
        let raw = source
            .clone()
            .map(|[x, y]| ExactChartPoint::from_rationals(x, y));
        let [a, b] = raw
            .each_ref()
            .map(|point| lift_query_point(frame, cut, point));
        let probe = [a?, b?];
        if probe[0] == probe[1]
            || probe[0].x.try_subtract(&raw[0].x)? != probe[1].x.try_subtract(&raw[1].x)?
        {
            return Ok(None);
        }
        let mut complete_wall = None;
        for (span, faces) in self.drawing.faces.span_global_faces.iter().enumerate() {
            let Some(faces) = faces else { continue };
            let wall = self
                .drawing
                .cells
                .span_at(span)
                .ports
                .map(|port| &self.drawing.cells.port(port).point);
            let mut terminal = [None, None];
            let mut interior = false;
            exact_segment_contacts(probe.each_ref(), wall, &mut Unmetered, |_, t, u, _| {
                if t.is_zero() {
                    terminal[0] = Some(u);
                } else if t.is_one() {
                    terminal[1] = Some(u);
                } else {
                    interior = true;
                }
                Ok(())
            })?;
            if interior {
                return Ok(None);
            }
            if let [Some(first), Some(last)] = terminal {
                let mut sides = faces.map(|face| face.0);
                if first.try_cmp(&last)?.is_gt() {
                    sides.reverse();
                }
                if complete_wall.replace(sides).is_some() {
                    return Ok(None);
                }
            }
        }
        if let Some(sides) = complete_wall {
            return Ok(Some(sides));
        }
        let midpoint = ExactChartPoint::from_rationals(
            probe[0].x.try_midpoint(&probe[1].x)?,
            probe[0].y.try_midpoint(&probe[1].y)?,
        );
        Ok(match self.locate_lifted_cell(&midpoint)? {
            NativeChartCell::Face(face) => Some([face; 2]),
            NativeChartCell::Span(_) | NativeChartCell::Node(_) => None,
        })
    }

    fn locate_lifted_cell(&self, point: &ExactChartPoint) -> Result<NativeChartCell> {
        let drawing = self.drawing;
        let mut nearest = None;
        let mut contact = None;
        let mut failure = None;
        let query_y = point.y.round()?;
        let _ = self.spans.for_each_at_y(query_y, |&span| {
            let result = (|| -> Result<()> {
                let record = drawing.cells.span_at(span);
                let [a, b] = record.ports.map(|port| &drawing.cells.port(port).point);
                if point_on_exact_segment(point, a, b)? {
                    contact = Some(NativeChartCell::Span(span));
                    return Ok(());
                }
                let (low, high) = if a.y.try_cmp(&b.y)?.is_lt() {
                    (&a.y, &b.y)
                } else {
                    (&b.y, &a.y)
                };
                if low.try_cmp(&point.y)?.is_gt() || high.try_cmp(&point.y)?.is_le() {
                    return Ok(());
                }
                let (x, _) =
                    span_x_slope(&drawing.cells.ports, &drawing.cells.spans, span, &point.y)?;
                if x.try_cmp(&point.x)?.is_ge() {
                    return Ok(());
                }
                if let Some(previous) = nearest
                    && !compare_spans_at(
                        &drawing.cells.ports,
                        &drawing.cells.spans,
                        previous,
                        span,
                        &point.y,
                        1,
                    )?
                    .is_lt()
                {
                    return Ok(());
                }
                nearest = Some(span);
                Ok(())
            })();
            match result {
                Err(error) => {
                    failure = Some(error);
                    std::ops::ControlFlow::Break(())
                },
                Ok(()) if contact.is_some() => std::ops::ControlFlow::Break(()),
                Ok(()) => std::ops::ControlFlow::Continue(()),
            }
        });
        if let Some(error) = failure {
            return Err(error);
        }
        if let Some(contact) = contact {
            return Ok(contact);
        }
        if let Some(span) = nearest {
            let face = east_face_of_span(&drawing.cells, span)?;
            return Ok(NativeChartCell::Face(drawing.faces.sewn_face(face).0));
        }
        let interval = drawing.cells.cut_index.interval_at(&point.y, 1)?;
        Ok(NativeChartCell::Face(
            drawing.faces.cut_interval_faces[interval.id.0 as usize].0,
        ))
    }

    fn face_location(&self, face: u32) -> (SourcePointLocation, u32) {
        let area = self.rows.face(0, face);
        (
            SourcePointLocation {
                location: if area { Loc::Interior } else { Loc::Exterior },
                area,
            },
            face,
        )
    }
}

/// Periodic image contact with an encoded curve's conservative native box.
fn curve_may_intersect(
    curve: &NativeChartCurve,
    bounds: crate::geometry::Bounds,
    period: f64,
) -> bool {
    let [a, b] = curve.points;
    if a.y.max(b.y) < bounds.miny() || a.y.min(b.y) > bounds.maxy() {
        return false;
    }
    let period = Interval::exact(period);
    let [first_turn, last_turn] = curve.turns;
    let first = Interval::exact(a.x).add(period.mul(Interval::exact(f64::from(first_turn))));
    let last = Interval::exact(b.x).add(period.mul(Interval::exact(f64::from(last_turn))));
    let x = Interval::from_bounds(
        first.lower().min(last.lower()),
        first.upper().max(last.upper()),
    );
    let copies = x
        .sub(Interval::from_bounds(bounds.minx(), bounds.maxx()))
        .div(period);
    may_contain_integer_copy(copies)
}

/// Test whether an outward interval can contain an integral longitude turn.
/// Unknown or unbounded endpoints cannot exclude a candidate.
fn may_contain_integer_copy(copies: Interval) -> bool {
    let lower = copies.lower();
    let upper = copies.upper();
    if !lower.is_finite() || !upper.is_finite() {
        return true;
    }
    let first_turn = lower.ceil();
    let last_turn = upper.floor();
    first_turn <= last_turn
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::geometry::Polygon;
    use crate::geometry::graph::{ArealLayout, selected_layout};
    use crate::geometry::topology::SelectedChartComplex;
    use crate::geometry::types::{SurfaceRing, SurfaceSide};

    #[test]
    fn original_polygon_selection_keeps_collapsed_support_without_independent_supplies() {
        let shape = crate::io::parse_wkt(
            "GEOMETRYCOLLECTION(\
             POLYGON((0 0,4 0,4 4,2 4,2 7,2 4,0 4,0 0)),\
             LINESTRING(2 5,2 6),POINT(9 9),\
             POLYGON((20 0,22 0,24 0,20 0)))",
        )
        .unwrap();
        let source =
            NativeChartSource::build_original(&shape, GeographicFrame::crs84(), "buffer").unwrap();
        let cells = source.cells();
        let selection = source
            .polygon_membership()
            .expect("original construction retains member membership")
            .union_selection();
        assert_eq!(source.source_catalog().polygons.len(), 2);
        let independent_point = (0..cells.node_count())
            .find(|&node| {
                let point = source.point(node as u32);
                matches!((point.x, point.y), (9.0, 9.0))
            })
            .unwrap();
        assert!(!selection.node_selected(independent_point));
        let mut independent_line = false;
        assert_eq!(selection.spans.len(), cells.span_count());
        for (span, &selected) in selection.spans.iter().enumerate() {
            let curve = source.curve((span as u32).wrapping_mul(2));
            if curve
                .points
                .iter()
                .all(|point| matches!(point.x, 2.0) && (5.0..=6.0).contains(&point.y))
            {
                independent_line = true;
                assert!(
                    !selected,
                    "an independent line on a canceled polygon spur adds no polygon support"
                );
            }
        }
        assert!(
            independent_line,
            "the native scene retains the independent line"
        );
        let layout = selected_layout(cells, &selection);
        assert!(matches!(layout.areal, ArealLayout::Boundaries(_)));
        assert!(layout.points.is_empty());
        assert_eq!(layout.lines.len(), 1);
        let mut limits = [f64::INFINITY, f64::NEG_INFINITY];
        for &dart in layout.lines[0].darts() {
            let curve = source.curve(dart);
            assert!(!curve.areal);
            for point in curve.points {
                assert_eq!(point.y, 0.0);
                limits = [limits[0].min(point.x), limits[1].max(point.x)];
            }
        }
        assert_eq!(limits, [20.0, 24.0]);
    }

    #[test]
    fn original_native_curves_retain_each_pole_gauge_and_directed_turns() {
        let shape = crate::io::parse_wkt("MULTILINESTRING((0 80,0 90),(30 80,30 90))").unwrap();
        let source =
            NativeChartSource::build_original(&shape, GeographicFrame::crs84(), "buffer").unwrap();
        let cells = source.cells();
        let pole = (0..cells.node_count())
            .find(|&node| matches!(source.point(node as u32).y, 90.0))
            .unwrap() as u32;
        let mut gauges = Vec::new();
        for dart in cells.incident_darts(pole) {
            let bindings = source
                .drawing
                .span_bindings(&source.topology, dart)
                .collect::<Vec<_>>();
            if bindings.is_empty() {
                assert_eq!(source.rows.span(0, dart as usize / 2), Loc::Exterior);
                continue;
            }
            assert_ne!(source.rows.span(0, dart as usize / 2), Loc::Exterior);
            assert_eq!(bindings.len(), 1);
            let curve = source.curve(dart);
            assert_eq!([curve.points[0].y, curve.points[1].y], [90.0, 80.0]);
            assert_eq!(curve.points[0].x, curve.points[1].x);
            assert_eq!(
                curve.turns[0], curve.turns[1],
                "a meridian has no longitude travel"
            );
            let input = bindings[0].owner().source_edge.0;
            assert_eq!(curve.points[0].x, if input == 0 { 0.0 } else { 30.0 });
            assert!(input < 2);
            assert!(
                !bindings[0].forward(),
                "departure reverses the authored meridian"
            );
            let interval = bindings[0].source_interval(&mut Unmetered).unwrap();
            assert!(interval.start.is_zero() && interval.end.is_one());
            let reverse = source.curve(dart ^ 1);
            assert_eq!(reverse.points.map(|point| point.xy()), [
                curve.points[1].xy(),
                curve.points[0].xy()
            ]);
            assert_eq!(reverse.turns, [curve.turns[1], curve.turns[0]]);
            gauges.push(curve.points[0].x);
        }
        gauges.sort_unstable_by(f64::total_cmp);
        assert_eq!(gauges, [0.0, 30.0]);
        let query = source.query().unwrap();
        assert!(!query.has_area());
        for (point, covered) in [
            (Point::new_raw_xy(0.0, 85.0), true),
            (Point::new_raw_xy(30.0, 85.0), true),
            (Point::new_raw_xy(0.0, 90.0), true),
            (Point::new_raw_xy(-180.0, 85.0), false),
            (Point::new_raw_xy(0.0, -90.0), false),
        ] {
            assert_eq!(query.covers(point).unwrap(), covered);
        }
    }

    #[test]
    fn unoccupied_germs_reject_every_recipient_in_a_shared_drawing() {
        let rows = [
            crate::io::parse_wkt("POINT(20 20)").unwrap(),
            crate::io::parse_wkt("POLYGON((0 0,10 0,10 10,0 10,0 0))").unwrap(),
            crate::io::parse_wkt("LINESTRING(12 4,12 6)").unwrap(),
        ];
        let source = SelectedChartComplex::build_rows(&rows, GeographicFrame::crs84()).unwrap();
        let query = source.area_query().unwrap();
        for point in [
            Point::new_raw_xy(20.0, 20.0),
            Point::new_raw_xy(5.0, 5.0),
            Point::new_raw_xy(0.0, 5.0),
            Point::new_raw_xy(12.0, 5.0),
        ] {
            assert!(query.unoccupied_face_at(point).unwrap().is_none());
        }
        assert!(
            query
                .unoccupied_face_at(Point::new_raw_xy(30.0, 30.0))
                .unwrap()
                .is_some()
        );
    }

    #[test]
    fn unoccupied_face_germs_keep_holes_distinct_and_reject_closed_support() {
        let input = crate::io::parse_wkt(
            "GEOMETRYCOLLECTION (POLYGON ((0 0,10 0,10 10,0 10,0 0),(4 4,6 4,6 6,4 6,4 4)), LINESTRING (12 4,12 6), POINT (15 5))",
        ).unwrap();
        let source = NativeChartSource::build(&input, GeographicFrame::crs84()).unwrap();
        let query = source.query().unwrap();
        for point in [
            Point::new_raw_xy(1.0, 1.0),
            Point::new_raw_xy(0.0, 1.0),
            Point::new_raw_xy(12.0, 5.0),
            Point::new_raw_xy(15.0, 5.0),
        ] {
            assert!(query.unoccupied_face_at(point).unwrap().is_none());
        }
        let hole = query
            .unoccupied_face_at(Point::new_raw_xy(5.0, 5.0))
            .unwrap()
            .unwrap();
        let outside = query
            .unoccupied_face_at(Point::new_raw_xy(20.0, 20.0))
            .unwrap()
            .unwrap();
        assert_ne!(
            hole, outside,
            "distinct complement components keep their native faces"
        );
        for face in [
            hole,
            outside,
            query
                .unoccupied_face_at(Point::new_raw_xy(0.0, 90.0))
                .unwrap()
                .unwrap(),
        ] {
            assert!(!source.rows.face(0, face));
        }
    }

    #[test]
    fn selected_side_is_not_replaced_by_the_stored_rectangle() {
        let Shape::Polygon(input) = crate::io::parse_wkt("POLYGON((0 0,0 2,2 2,2 0,0 0))").unwrap()
        else {
            unreachable!()
        };
        let shape = Shape::Polygon(Polygon::surface(
            SurfaceRing::new(input.shell().unwrap().clone(), SurfaceSide::Left),
            Vec::new(),
        ));
        let source = NativeChartSource::build(&shape, GeographicFrame::crs84()).unwrap();
        let region = source.query().unwrap();
        assert_eq!(
            region.area_location(Point::new_raw_xy(40.0, 0.0)).unwrap(),
            Loc::Interior
        );
        assert_eq!(
            region.area_location(Point::new_raw_xy(1.0, 1.0)).unwrap(),
            Loc::Exterior
        );
        assert!(!region.curves().is_empty());
        assert!(
            region
                .area_covers_bounds(crate::geometry::Bounds::new_raw(39.0, -1.0, 41.0, 1.0,))
                .unwrap()
        );
        assert!(
            !region
                .area_covers_bounds(crate::geometry::Bounds::new_raw(360.5, 0.5, 361.5, 1.5,))
                .unwrap()
        );
    }

    #[test]
    fn horizontal_query_uses_the_existing_above_vertex_germ() {
        let shape = crate::io::parse_wkt("POLYGON((-1 1,0 0,1 1,-1 1))").unwrap();
        let source = NativeChartSource::build(&shape, GeographicFrame::crs84()).unwrap();
        let region = source.query().unwrap();
        assert_eq!(
            region.area_location(Point::new_raw_xy(2.0, 0.0)).unwrap(),
            Loc::Exterior
        );
        assert_eq!(
            region.area_location(Point::new_raw_xy(0.0, 0.5)).unwrap(),
            Loc::Interior
        );
        assert_eq!(
            region.area_location(Point::new_raw_xy(0.0, 0.0)).unwrap(),
            Loc::Boundary
        );
    }

    #[test]
    fn full_and_aliased_lower_support_keep_distinct_meaning() {
        let source =
            NativeChartSource::build(&Shape::Polygon(Polygon::full()), GeographicFrame::crs84())
                .unwrap();
        let full = source.query().unwrap();
        assert!(full.is_full());
        assert!(full.has_area());
        assert!(full.curves().is_empty());
        assert_eq!(
            full.area_location(Point::new_raw_xy(0.0, 90.0)).unwrap(),
            Loc::Interior
        );
        assert!(
            !full
                .may_intersect(crate::geometry::Bounds::new_raw(0.0, 91.0, 1.0, 92.0,))
                .unwrap()
        );
        let alias = crate::io::parse_wkt("LINESTRING(0 0,360 0)").unwrap();
        let source = NativeChartSource::build(&alias, GeographicFrame::crs84()).unwrap();
        let point = source.query().unwrap();
        assert!(!point.has_area());
        assert!(point.covers(Point::new_raw_xy(0.0, 0.0)).unwrap());
        assert!(!point.covers(Point::new_raw_xy(100.0, 0.0)).unwrap());
        assert_eq!(
            point.area_location(Point::new_raw_xy(0.0, 0.0)).unwrap(),
            Loc::Exterior
        );
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native angular-unit recognition")]
    fn native_frame_keeps_angular_units_orientation_and_periodic_banks() {
        use crate::geographic::{AngularFactor, GeographicAxisOrientation};
        let frame = GeographicFrame::try_new_with_orientation(
            AngularFactor::try_new("longitude unit", std::f64::consts::PI / 200.0).unwrap(),
            AngularFactor::try_new("latitude unit", 1.0).unwrap(),
            0.25,
            GeographicAxisOrientation::from_axis_directions(false, true),
        )
        .unwrap();
        let shape = crate::io::parse_wkt("POLYGON((2 0.01,4 0.01,4 0.02,2 0.02,2 0.01))").unwrap();
        let source = NativeChartSource::build(&shape, frame).unwrap();
        let query = source.query().unwrap();
        assert_eq!(query.frame(), frame);
        assert_eq!(
            query
                .area_location(Point::new_raw_xy(403.0, 0.015))
                .unwrap(),
            Loc::Interior
        );
        assert_eq!(
            query
                .area_location(Point::new_raw_xy(363.0, 0.015))
                .unwrap(),
            Loc::Exterior
        );
        assert!(
            query
                .may_intersect(crate::geometry::Bounds::new_raw(802.5, 0.012, 803.5, 0.018,))
                .unwrap()
        );
        assert!(
            !query
                .may_intersect(crate::geometry::Bounds::new_raw(40.0, 0.012, 42.0, 0.018,))
                .unwrap()
        );
        assert!(
            !query
                .may_intersect(crate::geometry::Bounds::new_raw(2.5, 2.0, 3.5, 3.0,))
                .unwrap()
        );
        for index in 0..query.curves().len() {
            assert_eq!(query.metric_curve(index).unwrap().frame(), frame);
        }
    }

    #[test]
    fn candidate_windows_keep_lower_support_and_pole_identity() {
        use crate::geometry::Bounds;
        let pole_line = crate::io::parse_wkt("LINESTRING(0 80,0 90)").unwrap();
        let source = NativeChartSource::build(&pole_line, GeographicFrame::crs84()).unwrap();
        let query = source.query().unwrap();
        let pole_window = Bounds::new_raw(40.0, 89.0, 50.0, 90.0);
        assert!(query.support_may_intersect(pole_window).unwrap());
        assert!(!query.may_intersect(pole_window).unwrap());
        assert!(
            !query
                .support_may_intersect(Bounds::new_raw(40.0, 80.0, 50.0, 85.0))
                .unwrap()
        );
        let alias = crate::io::parse_wkt("LINESTRING(0 0,360 0)").unwrap();
        let source = NativeChartSource::build(&alias, GeographicFrame::crs84()).unwrap();
        let query = source.query().unwrap();
        assert!(
            query
                .support_may_intersect(Bounds::new_raw(719.0, -1.0, 721.0, 1.0))
                .unwrap()
        );
        assert!(
            !query
                .support_may_intersect(Bounds::new_raw(100.0, -1.0, 101.0, 1.0))
                .unwrap()
        );
    }

    #[test]
    fn rectangle_coverage_uses_selected_boundaries_of_the_complete_union() {
        use crate::geometry::Bounds;
        let shape = crate::io::parse_wkt(
            "GEOMETRYCOLLECTION(POLYGON((0 0,2 0,2 2,0 2,0 0)),\
            POLYGON((2 0,4 0,4 2,2 2,2 0)))",
        )
        .unwrap();
        let source = NativeChartSource::build(&shape, GeographicFrame::crs84()).unwrap();
        let query = source.query().unwrap();
        assert!(
            query
                .area_covers_bounds(Bounds::new_raw(1.5, 0.5, 2.5, 1.5))
                .unwrap()
        );
        let shape =
            crate::io::parse_wkt("POLYGON((0 0,10 0,10 10,0 10,0 0),(2 2,3 2,3 3,2 3,2 2))")
                .unwrap();
        let source = NativeChartSource::build(&shape, GeographicFrame::crs84()).unwrap();
        let query = source.query().unwrap();
        assert_eq!(
            query.area_location(Point::new_raw_xy(5.0, 5.0)).unwrap(),
            Loc::Interior
        );
        assert!(
            !query
                .area_covers_bounds(Bounds::new_raw(1.0, 1.0, 9.0, 9.0))
                .unwrap()
        );
    }
}
