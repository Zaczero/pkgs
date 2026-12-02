//! Prescribed subdivisions of the unchanged Cartesian source.
//!
//! Each derived span retains one named original carrier. Original face IDs,
//! endpoint fans and isolated hosts survive unchanged; degree-two event nodes
//! only subdivide their incident departures. Exact Cartesian composition lends
//! native interval clocks separately from rounded event witnesses and records.

use std::ops::Range;
use std::sync::Arc;

use super::{PublicationCause, RegionSource};
use crate::error::{ResourceError, Result};
use crate::geographic::GeodeticPole;
use crate::geometry::graph::support::PolygonFaces;
use crate::geometry::graph::{
    CellSelection, CellTopology, SelectedLayout, selected_layout, try_forward_dart,
};
use crate::geometry::ordinates::{
    RequestRowInput, RootCatalog as _, RootId, RootRequest, SourceParameterUncertainty,
};
use crate::geometry::overlay::FrozenPlanarComplex;
use crate::geometry::sources::{OriginalScope, SourceCatalog};
use crate::geometry::{
    CoordinateAxes, ExactRational, Point, SourceArcContext, SourceCurve, XY, interpolate_f64,
    point_on_segment, same_point, same_topological_coordinate,
};
use crate::work::Unmetered;

/// One immutable original construction, shared by all invocation-local views.
pub(super) type PlanarSource = Arc<FrozenPlanarComplex>;

/// A native source span restricted to a known subcarrier.
struct Span {
    /// Canonical forward departure of the unchanged source carrier.
    original: u32,
    /// Directed endpoints in this view's original-prefix/event namespace.
    nodes: [u32; 2],
}

/// A prescribed event; its preceding span carries its native parameter and owner.
struct Event {
    /// Floating witness used by coordinate execution, never source incidence.
    point: XY,
    /// Derived span arriving at this event in original forward order.
    previous: u32,
}

/// A source-only subdivision with unchanged original membership and records.
pub(in crate::geometry::space_conversion) struct PlanarSourceView {
    /// Sole owner of source membership, native carriers and original records.
    original: PlanarSource,
    spans: Vec<Span>,
    /// Derived span ranges in the original canonical span order.
    ranges: Vec<Range<u32>>,
    /// Event nodes follow the unchanged original node prefix.
    events: Vec<Event>,
    /// Known finite origin and its represented target pole.
    origin: Point,
    pole: GeodeticPole,
}

impl PlanarSourceView {
    /// Read one admitted subdivision span in this view's own namespace.
    #[expect(
        clippy::indexing_slicing,
        reason = "selected span ordinals come from this subdivision"
    )]
    fn span_at(&self, ordinal: usize) -> &Span {
        &self.spans[ordinal]
    }

    /// Read the carrier shared by the two directed departures.
    fn span_for_dart(&self, dart: u32) -> &Span {
        self.span_at((dart / 2) as usize)
    }

    /// Insert the selected inverse's fixed origin wherever it lies on a span.
    pub(super) fn pole(original: PlanarSource, origin: Point, pole: GeodeticPole) -> Result<Self> {
        let mut spans = Vec::with_capacity(original.span_count());
        let mut ranges = Vec::with_capacity(original.span_count());
        let mut events = Vec::new();
        for span in 0..original.span_count() {
            let dart = try_forward_dart(span)?;
            let [a, b] = original.span_endpoints(dart).map(XY::point);
            let cut =
                !same_point(a, origin) && !same_point(b, origin) && point_on_segment(origin, a, b);
            let children = if cut { 2 } else { 1 };
            let count = spans
                .len()
                .checked_add(children)
                .ok_or(ResourceError::SizeOverflow)?;
            let last_dart = count
                .wrapping_sub(1)
                .checked_mul(2)
                .and_then(|n| n.checked_add(1))
                .ok_or(ResourceError::SizeOverflow)?;
            u32::try_from(last_dart).map_err(|_| ResourceError::SizeOverflow)?;
            let first = spans.len() as u32;
            spans.reserve(children);
            let [mut start, end] = original.span_nodes(span);
            if cut {
                let node = u32::try_from(
                    original
                        .node_count()
                        .checked_add(events.len())
                        .ok_or(ResourceError::SizeOverflow)?,
                )
                .map_err(|_| ResourceError::SizeOverflow)?;
                events.push(Event {
                    point: XY::from(origin),
                    previous: spans.len() as u32,
                });
                spans.push(Span {
                    original: dart,
                    nodes: [start, node],
                });
                start = node;
            }
            spans.push(Span {
                original: dart,
                nodes: [start, end],
            });
            ranges.push(first..spans.len() as u32);
        }
        Ok(Self {
            original,
            spans,
            ranges,
            events,
            origin,
            pole,
        })
    }

    /// Subdivision span range covering this admitted original carrier in forward order.
    #[expect(
        clippy::indexing_slicing,
        reason = "a source dart names the original span whose subdivision range was stored"
    )]
    fn carrier_range(&self, original: u32) -> &Range<u32> {
        &self.ranges[(original / 2) as usize]
    }

    /// Only an unsplit carrier has the original full native clock.
    fn whole_carrier(&self, span: &Span) -> bool {
        self.carrier_range(span.original).len() == 1
    }

    /// Event origin, absent for every node in the unchanged original prefix.
    #[expect(
        clippy::indexing_slicing,
        reason = "admitted nodes after the original node census correspond to this view's event rows"
    )]
    fn event(&self, node: u32) -> Option<&Event> {
        (node as usize)
            .checked_sub(self.original.node_count())
            .map(|event| &self.events[event])
    }

    /// First departure replacing an original dart in that dart's direction.
    fn departure(&self, original: u32) -> u32 {
        let range = self.carrier_range(original);
        if original & 1 == 0 {
            range.start.wrapping_mul(2)
        } else {
            range.end.wrapping_sub(1).wrapping_mul(2) ^ 1
        }
    }

    /// Reuse original face selection and dimensional closure on the split cells.
    pub(super) fn selected_layout(&self) -> SelectedLayout {
        selected_layout(self, &self.selected_cells())
    }

    /// Selected geometry retains the original masks across prescribed cuts.
    fn selected_cells(&self) -> CellSelection {
        CellSelection {
            faces: (0..self.face_count())
                .map(|face| self.original.face_selected(face as u32))
                .collect(),
            spans: self
                .spans
                .iter()
                .map(|span| self.original.span_selected((span.original / 2) as usize))
                .collect(),
            nodes: (0..self.node_count())
                .map(|node| {
                    node < self.original.node_count() && self.original.node_selected(node as u32)
                })
                .collect(),
        }
    }
}

impl RegionSource for PlanarSourceView {
    fn geometry_selection(&self) -> Result<CellSelection> {
        Ok(self.selected_cells())
    }
    fn original_native_face(&self, face: u32) -> Option<u32> {
        self.original.original_native_face(face)
    }

    fn visit_original_native_intervals<
        Visitor: FnMut(super::source_view::OriginalNativeInterval) -> Result<()>,
    >(
        &self,
        dart: u32,
        mut visit: Visitor,
    ) -> Result<super::source_location::OriginalSampleProjection> {
        use super::source_location::OriginalSampleProjection;
        use super::source_view::OriginalNativeInterval;

        let span = self.span_for_dart(dart);
        if span.nodes == self.original.span_nodes((span.original / 2) as usize) {
            visit(OriginalNativeInterval::whole(span.original ^ (dart & 1)))?;
            return Ok(OriginalSampleProjection::Complete);
        }
        let mut directed = [ExactRational::zero(), ExactRational::zero()];
        for (node, parameter) in span.nodes.into_iter().zip(&mut directed) {
            let point = self.source_exact_site(node)?;
            *parameter = self.original.project_native_exact(span.original, &point)?;
            if parameter.try_cmp(&ExactRational::zero())?.is_lt()
                || parameter.try_cmp(&ExactRational::one())?.is_gt()
                || self
                    .original
                    .sample_native_fraction(span.original, parameter)?
                    != point
            {
                // A prescribed binary64 witness on the published chord need
                // not lie on the exact native carrier. It supplies no alias.
                return Ok(OriginalSampleProjection::Unresolved);
            }
        }
        // Both continuous native samplers are declared Cartesian affine laws.
        // Exact endpoint coefficients establish their entire composition;
        // neither rounded interval hints nor field ranges supply this clock.
        if dart & 1 != 0 {
            directed.reverse();
        }
        visit(OriginalNativeInterval::on_span(
            (span.original / 2) as usize,
            directed,
        ))?;
        Ok(OriginalSampleProjection::Complete)
    }

    fn visit_node_original_carriers<Visitor: FnMut(usize) -> Result<()>>(
        &self,
        node: u32,
        visit: Visitor,
    ) -> Result<()> {
        match self.event(node) {
            Some(event) => self
                .original
                .visit_original_carriers(self.span_at(event.previous as usize).original, visit),
            None => self.original.visit_node_original_carriers(node, visit),
        }
    }

    fn original_geometry(
        &self,
        address: &super::source_location::OriginalGeometryLocation,
    ) -> Result<[ExactRational; 2]> {
        self.original.original_geometry(address)
    }

    fn visit_original_carriers<Visitor: FnMut(usize) -> Result<()>>(
        &self,
        dart: u32,
        visit: Visitor,
    ) -> Result<()> {
        self.original
            .visit_original_carriers(self.span_for_dart(dart).original, visit)
    }

    fn recipient_layouts(&self) -> Option<Vec<SelectedLayout>> {
        self.original.recipient_layouts().map(|rows| {
            rows.into_iter()
                .map(|layout| {
                    layout.subdivided(|dart, output| {
                        let range = self.carrier_range(dart).clone();
                        if dart & 1 == 0 {
                            output.extend(range.map(|span| span.wrapping_mul(2)));
                        } else {
                            output.extend(range.rev().map(|span| span.wrapping_mul(2) ^ 1));
                        }
                    })
                })
                .collect()
        })
    }

    fn row_selection(&self, row: usize) -> Result<CellSelection> {
        self.scoped_cells(OriginalScope::Feature(row))
    }

    fn polygon_faces(&self) -> Option<PolygonFaces<'_>> {
        self.original.polygon_faces()
    }

    fn polygon_selection(&self, polygon: usize) -> Result<CellSelection> {
        self.scoped_cells(OriginalScope::Polygon(polygon))
    }
    fn native_span_coordinate_cover(&self, dart: u32) -> Result<Option<crate::geometry::Bounds>> {
        super::intervals::cartesian_carrier_cover(self, dart)
    }
    fn source_catalog(&self) -> &SourceCatalog {
        self.original.sources()
    }
    fn source_site(&self, node: u32) -> Result<Point> {
        Ok(self
            .event(node)
            .map_or_else(|| self.original.node(node), |event| event.point.point()))
    }
    fn source_exact_site(&self, node: u32) -> Result<[ExactRational; 2]> {
        self.event(node).map_or_else(
            || self.original.source_exact_site(node),
            |event| {
                Ok([
                    ExactRational::from_f64(event.point.x),
                    ExactRational::from_f64(event.point.y),
                ])
            },
        )
    }
    fn sample_native(&self, dart: u32, parameter: f64) -> Result<Point> {
        let span = self.span_for_dart(dart);
        let parameter = if dart & 1 == 0 {
            parameter
        } else {
            1.0 - parameter
        };
        if parameter == 0.0 {
            return self.source_site(span.nodes[0]);
        }
        if same_topological_coordinate(parameter, 1.0) {
            return self.source_site(span.nodes[1]);
        }
        if self.whole_carrier(span) {
            self.original
                .sample_native(span.original, interpolate_f64(0.0, 1.0, parameter))
        } else {
            let [a, b] = span.nodes.map(|node| self.source_site(node));
            SourceCurve::<crate::crs::GeodesicMetric>::new([a?, b?], SourceArcContext::cartesian())?
                .sample_xy(parameter)
        }
    }
    fn project_native(&self, dart: u32, point: Point) -> Result<f64> {
        let span = self.span_for_dart(dart);
        let parameter = if self.whole_carrier(span) {
            self.original
                .project_native(span.original, point)?
                .clamp(0.0, 1.0)
        } else {
            let [a, b] = span.nodes.map(|node| self.source_site(node));
            SourceCurve::<crate::crs::GeodesicMetric>::new([a?, b?], SourceArcContext::cartesian())?
                .projection_parameter(point)?
        };
        Ok(if dart & 1 == 0 {
            parameter
        } else {
            1.0 - parameter
        })
    }
    fn sample_native_exact(&self, dart: u32, parameter: f64) -> Result<[ExactRational; 2]> {
        super::sample_planar_exact(self, dart, parameter)
    }
    fn sample_native_fraction(
        &self,
        dart: u32,
        parameter: &ExactRational,
    ) -> Result<[ExactRational; 2]> {
        super::sample_planar_fraction(self, dart, parameter)
    }
    fn project_native_exact(&self, dart: u32, point: &[ExactRational; 2]) -> Result<ExactRational> {
        super::project_planar_exact(self, dart, point)
    }
    fn source_intervals(&self, dart: u32) -> Result<Vec<(RootId, [f64; 2])>> {
        self.original
            .source_intervals(self.span_for_dart(dart).original ^ (dart & 1))
    }
    fn source_ranges(&self, dart: u32) -> Result<Vec<(RootId, [ExactRational; 2])>> {
        self.original
            .source_ranges(self.span_for_dart(dart).original ^ (dart & 1))
    }
    fn request_nodes(&self, nodes: &[u32], axes: CoordinateAxes) -> Result<Vec<RequestRowInput>> {
        nodes
            .iter()
            .map(|&node| {
                let Some(event) = self.event(node) else {
                    return Ok(self
                        .original
                        .request_nodes(&[node], axes)?
                        .pop()
                        .expect("one original native request row"));
                };
                let mut requests = Vec::new();
                let dart = self.span_at(event.previous as usize).original;
                for (root, interval) in
                    super::coalesced_intervals(self.original.source_intervals(dart)?)
                {
                    let curve = SourceCurve::<crate::crs::GeodesicMetric>::from_root(
                        self.original
                            .sources()
                            .source_root(root)
                            .expect("original source root"),
                        None,
                    )?;
                    requests.push(RootRequest::projected_with_work(
                        root,
                        ExactRational::from_f64(
                            curve
                                .projection_parameter(event.point.point())?
                                .clamp(interval[0], interval[1]),
                        ),
                        SourceParameterUncertainty::Unqualified,
                        &mut Unmetered,
                    )?);
                }
                Ok(RequestRowInput { axes, requests })
            })
            .collect()
    }
    fn original_endpoints(&self, node: u32, root: RootId) -> Result<[bool; 2]> {
        if self.event(node).is_none() {
            self.original.original_endpoints(node, root)
        } else {
            Ok([false; 2])
        }
    }
    fn native_publication_causes(
        &self,
        node: u32,
        roots: &[RootRequest],
    ) -> Result<Vec<PublicationCause>> {
        if same_point(self.source_site(node)?, self.origin) {
            Ok(roots
                .iter()
                .flat_map(|request| {
                    [false, true].map(|leg| PublicationCause::PolePort {
                        root: request.root(),
                        north: matches!(self.pole, GeodeticPole::North),
                        leg,
                    })
                })
                .collect())
        } else {
            Ok(Vec::new())
        }
    }
}

impl PlanarSourceView {
    /// Preserve original support on the existing degree-two source subdivision.
    fn scoped_cells(&self, scope: OriginalScope) -> Result<CellSelection> {
        let mut original = self.original.scoped_selection(scope)?;
        let mut nodes = std::mem::take(&mut original.nodes);
        let selected = |span: &Span| original.span_selected((span.original / 2) as usize);
        let spans = self.spans.iter().map(selected).collect();
        nodes.extend(
            self.events
                .iter()
                .map(|event| selected(self.span_at(event.previous as usize))),
        );
        Ok(CellSelection {
            faces: original.faces,
            spans,
            nodes,
        })
    }
}

impl CellTopology for PlanarSourceView {
    fn node_count(&self) -> usize {
        self.original.node_count().wrapping_add(self.events.len())
    }
    fn span_count(&self) -> usize {
        self.spans.len()
    }
    fn face_count(&self) -> usize {
        self.original.face_count()
    }
    fn span_nodes(&self, span: usize) -> [u32; 2] {
        self.span_at(span).nodes
    }
    fn left_face(&self, dart: u32) -> u32 {
        self.original
            .left_face(self.span_for_dart(dart).original ^ (dart & 1))
    }
    fn successor(&self, dart: u32) -> u32 {
        let span = dart / 2;
        let original = self.span_at(span as usize).original;
        let range = self.carrier_range(original);
        if dart & 1 == 0 && span.wrapping_add(1) < range.end {
            dart.wrapping_add(2)
        } else if dart & 1 != 0 && span > range.start {
            dart.wrapping_sub(2)
        } else {
            self.departure(self.original.successor(original ^ (dart & 1)))
        }
    }
    fn incident_darts(&self, node: u32) -> impl Iterator<Item = u32> + '_ {
        let native = ((node as usize) < self.original.node_count())
            .then_some(node)
            .into_iter()
            .flat_map(|node| self.original.incident_darts(node))
            .map(|dart| self.departure(dart));
        let added = self.event(node).into_iter().flat_map(|event| {
            [
                event.previous.wrapping_mul(2) ^ 1,
                event.previous.wrapping_add(1).wrapping_mul(2),
            ]
        });
        native.chain(added)
    }
    fn isolated_hosts(&self) -> impl Iterator<Item = (u32, u32)> + '_ {
        self.original.isolated_hosts()
    }
}
