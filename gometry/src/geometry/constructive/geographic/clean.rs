//! Whole-owner visibility and original-field publication of native normal walks.
//!
//! Requested normal primitives share the footprint's actual sampled curves.
//! Native interval direction and incidence retain source order; numerical
//! inverses are used only for field requests and remain explicitly unqualified.

use std::collections::BTreeMap;

use super::curves::{CurveProgram, CurveSpan, CurveStation, InputContours, OffsetInterval};
use super::drawing::InputDrawing;
use super::fields::{OriginalPath, Source};
use crate::crs::GeodesicMetric;
use crate::error::Result;
use crate::geometry::constructive::offset::row;
use crate::geometry::graph::{CellTopology as _, forward_dart};
use crate::geometry::ordinates::{
    RequestRowInput, RootId, RootRequest, SourceParameterUncertainty, resolve_request_rows,
};
use crate::geometry::proximity::same_position;
use crate::geometry::{
    CoordSeq, CoordinateAxes, Coordinates as _, ExpansionBudget, GeometryErrorKind, GeometryKind,
    LineSeq, MOrdinate, Point, Shape, SourceArcContext, TopologyDomain, ZOrdinate, distance,
};
use crate::work::Unmetered;

/// Original path recipients and their source-CRS field authority.
pub(super) struct Row<'shape, 'access, 'metric> {
    original: &'shape Shape,
    paths: Vec<&'shape CoordSeq>,
    sources: Vec<Source>,
    context: SourceArcContext<'access, 'metric, GeodesicMetric>,
}

/// One requested proxy's source order and unchanged construction correspondence.
///
/// `owner` addresses the original nonempty-path directory; `order` is this
/// proxy's occurrence in that requested walk, never a numerical inverse.
#[derive(Clone, Copy)]
pub(super) enum RequestedInput {
    /// Actual directed sampler interval, with its own two endpoint stations.
    Arc {
        span: CurveSpan,
        owner: usize,
        order: usize,
        /// Which proxy ends are actual forward-sampler ends, not map cuts.
        endpoints: [bool; 2],
    },
    /// One actual endpoint receipt of a collapsed sampler interval.
    Point {
        station: CurveStation,
        owner: usize,
        order: usize,
    },
}

impl RequestedInput {
    const fn order(self) -> (usize, usize) {
        match self {
            Self::Arc { owner, order, .. } | Self::Point { owner, order, .. } => (owner, order),
        }
    }
}

/// Append requested native proxies with their actual source order and receipts.
///
/// Coincident sampler ends remain distinct point receipts. The native backend
/// chooses its input representation without another staging allocation.
pub(super) fn append_requested<T>(
    inputs: &mut Vec<T>,
    contours: InputContours,
    domain: TopologyDomain,
    mut encode: impl FnMut([Point; 2], RequestedInput) -> T,
) {
    let same = |points: [Point; 2]| same_position(domain, points[0], points[1]);
    let count = contours.arcs.iter().fold(0_usize, |count, (points, _)| {
        count.saturating_add(if same(*points) { 2 } else { 1 })
    });
    inputs.reserve(count);
    for_each_requested(contours, domain, |points, request| {
        inputs.push(encode(points, request));
        Ok::<_, std::convert::Infallible>(())
    })
    .unwrap_or_else(|error| match error {});
}

/// Visit sampler correspondences before a backend partitions its own map cuts.
pub(super) fn for_each_requested<E>(
    contours: InputContours,
    domain: TopologyDomain,
    mut emit: impl FnMut([Point; 2], RequestedInput) -> std::result::Result<(), E>,
) -> std::result::Result<(), E> {
    let same = |points: [Point; 2]| same_position(domain, points[0], points[1]);
    let mut arcs = contours.arcs.into_iter();
    for (owner, range) in contours.rings.into_iter().enumerate() {
        let mut order = 0_usize;
        for _ in range {
            let (points, span) = arcs.next().expect("requested ranges partition their arcs");
            if same(points) {
                for (endpoint, point) in points.into_iter().enumerate() {
                    emit([point; 2], RequestedInput::Point {
                        station: span.endpoint_station(endpoint),
                        owner,
                        order,
                    })?;
                    order = order.wrapping_add(1);
                }
            } else {
                emit(points, RequestedInput::Arc {
                    span,
                    owner,
                    order,
                    endpoints: [true; 2],
                })?;
                order = order.wrapping_add(1);
            }
        }
    }
    debug_assert_eq!(arcs.len(), 0);
    Ok(())
}

/// Native interval labels expose requested ownership without reclassifying curves.
pub(super) trait RequestedBinding: Copy {
    /// Comparison-only inputs have no requested correspondence.
    fn requested(self) -> Option<RequestedInput>;
}

/// Incidence and actual coordinates from the same native footprint drawing.
pub(super) trait RequestedDrawing: InputDrawing<InputLabel: RequestedBinding> {
    /// Resolve the original requested label behind one supplied proxy ordinal.
    fn requested(&self, input: u32) -> Option<RequestedInput> {
        self.input_label(input).requested()
    }
}

impl<D: InputDrawing<InputLabel: RequestedBinding>> RequestedDrawing for D {}

impl<'shape, 'access, 'metric> Row<'shape, 'access, 'metric> {
    pub(super) const fn new(
        original: &'shape Shape,
        paths: Vec<&'shape CoordSeq>,
        sources: Vec<Source>,
        context: SourceArcContext<'access, 'metric, GeodesicMetric>,
    ) -> Self {
        Self {
            original,
            paths,
            sources,
            context,
        }
    }

    /// Original source record named by a retained offset-curve recipe.
    #[expect(
        clippy::indexing_slicing,
        reason = "the curve program and field source list share the original nonconstant edge census"
    )]
    fn source(&self, index: usize) -> Source {
        self.sources[index]
    }

    pub(super) fn empty(&self) -> Result<Shape> {
        let mut values = self
            .paths
            .iter()
            .map(|path| Shape::typed_empty(GeometryKind::LineString, path.axes()));
        row::rebuild(self.original, &mut values, &mut BTreeMap::new())
    }

    /// Select only requested support on the complete owning footprint's boundary.
    ///
    /// `bindings` is the immutable input column used to build `drawing`; its
    /// ordinals share that drawing's site/span uses.
    pub(super) fn select<'drawing, D: RequestedDrawing>(
        &self,
        drawing: &'drawing D,
        faces: &[bool],
        bindings: &[D::InputLabel],
    ) -> Result<Selection<'drawing, D>> {
        let cells = drawing.native_cells();
        let boundary: Vec<_> = (0..cells.span_count())
            .map(|span| {
                #[expect(clippy::indexing_slicing, reason = "the drawing issues the adjacent faces in the original selected face column")]
                let [left, right] = cells.span_faces(span).map(|face| faces[face as usize]);
                left != right
            })
            .collect();
        if !boundary.iter().any(|&visible| visible) {
            return Ok(Selection::new(
                drawing,
                std::iter::repeat_with(Vec::new)
                    .take(self.paths.len())
                    .collect(),
            ));
        }
        let boundary_nodes: Vec<_> = (0..cells.node_count())
            .map(|node| {
                cells
                    .incident_darts(node as u32)
                    .any(|dart| {
                        #[expect(clippy::indexing_slicing, reason = "incident darts share the span census that issued the boundary bits")]
                        let visible = boundary[(dart / 2) as usize];
                        visible
                    })
            })
            .collect();
        let count = bindings
            .iter()
            .filter(|binding| binding.requested().is_some())
            .count();
        let mut proxies = Vec::with_capacity(count);
        let mut lookup = Vec::with_capacity(bindings.len());
        for binding in bindings {
            let Some(request) = binding.requested() else {
                lookup.push(None);
                continue;
            };
            let (owner, order) = request.order();
            lookup.push(Some(proxies.len()));
            proxies.push(Proxy {
                owner,
                order,
                endpoints: [None; 2],
                pieces: Vec::new(),
            });
        }
        for node in 0..cells.node_count() {
            for (input, endpoints) in drawing.site_input_endpoints(node as u32) {
                let Some(proxy) = Proxy::at_input(&mut proxies, &lookup, input) else {
                    continue;
                };
                if matches!(drawing.requested(input), Some(RequestedInput::Point { .. })) {
                    proxy.endpoints = [Some(node as u32); 2];
                    continue;
                }
                for (endpoint, &present) in proxy.endpoints.iter_mut().zip(&endpoints) {
                    if present {
                        *endpoint = Some(node as u32);
                    }
                }
            }
        }
        for (span, &visible) in boundary.iter().enumerate() {
            for (input, reversed) in drawing.span_input_directions(span) {
                let Some(proxy) = Proxy::at_input(&mut proxies, &lookup, input) else {
                    continue;
                };
                let mut nodes = cells.span_nodes(span);
                if reversed {
                    nodes.reverse();
                }
                let dart = forward_dart(span) ^ u32::from(reversed);
                proxy.pieces.push(Piece {
                    nodes,
                    dart,
                    visible,
                });
            }
        }
        drop(lookup);
        proxies.sort_unstable_by(|first, last| {
            first
                .owner
                .cmp(&last.owner)
                .then_with(|| first.order.cmp(&last.order))
        });
        let mut parts: Vec<Vec<Part>> = std::iter::repeat_with(Vec::new)
            .take(self.paths.len())
            .collect();
        let mut proxies = proxies.into_iter().peekable();
        while let Some(proxy) = proxies.next() {
            let owner = proxy.owner;
            let mut walk = Walk::default();
            walk.append(proxy)?;
            while proxies.peek().is_some_and(|next| next.owner == owner) {
                walk.append(
                    proxies
                        .next()
                        .expect("a requested primitive has its next proxy"),
                )?;
            }
            #[expect(
                clippy::indexing_slicing,
                reason = "requested proxies were assigned their original path recipient in traversal order"
            )]
            let recipient = &mut parts[owner];
            append_parts(recipient, walk.visible_parts(&boundary_nodes));
        }
        Ok(Selection::new(drawing, parts))
    }

    /// Admit every final coordinate before resolving real source contributors.
    pub(super) fn publish<D: RequestedDrawing>(
        &self,
        selection: Selection<'_, D>,
        program: &CurveProgram<'_, '_>,
        budget: &mut ExpansionBudget,
    ) -> Result<Shape> {
        let drawing = selection.drawing;
        let domain = self.context.domain();
        let frame = match domain {
            TopologyDomain::Cartesian => program.metric().frame,
            TopologyDomain::Chart(frame) | TopologyDomain::Spherical(frame) => frame,
        };
        if matches!(domain, TopologyDomain::Cartesian) {
            for part in selection.parts.iter().flatten() {
                let mut images = part.images(drawing);
                if let Some((_, first)) = images.next() {
                    let extent = images.fold([first.x; 2], |[lower, upper], (_, point)| {
                        [lower.min(point.x), upper.max(point.x)]
                    });
                    super::source::admit_planar_longitude_span(extent, frame)?;
                }
            }
        }
        budget.add(selection.coordinate_count())?;
        let mut results = Vec::with_capacity(self.paths.len());
        for (owner, (path, parts)) in self.paths.iter().zip(selection.parts).enumerate() {
            let axes = path.axes();
            if parts.is_empty() {
                results.push(Shape::typed_empty(GeometryKind::LineString, axes));
                continue;
            }
            let fields = if axes == CoordinateAxes::XY {
                None
            } else {
                let mut nodes: Vec<_> = parts.iter().flat_map(Part::nodes).collect();
                nodes.sort_unstable();
                nodes.dedup();
                let mut rows = Vec::with_capacity(nodes.len());
                let catalog = OriginalPath { path, domain };
                let mut scratch = crate::crs::PointEdgeScratch::default();
                for &node in &nodes {
                    let mut requests = Vec::new();
                    for (input, endpoints) in drawing.site_input_endpoints(node) {
                        let (span, sampler_ends) = match drawing.requested(input) {
                            Some(RequestedInput::Point {
                                station,
                                owner: recipient,
                                ..
                            }) if recipient == owner => {
                                let station = program
                                    .offset_station(station)?
                                    .expect("requested points retain forward correspondence");
                                catalog.append_station(&self.sources, station, &mut requests)?;
                                continue;
                            },
                            Some(RequestedInput::Arc {
                                span,
                                owner: recipient,
                                endpoints: sampler_ends,
                                ..
                            }) if recipient == owner => (span, sampler_ends),
                            Some(RequestedInput::Point { .. } | RequestedInput::Arc { .. })
                            | None => continue,
                        };
                        let mut retained = false;
                        for (endpoint, (genuine, sampler_end)) in
                            endpoints.into_iter().zip(sampler_ends).enumerate()
                        {
                            if genuine && sampler_end {
                                let station = program
                                    .offset_station(span.endpoint_station(endpoint))?
                                    .expect("requested arc ends retain forward correspondence");
                                catalog.append_station(&self.sources, station, &mut requests)?;
                                retained = true;
                            }
                        }
                        if retained {
                            continue;
                        }
                        let interval = program
                            .offset_interval(span)?
                            .expect("requested cuts retain original correspondence");
                        match interval {
                            OffsetInterval::Normal(interval) => {
                                let segment = self.source(interval.source).segment;
                                requests.push(RootRequest::projected_with_work(
                                    RootId::try_from(segment)?,
                                    interval.project_unqualified(
                                        frame,
                                        [
                                            path.nth_coord(segment),
                                            path.nth_coord(segment.wrapping_add(1)),
                                        ],
                                        drawing.world_ray(node).expect(
                                            "spherical source cuts retain their actual world ray",
                                        ),
                                    )?,
                                    SourceParameterUncertainty::Unqualified,
                                    &mut Unmetered,
                                )?);
                            },
                            OffsetInterval::Affine(interval) => {
                                let segment = self.source(interval.source).segment;
                                let (_, witness) = if let Some(chart) =
                                    program.source(interval.source).chart_curve()
                                {
                                    distance::original_chart_nearest_between(
                                        program.metric(),
                                        chart,
                                        &interval.parameters,
                                        drawing.point_image(node),
                                        &mut scratch,
                                    )?
                                } else {
                                    distance::original_literal_nearest_between(
                                        program.metric(),
                                        [
                                            path.nth_coord(segment),
                                            path.nth_coord(segment.wrapping_add(1)),
                                        ],
                                        &interval.parameters,
                                        drawing.point_image(node),
                                        &mut scratch,
                                    )?
                                };
                                // A nearest owner's exact-location flag is not
                                // an original endpoint or field eligibility receipt.
                                let (parameter, _) = witness.ok_or_else(|| GeometryErrorKind::message(
                                    "offset_curve: original affine cut correspondence is unresolved at working precision",
                                ))?;
                                requests.push(RootRequest::projected_with_work(
                                    RootId::try_from(segment)?,
                                    parameter,
                                    SourceParameterUncertainty::Unqualified,
                                    &mut Unmetered,
                                )?);
                            },
                            OffsetInterval::Corner(interval) => {
                                // The whole carried curve inherits real corner
                                // records, including constant intervening edges
                                // and both stored occurrences of a closed seam.
                                let incoming = self.source(interval.sources[0]);
                                catalog.append_vertex_group(
                                    incoming.segment.wrapping_add(1),
                                    &mut requests,
                                )?;
                            },
                        }
                    }
                    rows.push(RequestRowInput { axes, requests });
                }
                let values = resolve_request_rows::<GeodesicMetric, _>(
                    &rows,
                    &catalog,
                    self.context.metric_access(),
                    &mut Unmetered,
                )?;
                Some((nodes, values))
            };
            let mut output = Vec::with_capacity(parts.len());
            for part in parts {
                let mut points = Vec::with_capacity(part.images(drawing).count());
                points.extend(part.images(drawing).map(|(node, point)| {
                    if let Some((nodes, fields)) = &fields {
                        let index = nodes
                            .binary_search(&node)
                            .expect("published sites have field requests");
                        #[expect(clippy::indexing_slicing, reason = "resolving the sorted site's request rows returns this aligned field column")]
                        let value = &fields[index];
                        Point::new_raw_axes(
                            point.x,
                            point.y,
                            ZOrdinate(value.z_value()),
                            MOrdinate(value.m_value()),
                        )
                    } else {
                        point
                    }
                }));
                if fields.is_some() {
                    let z = points.iter().all(|point| point.z().is_some());
                    let m = points.iter().all(|point| point.m().is_some());
                    for point in &mut points {
                        *point = Point::new_raw_axes(
                            point.x,
                            point.y,
                            ZOrdinate(if z { point.z() } else { None }),
                            MOrdinate(if m { point.m() } else { None }),
                        );
                    }
                }
                output.push(if let [point] = points.as_slice() {
                    Shape::Point(*point)
                } else {
                    Shape::LineString(LineSeq::try_new(CoordSeq::try_from_points(&points)?)?)
                });
            }
            results.push(row::combine_visible_parts(output, axes)?);
        }
        row::rebuild(
            self.original,
            &mut results.into_iter(),
            &mut BTreeMap::new(),
        )
    }
}

/// Selected native components in each original path's traversal order.
pub(super) struct Selection<'drawing, D> {
    drawing: &'drawing D,
    parts: Vec<Vec<Part>>,
    /// Exact serialized occurrence count shared by refinement and admission.
    coordinate_count: usize,
}

impl<'drawing, D: InputDrawing> Selection<'drawing, D> {
    /// Bind the final visible parts and their immutable publication demand.
    fn new(drawing: &'drawing D, parts: Vec<Vec<Part>>) -> Self {
        let coordinate_count = parts.iter().flatten().fold(0_usize, |count, part| {
            count.saturating_add(part.images(drawing).count())
        });
        Self {
            drawing,
            parts,
            coordinate_count,
        }
    }

    /// Number of coordinates to charge, including distinct bank and pole copies.
    pub(super) const fn coordinate_count(&self) -> usize {
        self.coordinate_count
    }
}

/// One source-proxy edge after native noding, in original source direction.
struct Piece {
    nodes: [u32; 2],
    dart: u32,
    visible: bool,
}

/// One directed native dart and its arrival site in the same drawing.
#[derive(Clone, Copy)]
struct Departure {
    to: u32,
    dart: u32,
}

/// A nonempty visible path, including an isolated site when there are no darts.
struct Part {
    first: u32,
    departures: Vec<Departure>,
}

impl Part {
    const fn isolated(node: u32) -> Self {
        Self {
            first: node,
            departures: Vec::new(),
        }
    }

    /// Every physical site in source traversal order, including the seed.
    fn nodes(&self) -> impl Iterator<Item = u32> + '_ {
        std::iter::once(self.first).chain(self.departures.iter().map(|step| step.to))
    }

    fn last(&self) -> u32 {
        self.departures.last().map_or(self.first, |step| step.to)
    }

    fn join(&mut self, next: Self) {
        debug_assert_eq!(self.last(), next.first);
        self.departures.extend(next.departures);
    }

    /// A sewn node can require two consecutive coordinate spellings at a bank.
    /// Each occurrence receives the one field result resolved for that node.
    fn images<'a, D: InputDrawing>(
        &'a self,
        drawing: &'a D,
    ) -> impl Iterator<Item = (u32, Point)> + 'a {
        let isolated = self
            .departures
            .is_empty()
            .then(|| (self.first, drawing.point_image(self.first)));
        let mut previous = None;
        isolated
            .into_iter()
            .chain(
                self.nodes()
                    .zip(&self.departures)
                    .flat_map(move |(from, step)| {
                        let [start, end] = drawing.encoded_dart_points(step.dart);
                        [(from, start), (step.to, end)]
                    }),
            )
            .filter(move |&(_, point)| {
                let changed =
                    previous.is_none_or(|previous| !crate::geometry::same_point(previous, point));
                previous = Some(point);
                changed
            })
    }
}

/// An input interval whose encoded endpoint images are filled by the native owner.
struct Proxy {
    owner: usize,
    order: usize,
    endpoints: [Option<u32>; 2],
    pieces: Vec<Piece>,
}

impl Proxy {
    /// Requested proxy behind a native input; comparison-only inputs have none.
    #[expect(
        clippy::indexing_slicing,
        reason = "the drawing issues input IDs into the lookup, which stores slots in this proxy bank"
    )]
    fn at_input<'proxies>(
        proxies: &'proxies mut [Self],
        lookup: &[Option<usize>],
        input: u32,
    ) -> Option<&'proxies mut Self> {
        let proxy = lookup[input as usize]?;
        Some(&mut proxies[proxy])
    }
}

/// Join consecutive visible primitive images only through their actual shared site.
fn append_parts(parts: &mut Vec<Part>, next: Vec<Part>) {
    for part in next {
        if let Some(previous) = parts.last_mut()
            && previous.last() == part.first
        {
            previous.join(part);
        } else {
            parts.push(part);
        }
    }
}

/// One continuous original normal walk; visibility never changes its source order.
#[derive(Default)]
struct Walk {
    path: Option<(u32, Vec<Step>)>,
}

/// One source-directed native step, with its boundary visibility.
struct Step {
    departure: Departure,
    visible: bool,
}

impl Walk {
    fn append(&mut self, mut proxy: Proxy) -> Result<()> {
        let endpoints = proxy
            .endpoints
            .map(|node| node.expect("native proxies retain both endpoint images"));
        let [start, end] = endpoints;
        let (first, steps) = self.path.get_or_insert_with(|| (start, Vec::new()));
        if steps.last().map_or(*first, |step| step.departure.to) != start {
            return Err(unrepresentable());
        }
        proxy.pieces.sort_unstable_by_key(|piece| piece.nodes);
        proxy.pieces.dedup_by_key(|piece| piece.nodes);
        if proxy
            .pieces
            .array_windows::<2>()
            .any(|[first, last]| first.nodes[0] == last.nodes[0])
        {
            return Err(unrepresentable());
        }
        steps.reserve(proxy.pieces.len());
        let mut current = start;
        for _ in 0..proxy.pieces.len() {
            let index = proxy
                .pieces
                .binary_search_by_key(&current, |piece| piece.nodes[0])
                .map_err(|_| unrepresentable())?;
            #[expect(
                clippy::indexing_slicing,
                reason = "the successful departure search returns a slot in this same proxy bank"
            )]
            let piece = &proxy.pieces[index];
            let [_, to] = piece.nodes;
            steps.push(Step {
                departure: Departure {
                    to,
                    dart: piece.dart,
                },
                visible: piece.visible,
            });
            current = to;
        }
        if current != end {
            return Err(unrepresentable());
        }
        Ok(())
    }

    fn visible_parts(self, boundary: &[bool]) -> Vec<Part> {
        let Some((first, steps)) = self.path else {
            return Vec::new();
        };
        let mut parts = Vec::new();
        let mut node = first;
        let mut previous_visible = false;
        #[expect(
            clippy::indexing_slicing,
            reason = "each walk step retains an admitted node in this drawing's boundary column"
        )]
        let on_boundary = |node: u32| boundary[node as usize];
        // The hidden run owns only contacts not already on a visible neighbor.
        for run in steps.chunk_by(|a, b| a.visible == b.visible) {
            let last = run.last().expect("a visibility run is nonempty");
            if last.visible {
                parts.push(Part {
                    first: node,
                    departures: run.iter().map(|step| step.departure).collect(),
                });
                node = last.departure.to;
                previous_visible = true;
            } else {
                for step in run {
                    if !previous_visible && on_boundary(node) {
                        parts.push(Part::isolated(node));
                    }
                    node = step.departure.to;
                    previous_visible = false;
                }
            }
        }
        if !previous_visible && on_boundary(node) {
            parts.push(Part::isolated(node));
        }
        if first == node
            && parts.len() > 1
            && parts.first().map(|part| part.first) == parts.last().map(Part::last)
        {
            let first = parts.remove(0);
            let mut last = parts
                .pop()
                .expect("a second visible part crosses the closed seam");
            last.join(first);
            parts.insert(0, last);
        }
        parts
    }
}

fn unrepresentable() -> crate::error::Error {
    GeometryErrorKind::unrepresentable_output("offset_curve")
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::geographic::GeographicFrame;
    use crate::geometry::ExactRational;

    fn part(nodes: &[u32]) -> Part {
        let [first, remaining @ ..] = nodes else {
            panic!("nonempty path")
        };
        Part {
            first: *first,
            departures: remaining
                .iter()
                .enumerate()
                .map(|(index, &to)| Departure {
                    to,
                    dart: u32::try_from(index).unwrap().wrapping_mul(2),
                })
                .collect(),
        }
    }

    fn node_paths(parts: Vec<Part>) -> Vec<Vec<u32>> {
        parts
            .into_iter()
            .map(|part| part.nodes().collect())
            .collect()
    }

    #[test]
    fn visible_corner_and_normal_pieces_join_only_at_their_native_contact() {
        let mut parts = vec![part(&[4, 8])];
        append_parts(&mut parts, vec![part(&[8]), part(&[8, 1])]);
        append_parts(&mut parts, vec![part(&[9, 6]), part(&[3])]);
        assert_eq!(node_paths(parts), vec![vec![4, 8, 1], vec![9, 6], vec![3]]);
    }

    #[test]
    fn native_chart_walk_publishes_each_incident_pole_gauge() {
        use crate::geometry::topology::{DerivedChartTopology, ExactChartPoint};
        let point = |x, y| {
            ExactChartPoint::from_rationals(ExactRational::from_f64(x), ExactRational::from_f64(y))
        };
        let drawing = DerivedChartTopology::build(
            GeographicFrame::crs84(),
            vec![
                ([point(0.0, 60.0), point(0.0, 90.0)], ()),
                ([point(30.0, 90.0), point(30.0, 60.0)], ()),
            ],
            "offset_curve",
        )
        .unwrap();
        let mut walk = Walk::default();
        for input in 0..2 {
            let mut proxy = Proxy {
                owner: 0,
                order: input as usize,
                endpoints: [None; 2],
                pieces: Vec::new(),
            };
            for node in 0..drawing.node_count() {
                for use_ in drawing.site_uses(node as u32) {
                    if use_.input == input {
                        for (endpoint, &present) in use_.endpoints.iter().enumerate() {
                            if present {
                                proxy.endpoints[endpoint] = Some(node as u32);
                            }
                        }
                    }
                }
            }
            for span in 0..drawing.span_count() {
                for (owner, reversed) in drawing.span_uses(span) {
                    if owner == input {
                        let mut nodes = drawing.span_nodes(span);
                        if reversed {
                            nodes.reverse();
                        }
                        proxy.pieces.push(Piece {
                            nodes,
                            dart: u32::try_from(span).unwrap().wrapping_mul(2)
                                ^ u32::from(reversed),
                            visible: true,
                        });
                    }
                }
            }
            walk.append(proxy).unwrap();
        }
        let parts = walk.visible_parts(&vec![true; drawing.node_count()]);
        assert_eq!(parts.len(), 1);
        let poles: Vec<_> = parts[0]
            .images(&drawing)
            .filter(|(_, point)| crate::geometry::same_topological_coordinate(point.y, 90.0))
            .map(|(node, point)| (node, point.x))
            .collect();
        assert_eq!(poles.len(), 2);
        assert_eq!(poles[0].0, poles[1].0);
        assert_eq!([poles[0].1, poles[1].1], [0.0, 30.0]);
        assert_eq!(Selection::new(&drawing, vec![parts]).coordinate_count(), 4);
    }

    #[test]
    fn visible_runs_keep_uncovered_contacts_in_source_order() {
        let steps = [false, true, false, false, true, false];
        let walk = Walk {
            path: Some((
                0,
                steps
                    .into_iter()
                    .zip(1..=6)
                    .map(|(visible, to)| Step {
                        departure: Departure {
                            to,
                            dart: to.wrapping_sub(1).wrapping_mul(2),
                        },
                        visible,
                    })
                    .collect(),
            )),
        };
        assert_eq!(node_paths(walk.visible_parts(&[true; 7])), [
            vec![0],
            vec![1, 2],
            vec![3],
            vec![4, 5],
            vec![6]
        ]);
    }

    #[test]
    fn closed_requested_walk_keeps_one_visible_part_across_its_seam() {
        let walk = Walk {
            path: Some((0, vec![
                Step {
                    departure: Departure { to: 1, dart: 0 },
                    visible: true,
                },
                Step {
                    departure: Departure { to: 2, dart: 2 },
                    visible: false,
                },
                Step {
                    departure: Departure { to: 3, dart: 4 },
                    visible: false,
                },
                Step {
                    departure: Departure { to: 0, dart: 6 },
                    visible: true,
                },
            ])),
        };
        let parts = walk.visible_parts(&[true, true, false, true]);
        assert_eq!(node_paths(parts), vec![vec![3, 0, 1]]);
    }

    #[test]
    fn corner_alias_records_have_real_weights_and_replace_incident_samples() {
        let point = |x, y, z, m| Point::new_raw_axes(x, y, ZOrdinate(Some(z)), MOrdinate(Some(m)));
        let path = CoordSeq::try_from_points(&[
            point(-30.0, 0.0, 0.0, 0.0),
            point(0.0, 0.0, 6.0, 12.0),
            point(360.0, 0.0, 18.0, 12.0),
            point(0.0, 30.0, 30.0, 24.0),
        ])
        .unwrap();
        let catalog = OriginalPath {
            path: &path,
            domain: TopologyDomain::Spherical(GeographicFrame::crs84()),
        };
        let mut requests = Vec::new();
        catalog.append_vertex_group(1, &mut requests).unwrap();
        catalog.append_vertex_group(2, &mut requests).unwrap();
        for (segment, parameter) in [(0, 0.25), (0, 0.5), (2, 0.75)] {
            requests.push(
                RootRequest::new_with_work(
                    RootId::from_index(segment),
                    ExactRational::from_f64(parameter),
                    &mut Unmetered,
                )
                .unwrap(),
            );
        }
        let values = resolve_request_rows::<GeodesicMetric, _>(
            &[RequestRowInput {
                axes: CoordinateAxes::XYZM,
                requests,
            }],
            &catalog,
            None,
            &mut Unmetered,
        )
        .unwrap();
        assert_eq!(values[0].z_value(), Some(12.0));
        assert_eq!(values[0].m_value(), Some(12.0));
    }

    #[test]
    fn closed_pole_corner_keeps_both_literal_records_and_conflicting_measures() {
        let point = |x, y, z, m| Point::new_raw_axes(x, y, ZOrdinate(Some(z)), MOrdinate(Some(m)));
        let path = CoordSeq::try_from_points(&[
            point(10.0, 90.0, 2.0, 4.0),
            point(0.0, 60.0, 0.0, 0.0),
            point(0.0, 90.0, 10.0, 9.0),
        ])
        .unwrap();
        let catalog = OriginalPath {
            path: &path,
            domain: TopologyDomain::Spherical(GeographicFrame::crs84()),
        };
        let mut requests = Vec::new();
        catalog.append_vertex_group(0, &mut requests).unwrap();
        let values = resolve_request_rows::<GeodesicMetric, _>(
            &[RequestRowInput {
                axes: CoordinateAxes::XYZM,
                requests,
            }],
            &catalog,
            None,
            &mut Unmetered,
        )
        .unwrap();
        assert_eq!(values[0].z_value(), Some(6.0));
        assert_eq!(values[0].m_value(), None);
    }

    #[test]
    fn native_incidence_and_interval_direction_order_visible_components() {
        let mut walk = Walk::default();
        walk.append(Proxy {
            owner: 0,
            order: 0,
            endpoints: [Some(4), Some(1)],
            pieces: vec![
                Piece {
                    nodes: [7, 1],
                    dart: 0,
                    visible: true,
                },
                Piece {
                    nodes: [4, 8],
                    dart: 2,
                    visible: false,
                },
                Piece {
                    nodes: [8, 7],
                    dart: 4,
                    visible: true,
                },
            ],
        })
        .unwrap();
        walk.append(Proxy {
            owner: 0,
            order: 1,
            endpoints: [Some(1), Some(9)],
            pieces: vec![
                Piece {
                    nodes: [6, 9],
                    dart: 6,
                    visible: false,
                },
                Piece {
                    nodes: [1, 6],
                    dart: 8,
                    visible: false,
                },
            ],
        })
        .unwrap();
        let mut boundary = vec![false; 10];
        for node in [4, 8, 7, 1, 9] {
            boundary[node] = true;
        }
        assert_eq!(node_paths(walk.visible_parts(&boundary)), vec![
            vec![4],
            vec![8, 7, 1],
            vec![9]
        ]);
    }
}
