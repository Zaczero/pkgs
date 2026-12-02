//! Realize selected original Chart walks without reselecting rounded operands.

use super::{QDrawingInput, QNodeId, RetainedQDrawing};
use crate::error::Result;
use crate::geometry::graph::{ArealLayout, CellTopology as _, CellWalk, FaceDual, SelectedLayout};
use crate::geometry::numerics::product::ExactSign;
use crate::geometry::ordinates::{
    NodeOrdinates, RootCatalog as _, SourceArcMetricAccess, resolve_request_rows,
};
use crate::geometry::segments::ordering::try_sort_by_with_work;
use crate::geometry::topology::q::exact_cells::ExactCells;
use crate::geometry::topology::q::ring_roles::exact_canonical_longitude_with_work;
use crate::geometry::topology::q::{ExactGeographicQ, OriginalChartSelection, QDartId};
use crate::geometry::types::SurfaceSide;
use crate::geometry::util::topology_coordinate_bits;
use crate::geometry::{
    ChartMetric, CoordinateAxes, ExactRational, ExpansionBudget, GeometryErrorKind, OverlayOp,
    Polygon, Shape, same_topological_coordinate,
};
use crate::work::Work;

/// Original latitude and its nearest native site, with the two axes' distinct
/// placement constraints. A fixed longitude can witness column obstruction;
/// a fixed latitude only prevents moving this site within the column.
struct LatitudeCandidate<'source> {
    id: QNodeId,
    exact_y: &'source ExactRational,
    longitude: f64,
    nearest: f64,
    fixed_longitude: bool,
    fixed_latitude: bool,
}

/// Result of checking adjacent latitude alternatives in the original Chart frame.
enum LatitudePlacement {
    /// No additional latitude assignment; other placement axes remain eligible.
    NoProposal,
    /// A complete candidate over the original coordinate-port column.
    Trial(Vec<Option<f64>>),
    /// A fixed-longitude column cannot admit all of these original sites.
    Obstructed(usize),
}

/// Source endpoints with non-negotiable placement in the original quotient.
struct PlacementPins(Vec<bool>);

impl PlacementPins {
    #[expect(
        clippy::indexing_slicing,
        reason = "the endpoint port bank and pin roster share the original node inventory"
    )]
    fn from_source(q: &ExactGeographicQ) -> Self {
        let mut pinned = vec![false; q.nodes.len()];
        for &port in q
            .source_edge_ports
            .iter()
            .flatten()
            .chain(&q.source_point_ports)
        {
            pinned[q.port(port).node.0 as usize] = true;
        }
        Self(pinned)
    }

    /// Whether the issued node carries an authored endpoint or point source.
    #[expect(
        clippy::indexing_slicing,
        reason = "the original node ID addresses the pin roster of that source quotient"
    )]
    fn contains(&self, node: QNodeId) -> bool {
        self.0[node.0 as usize]
    }
}

/// Apply one physical node's coordinate to all of its original port spellings.
#[expect(
    clippy::indexing_slicing,
    reason = "the override lane and node membership use the same port bank"
)]
fn override_node_ports(q: &ExactGeographicQ, lane: &mut [Option<f64>], node: QNodeId, value: f64) {
    for port in q.node_port_ids(node) {
        lane[port.0 as usize] = Some(value);
    }
}

/// Injective image of the selected exact sites in one concrete drawing.
/// Only its reverse map survives to carry original donors into publication.
struct PlacementCorrespondence {
    images: Vec<Option<QNodeId>>,
    originals: Vec<Option<QNodeId>>,
}

impl PlacementCorrespondence {
    fn new(original: &ExactGeographicQ, drawn: &RetainedQDrawing) -> Self {
        Self {
            images: vec![None; original.nodes.len()],
            originals: vec![None; drawn.node_count()],
        }
    }

    /// Assign an image only if no other tested origin already occupies it.
    #[expect(
        clippy::indexing_slicing,
        reason = "each site is issued by the original or drawn node bank that sizes its column"
    )]
    fn bind(&mut self, original: QNodeId, image: QNodeId) -> bool {
        let slot = &mut self.originals[image.0 as usize];
        if slot.is_some() {
            return false;
        }
        *slot = Some(original);
        self.images[original.0 as usize] = Some(image);
        true
    }

    /// Every selected original use was mapped before route certification.
    #[expect(
        clippy::indexing_slicing,
        reason = "this map has one slot per original quotient node"
    )]
    fn admitted_image(&self, node: QNodeId) -> QNodeId {
        self.images[node.0 as usize].expect("selected site has an admitted drawing image")
    }

    /// Only a drawn site without an original may serve as a route interior.
    #[expect(
        clippy::indexing_slicing,
        reason = "the reverse map has one slot per drawing node"
    )]
    fn has_original(&self, image: QNodeId) -> bool {
        self.originals[image.0 as usize].is_some()
    }
}

/// A certified native drawing with its selected layout and original node donors.
/// Publication consumes the certificate; the layout cannot name another drawing.
struct RealizedChartOverlay<'a> {
    drawing: RetainedQDrawing,
    layout: SelectedLayout,
    originals: Vec<Option<QNodeId>>,
    selected: &'a OriginalChartSelection<'a>,
}

impl OriginalChartSelection<'_> {
    /// Encode only already selected carriers, retaining their route and source identities.
    pub(in crate::geometry::topology) fn realize<M: ChartMetric>(
        &self,
        operation: OverlayOp,
        axes: CoordinateAxes,
        strict: bool,
        metric: Option<&SourceArcMetricAccess<'_, '_, M>>,
        growth: &mut ExpansionBudget,
        work: &mut impl Work,
    ) -> Result<Shape> {
        self.realize_selected(operation, axes, strict, metric, growth, false, work)
            .map(|shape| shape.expect("ordinary realization returns a shape or an error"))
    }

    /// Realize a certified grid selection without moving or adding any site.
    /// A drawing requiring ordinary embedding recourse remains unresolved.
    #[cfg(test)]
    pub(in crate::geometry::topology) fn realize_grid<M: ChartMetric>(
        &self,
        operation: OverlayOp,
        axes: CoordinateAxes,
        metric: Option<&SourceArcMetricAccess<'_, '_, M>>,
        growth: &mut ExpansionBudget,
        work: &mut impl Work,
    ) -> Result<Option<Shape>> {
        self.realize_selected(operation, axes, false, metric, growth, true, work)
    }

    fn realize_selected<M: ChartMetric>(
        &self,
        operation: OverlayOp,
        axes: CoordinateAxes,
        strict: bool,
        metric: Option<&SourceArcMetricAccess<'_, '_, M>>,
        growth: &mut ExpansionBudget,
        require_literals: bool,
        work: &mut impl Work,
    ) -> Result<Option<Shape>> {
        let q = &self.source.q;
        let walks = match &self.layout.areal {
            ArealLayout::Boundaries(walks) => walks.as_slice(),
            ArealLayout::Empty | ArealLayout::Full => &[],
        };
        let names = operation.name();
        if self.layout.points.is_empty() && self.layout.lines.is_empty() && walks.is_empty() {
            return Ok(Some(if matches!(self.layout.areal, ArealLayout::Full) {
                Shape::Polygon(Polygon::full())
            } else {
                Shape::typed_empty(crate::geometry::GeometryKind::GeometryCollection, axes)
            }));
        }
        let exact = ExactCells(q);
        let mut spans = vec![false; q.spans.len()];
        let mut nodes = vec![false; q.nodes.len()];
        #[expect(
            clippy::indexing_slicing,
            reason = "selected walks and standalone points use this admitted original Q node census"
        )]
        let mut select_node = |node: u32| nodes[node as usize] = true;
        for walk in walks.iter().map(|(_, walk)| walk).chain(&self.layout.lines) {
            for &dart in walk.darts() {
                let span = q.dart(QDartId(dart)).span.0 as usize;
                #[expect(
                    clippy::indexing_slicing,
                    reason = "original Q darts address admitted spans of their own drawing"
                )]
                let selected = &mut spans[span];
                *selected = true;
            }
            walk.nodes(&exact).for_each(&mut select_node);
        }
        self.layout.points.iter().copied().for_each(select_node);
        let nodes = nodes
            .iter()
            .enumerate()
            .filter(|&(_, selected)| *selected)
            .map(|(node, _)| QNodeId(u32::try_from(node).expect("admitted Q node")))
            .collect::<Vec<_>>();
        let build = |latitudes: Option<&[Option<f64>]>,
                     longitudes: Option<&[Option<f64>]>,
                     work: &mut _| {
            RetainedQDrawing::build_cells(
                self.source.sources.frame,
                &QDrawingInput {
                    cut: &q.cut,
                    ports: &q.ports,
                    spans: &q.spans,
                    selection: Some(&spans),
                    port_latitudes: latitudes,
                    port_longitudes: longitudes,
                    source_edge_ports: &q.source_edge_ports,
                    source_point_ports: &q.source_point_ports,
                },
                names,
                work,
                None,
            )
        };
        let first =
            build(None, None, work)?.realize_layout(self, &nodes, require_literals, work)?;
        let realized = if let Some(first) = first {
            first
        } else if require_literals {
            return Ok(None);
        } else {
            let pinned = PlacementPins::from_source(q);
            let mut evaluations = 1_u64;
            let mut realized = match self.adjacent_latitudes(&nodes, &pinned, work)? {
                LatitudePlacement::NoProposal => None,
                LatitudePlacement::Trial(latitudes) => {
                    let drawing = build(Some(&latitudes), None, work)?;
                    evaluations = evaluations.wrapping_add(1);
                    drawing.realize_layout(self, &nodes, false, work)?
                },
                LatitudePlacement::Obstructed(constructed) => {
                    return Err(GeometryErrorKind::ExactEmbeddingUnrepresentable {
                        operation: names,
                        constructed,
                    }
                    .into());
                },
            };
            if realized.is_none()
                && let Some(longitudes) = self.adjacent_longitudes(&nodes, &pinned, work)?
            {
                let drawing = build(None, Some(&longitudes), work)?;
                evaluations = evaluations.wrapping_add(1);
                realized = drawing.realize_layout(self, &nodes, false, work)?;
            }
            realized.ok_or_else(|| realization_limit(names, nodes.len(), evaluations))?
        };
        realized
            .publish(axes, strict, operation, metric, growth, work)
            .map(Some)
    }

    /// Offer a bracket placement for sites colliding at one rounded XY.
    /// Exact sites and poles stay pinned. The full layout certificate, not this
    /// local proposal, decides whether the resulting embedding is publishable.
    fn adjacent_longitudes(
        &self,
        nodes: &[QNodeId],
        pinned: &PlacementPins,
        work: &mut impl Work,
    ) -> Result<Option<Vec<Option<f64>>>> {
        let q = &self.source.q;
        let frame = self.source.sources.frame;
        let half = frame.longitude().half_period();
        let mut collisions = std::collections::BTreeMap::<_, Vec<_>>::new();
        for &id in nodes {
            work.charge_into_error(1)?;
            if q.physical_node(id).pole.is_none() {
                let xy = self.point_xy(id, work)?;
                if frame.is_literal_seam(xy.x) {
                    continue;
                }
                collisions
                    .entry(crate::geometry::PointKey::new(xy))
                    .or_default()
                    .push((id, xy.x));
            }
        }
        let mut overrides = None;
        for group in collisions.values().filter(|group| group.len() > 1) {
            let mut ordered = Vec::with_capacity(group.len());
            for &(id, nearest) in group {
                let x = &q.first_node_bank(id).point.x;
                let x =
                    super::super::ring_roles::exact_canonical_longitude_with_work(frame, x, work)?;
                ordered.push((id, nearest, x));
            }
            try_sort_by_with_work(&mut ordered, work, |a, b, work| {
                a.2.try_cmp_with_work(&b.2, work)
            })?;
            let mut placed = Vec::with_capacity(ordered.len());
            for (id, nearest, exact) in ordered {
                let order = exact.try_cmp_with_work(&ExactRational::from_f64(nearest), work)?;
                let neighbor = if pinned.contains(id) || order.is_eq() {
                    nearest
                } else if order.is_lt() {
                    nearest.next_down()
                } else {
                    nearest.next_up()
                };
                let Some(x) = [nearest.min(neighbor), nearest.max(neighbor)]
                    .into_iter()
                    .find(|&x| {
                        (same_topological_coordinate(x, nearest) || x.abs() < half)
                            && placed.last().is_none_or(|&(_, previous, _)| x > previous)
                    })
                else {
                    placed.clear();
                    break;
                };
                placed.push((id, x, nearest));
            }
            for (id, x, nearest) in placed {
                if !same_topological_coordinate(x, nearest) {
                    let overrides = overrides.get_or_insert_with(|| vec![None; q.ports.len()]);
                    override_node_ports(q, overrides, id, x);
                }
            }
        }
        Ok(overrides)
    }

    /// Try an ordered placement in the entire legal latitude domain at each
    /// nearest longitude. Failure is an obstruction only for a column whose
    /// longitude is provably fixed for every site in its failed prefix.
    fn adjacent_latitudes(
        &self,
        nodes: &[QNodeId],
        pinned: &PlacementPins,
        work: &mut impl Work,
    ) -> Result<LatitudePlacement> {
        let q = &self.source.q;
        let frame = self.source.sources.frame;
        let mut candidates = nodes
            .iter()
            .map(|&id| {
                let (native, exact, pole) = self.point_xy_with_source(id, work)?;
                let longitude = exact_canonical_longitude_with_work(frame, &exact.x, work)?;
                let fixed_x = !pole
                    && (pinned.contains(id)
                        || longitude.try_eq_with_work(&ExactRational::from_f64(native.x), work)?);
                let fixed_y = pinned.contains(id) || pole;
                Ok(LatitudeCandidate {
                    id,
                    exact_y: &exact.y,
                    longitude: native.x,
                    nearest: native.y,
                    fixed_longitude: fixed_x,
                    fixed_latitude: fixed_y,
                })
            })
            .collect::<Result<Vec<_>>>()?;
        try_sort_by_with_work(&mut candidates, work, |a, b, work| {
            let longitude = a.longitude.total_cmp(&b.longitude);
            if longitude.is_eq() {
                a.exact_y.try_cmp_with_work(b.exact_y, work)
            } else {
                Ok(longitude)
            }
        })?;
        let mut overrides = vec![None; q.ports.len()];
        let mut changed = false;
        for column in
            candidates.chunk_by(|a, b| same_topological_coordinate(a.longitude, b.longitude))
        {
            if !column
                .array_windows::<2>()
                .any(|[a, b]| same_topological_coordinate(a.nearest, b.nearest))
                && !column
                    .iter()
                    .any(|site| !site.fixed_latitude && frame.is_pole_latitude(site.nearest))
            {
                continue;
            }
            let mut domains = Vec::with_capacity(column.len());
            for &LatitudeCandidate {
                exact_y: exact,
                nearest,
                fixed_latitude,
                ..
            } in column
            {
                let center = ExactRational::from_f64(nearest);
                if fixed_latitude || exact.try_eq_with_work(&center, work)? {
                    domains.push(vec![nearest]);
                    continue;
                }
                let lower = nearest.next_down();
                let upper = nearest.next_up();
                let low = ExactRational::from_f64(lower);
                let high = ExactRational::from_f64(upper);
                let below = center.try_subtract_with_work(&low, work)?;
                let above = high.try_subtract_with_work(&center, work)?;
                let spacing = if below.try_cmp_with_work(&above, work)?.is_lt() {
                    above
                } else {
                    below
                };
                let radius = spacing.try_product_with_work(&ExactRational::from_f64(1.5), work)?;
                let mut legal = Vec::with_capacity(3);
                for y in [lower, nearest, upper] {
                    if y.abs() >= frame.pole() {
                        continue;
                    }
                    let difference =
                        ExactRational::from_f64(y).try_subtract_with_work(exact, work)?;
                    let distance = if difference.sign() == ExactSign::Negative {
                        ExactRational::zero().try_subtract_with_work(&difference, work)?
                    } else {
                        difference
                    };
                    if distance.try_cmp_with_work(&radius, work)?.is_le() {
                        legal.push(y);
                    }
                }
                domains.push(legal);
            }
            // Prefer the previous bracket assignment where it suffices. If
            // it does not, search the entire ordered latitude column. These
            // domains are ordered contiguous intervals in binary64 latitude;
            // placing the earliest available value is complete for a fixed
            // longitude when all domains share the same candidate interval.
            let place = |bracket_only: bool, work: &mut _| -> Result<Option<Vec<f64>>> {
                let mut assignment = Vec::with_capacity(column.len());
                for (site, domain) in column.iter().zip(&domains) {
                    let nearest = site.nearest;
                    let center = ExactRational::from_f64(nearest);
                    let order = site.exact_y.try_cmp_with_work(&center, work)?;
                    let candidate = domain.iter().copied().find(|&value| {
                        assignment.last().is_none_or(|&prev| value > prev)
                            && (!bracket_only
                                || same_topological_coordinate(value, nearest)
                                || (value < nearest && order.is_lt())
                                || (value > nearest && order.is_gt()))
                    });
                    let Some(candidate) = candidate else {
                        return Ok(None);
                    };
                    assignment.push(candidate);
                }
                Ok(Some(assignment))
            };
            let ordered = if let Some(values) = place(true, work)? {
                Some(values)
            } else {
                place(false, work)?
            };
            let values = if let Some(values) = ordered {
                values
            } else if matches!(self.layout.areal, ArealLayout::Empty)
                && self.layout.lines.is_empty()
                && let Some(values) = place_isolated_latitudes(&domains, work)?
            {
                values
            } else {
                // Only assert the simple complete certificate. A different
                // axis or a different admissible ordering may solve others.
                let mut slots = std::collections::BTreeMap::<_, usize>::new();
                for (candidate, domain) in column.iter().zip(&domains) {
                    if !candidate.fixed_longitude {
                        continue;
                    }
                    work.charge_into_error(1)?;
                    let bits = domain
                        .iter()
                        .copied()
                        .map(topology_coordinate_bits)
                        .collect::<Vec<_>>();
                    let count = slots.entry(bits).or_default();
                    *count = count.wrapping_add(1);
                    if *count > domain.len() {
                        return Ok(LatitudePlacement::Obstructed(*count));
                    }
                }
                return Ok(LatitudePlacement::NoProposal);
            };
            for (site, y) in column.iter().zip(values) {
                if !same_topological_coordinate(y, site.nearest) {
                    changed = true;
                    override_node_ports(q, &mut overrides, site.id, y);
                }
            }
        }
        Ok(if changed {
            LatitudePlacement::Trial(overrides)
        } else {
            LatitudePlacement::NoProposal
        })
    }
}

/// Isolated sites require injectivity, not latitude order. Each candidate
/// domain is a contiguous interval of binary64 latitudes. Earliest deadline
/// first, taking the lowest free slot, finds a matching for these intervals.
fn place_isolated_latitudes(
    domains: &[Vec<f64>],
    work: &mut impl Work,
) -> Result<Option<Vec<f64>>> {
    if domains.iter().any(Vec::is_empty) {
        return Ok(None);
    }
    let mut order = domains.iter().enumerate().collect::<Vec<_>>();
    try_sort_by_with_work(&mut order, work, |(_, a), (_, b), _| {
        Ok(a.last()
            .expect("nonempty domain")
            .total_cmp(b.last().expect("nonempty domain")))
    })?;
    let mut used = std::collections::BTreeSet::new();
    let mut values = vec![0.0; domains.len()];
    for (index, domain) in order {
        work.charge_into_error(1)?;
        let Some(value) = domain
            .iter()
            .copied()
            .find(|&lat| used.insert(topology_coordinate_bits(lat)))
        else {
            return Ok(None);
        };
        #[expect(
            clippy::indexing_slicing,
            reason = "each sorted domain keeps its ordinal in the output layout"
        )]
        let destination = &mut values[index];
        *destination = value;
    }
    Ok(Some(values))
}

fn realization_limit(
    operation: &'static str,
    constructed: usize,
    attempts: u64,
) -> crate::error::Error {
    GeometryErrorKind::ExactEmbeddingSearchLimit {
        operation,
        constructed,
        evaluations: attempts,
    }
    .into()
}

impl RetainedQDrawing {
    /// Check the selected graph embedding: original nodes remain distinct;
    /// routed spans remain nonempty, meet only at shared original endpoints,
    /// and preserve cyclic order after removing unselected and scaffold darts.
    fn realize_layout<'a>(
        self,
        selected: &'a OriginalChartSelection<'a>,
        nodes: &[QNodeId],
        require_literals: bool,
        work: &mut impl Work,
    ) -> Result<Option<RealizedChartOverlay<'a>>> {
        let q = &selected.source.q;
        let mut placement = PlacementCorrespondence::new(q, &self);
        for &node in nodes {
            let source = q.physical_node(node);
            let mut image = None;
            for &port in q.node_port_ids(node) {
                let target = self
                    .cells
                    .port(super::rounded_port_image(&self.graph, port))
                    .node;
                if image.replace(target).is_some_and(|old| old != target) {
                    return Ok(None);
                }
            }
            let target = image.expect("exact Q node has a port");
            let native = self.cells.physical_node(target);
            if native.pole != source.pole {
                return Ok(None);
            }
            let frame = selected.source.sources.frame;
            if require_literals {
                // This admission currently handles only nonpolar Chart words.
                if source.pole.is_some() {
                    return Ok(None);
                }
                let port = self.cells.first_node_port(native.id);
                let written = self.encoded_site(port);
                let exact = &q.first_node_bank(source.id).point;
                let longitude = exact_canonical_longitude_with_work(frame, &exact.x, work)?;
                if !longitude.try_eq_with_work(&ExactRational::from_f64(written.x), work)?
                    || !exact
                        .y
                        .try_eq_with_work(&ExactRational::from_f64(written.y), work)?
                {
                    return Ok(None);
                }
            }

            if source.pole.is_none() {
                let port = self.cells.first_node_port(native.id);
                if self.encoded_site(port).x.to_bits()
                    == (-frame.longitude().half_period()).to_bits()
                {
                    let exact = &q.first_node_bank(source.id).point.x;
                    let longitude = exact_canonical_longitude_with_work(frame, exact, work)?;
                    if !longitude.try_eq_with_work(
                        &ExactRational::from_f64(-frame.longitude().half_period()),
                        work,
                    )? {
                        return Ok(None);
                    }
                }
            }

            if !placement.bind(node, target) {
                return Ok(None);
            }
        }
        let image = |node| placement.admitted_image(node);
        let mut atom_darts = vec![None; self.graph.atoms.len()];
        for (index, dart) in self.cells.darts.iter().enumerate().step_by(2) {
            let index = u32::try_from(index).expect("admitted native dart");
            for &(atom, reversed) in self.span_atoms(dart.span.0 as usize) {
                #[expect(
                    clippy::indexing_slicing,
                    reason = "span membership uses the issued native atom census"
                )]
                let departure = &mut atom_darts[atom];
                *departure = Some(index ^ u32::from(reversed));
            }
        }
        let mut routes = std::iter::repeat_with(Vec::<u32>::new)
            .take(q.spans.len())
            .collect::<Vec<_>>();
        for (input, section) in self.source_inputs.iter().enumerate() {
            #[expect(
                clippy::indexing_slicing,
                reason = "original source sections stage routes in their issuing Q span order"
            )]
            let route = &mut routes[section.span as usize];
            for (atom, reverse) in self.graph.input_atoms(input) {
                work.charge_into_error(1)?;
                let [start, end] = self.graph.atom(atom).ends;
                if start == end {
                    continue;
                }
                #[expect(
                    clippy::indexing_slicing,
                    reason = "input routes name atoms in this same admitted native drawing"
                )]
                let dart = atom_darts[atom];
                let Some(dart) = dart else {
                    return Ok(None);
                };
                route.push(dart ^ u32::from(reverse));
            }
        }
        let mut used_site = vec![false; self.node_count()];
        let mut departures = vec![None; self.cells.darts.len()];
        let mut used_span = vec![false; self.span_count()];
        for ((route, chart_span), &original_dart) in routes.iter().zip(&q.spans).zip(&q.span_darts)
        {
            let [start, ..] = route.as_slice() else {
                continue;
            };
            if require_literals && route.len() != 1 {
                return Ok(None);
            }
            let Some(original_dart) = original_dart else {
                return Ok(None);
            };
            let [a, b] = chart_span.nodes.map(image);
            let start = *start;
            let end = *route.last().expect("nonempty route");
            if self.dart(start).from_node != a || self.dart(end).to_node != b {
                return Ok(None);
            }
            for (drawn, original) in [(start, original_dart.0), (end ^ 1, original_dart.0 ^ 1)] {
                #[expect(
                    clippy::indexing_slicing,
                    reason = "both endpoints of a verified route issue native departures"
                )]
                let departure = &mut departures[drawn as usize];
                *departure = Some(original);
            }
            for &dart in route {
                #[expect(
                    clippy::indexing_slicing,
                    reason = "each route uses spans from the admitted native drawing"
                )]
                let used = &mut used_span[(dart / 2) as usize];
                if std::mem::replace(used, true) {
                    return Ok(None);
                }
            }
            for &[before, after] in route.array_windows() {
                let site = self.dart(before).to_node;
                if site != self.dart(after).from_node || placement.has_original(site) || {
                    #[expect(
                        clippy::indexing_slicing,
                        reason = "native routed departures supply node IDs in this site mask"
                    )]
                    let used = &mut used_site[site.0 as usize];
                    std::mem::replace(used, true)
                } {
                    return Ok(None);
                }
            }
        }
        let exact = ExactCells(q);
        #[expect(
            clippy::indexing_slicing,
            reason = "original departures name routes by their issuing original span ordinals"
        )]
        let route_of = |dart: u32| &routes[q.dart(QDartId(dart)).span.0 as usize];
        #[expect(
            clippy::indexing_slicing,
            reason = "native fan departures address the candidate departure column"
        )]
        let original_departure = |dart: u32| departures[dart as usize];
        for &node in nodes {
            let original_fan = exact
                .incident_darts(node.0)
                .filter(|&dart| !route_of(dart).is_empty())
                .collect::<Vec<_>>();
            let [first, _, _, ..] = original_fan.as_slice() else {
                continue;
            };
            let mut native_fan = self
                .incident_darts(image(node).0)
                .filter_map(original_departure)
                .collect::<Vec<_>>();
            let Some(start) = native_fan.iter().position(|dart| dart == first) else {
                return Ok(None);
            };
            native_fan.rotate_left(start);
            if native_fan != original_fan {
                return Ok(None);
            }
        }
        let route_walk = |walk: &CellWalk| -> Option<CellWalk> {
            let mut darts = Vec::new();
            for &dart in walk.darts() {
                let route = route_of(dart);
                if route.is_empty() {
                    return None;
                }
                if dart & 1 == 0 {
                    darts.extend(route);
                } else {
                    darts.extend(route.iter().rev().map(|dart| dart ^ 1));
                }
            }
            Some(CellWalk::from_darts(darts))
        };
        let areal = match &selected.layout.areal {
            ArealLayout::Empty => ArealLayout::Empty,
            ArealLayout::Full => ArealLayout::Full,
            ArealLayout::Boundaries(walks) => {
                let Some(walks) = walks
                    .iter()
                    .map(|(face, walk)| Some((*face, route_walk(walk)?)))
                    .collect::<Option<Vec<_>>>()
                else {
                    return Ok(None);
                };
                ArealLayout::Boundaries(walks)
            },
        };
        let Some(lines) = selected
            .layout
            .lines
            .iter()
            .map(route_walk)
            .collect::<Option<Vec<_>>>()
        else {
            return Ok(None);
        };
        let points: Vec<u32> = selected
            .layout
            .points
            .iter()
            .map(|&node| image(QNodeId(node)).0)
            .collect();
        if let ArealLayout::Boundaries(walks) = &areal
            && !self.check_regions(walks, &lines, &points, selected.pole_interiors, work)?
        {
            return Ok(None);
        }
        Ok(Some(RealizedChartOverlay {
            drawing: self,
            layout: SelectedLayout {
                areal,
                lines,
                points,
            },
            originals: placement.originals,
            selected,
        }))
    }

    /// Selected-left boundary constraints must name the same sewn components.
    /// Check closed residual paths against those faces without consulting input rows.
    fn check_regions(
        &self,
        walks: &[(usize, CellWalk)],
        lines: &[CellWalk],
        points: &[u32],
        pole_interiors: [bool; 2],
        work: &mut impl Work,
    ) -> Result<bool> {
        let mut boundary = vec![false; self.span_count()];
        for (_, walk) in walks {
            for &dart in walk.darts() {
                #[expect(
                    clippy::indexing_slicing,
                    reason = "boundary walks consist of spans in this admitted drawing"
                )]
                let boundary = &mut boundary[(dart / 2) as usize];
                *boundary = true;
            }
        }
        #[expect(
            clippy::indexing_slicing,
            reason = "dual arcs and boundary flags share the admitted span domain"
        )]
        let is_boundary = |span: usize| boundary[span];
        let arcs = FaceDual::from_topology(self);
        let mut component = vec![u32::MAX; self.face_count()];
        let mut stack = Vec::new();
        for seed in 0..component.len() {
            #[expect(
                clippy::indexing_slicing,
                reason = "seeds are enumerated within the same component column"
            )]
            let component_at_seed = &mut component[seed];
            if *component_at_seed != u32::MAX {
                continue;
            }
            let root = u32::try_from(seed).expect("admitted face");
            *component_at_seed = root;
            stack.push(seed);
            while let Some(face) = stack.pop() {
                for arc in arcs.arcs_from(face) {
                    work.charge_into_error(1)?;
                    let target = arc.to as usize;
                    if !is_boundary(arc.span) {
                        #[expect(
                            clippy::indexing_slicing,
                            reason = "dual arcs target faces in their original admitted census"
                        )]
                        let component_at_target = &mut component[target];
                        if *component_at_target == u32::MAX {
                            *component_at_target = root;
                            stack.push(target);
                        }
                    }
                }
            }
        }
        #[expect(
            clippy::indexing_slicing,
            reason = "both directed faces and isolated hosts are faces of this completed dual"
        )]
        let component_of = |face: u32| component[face as usize];
        let mut occupied = std::collections::BTreeMap::new();
        let mut exterior = std::collections::BTreeSet::new();
        let mut images_of_faces = std::collections::BTreeMap::new();
        for (region, walk) in walks {
            for &dart in walk.darts() {
                let [left, right] = [dart, dart ^ 1].map(|dart| component_of(self.left_face(dart)));
                exterior.insert(right);
                if occupied
                    .insert(left, *region)
                    .is_some_and(|old| old != *region)
                    || images_of_faces
                        .insert(*region, left)
                        .is_some_and(|old| old != left)
                {
                    return Ok(false);
                }
            }
        }
        if occupied.keys().any(|region| exterior.contains(region)) {
            return Ok(false);
        }
        let belongs = |face: u32| occupied.contains_key(&component_of(face));
        for &node in points {
            if self
                .incident_darts(node)
                .any(|dart| belongs(self.left_face(dart)))
                || self
                    .faces
                    .source_node_host(QNodeId(node))
                    .is_some_and(|face| belongs(face.0))
            {
                return Ok(false);
            }
        }
        for dart in lines.iter().flat_map(CellWalk::darts) {
            if belongs(self.left_face(*dart)) || belongs(self.left_face(*dart ^ 1)) {
                return Ok(false);
            }
        }
        for ((pole, interval), selected) in [
            (
                super::ChartPole::South,
                self.faces.cut_interval_faces.first(),
            ),
            (
                super::ChartPole::North,
                self.faces.cut_interval_faces.last(),
            ),
        ]
        .into_iter()
        .zip(pole_interiors)
        {
            let on_boundary = self
                .cells
                .nodes
                .iter()
                .find(|node| node.pole == Some(pole))
                .is_some_and(|node| {
                    self.incident_darts(node.id.0)
                        .any(|dart| is_boundary((dart / 2) as usize))
                });
            if !on_boundary {
                let face = interval.expect("sewn Q pole interval");
                if belongs(face.0) != selected {
                    return Ok(false);
                }
            }
        }
        Ok(true)
    }
}

impl RealizedChartOverlay<'_> {
    /// Charge the approved drawing and write it with any requested fields.
    fn publish<M: ChartMetric>(
        self,
        axes: CoordinateAxes,
        strict: bool,
        operation: OverlayOp,
        metric: Option<&SourceArcMetricAccess<'_, '_, M>>,
        growth: &mut ExpansionBudget,
        work: &mut impl Work,
    ) -> Result<Shape> {
        let Self {
            drawing,
            layout,
            originals,
            selected,
        } = self;
        let topology = selected.source;
        drawing.charge_growth(topology, growth, work)?;
        if axes != CoordinateAxes::XY {
            let mut ordinates = vec![NodeOrdinates::default(); drawing.node_count()];
            let exact = originals.iter().flatten().copied().collect::<Vec<_>>();
            let donors = selected.donors(&exact, work)?;
            let mut donors = donors.iter();
            let mut required = vec![CoordinateAxes::XY; drawing.node_count()];
            let mut sites = Vec::new();
            for (id, source) in originals.iter().enumerate() {
                if source.is_some() {
                    continue;
                }
                let id = u32::try_from(id).expect("admitted native node");
                if drawing.incident_darts(id).next().is_some() {
                    sites.push((id, axes, None));
                }
            }
            let mut routed = drawing.source_requests(topology, &sites, work)?.into_iter();
            let mut next = sites.into_iter().peekable();
            let mut destinations = Vec::new();
            let mut requests = Vec::new();
            let rows = originals.into_iter().zip(&mut required).zip(&mut ordinates);
            for (id, ((source, needs), destination)) in rows.enumerate() {
                let input = if source.is_some() {
                    OriginalChartSelection::requests(
                        donors.next().expect("exact site row"),
                        axes,
                        None,
                        work,
                    )?
                } else if next.peek().is_some_and(|site| site.0 as usize == id) {
                    next.next();
                    routed.next().expect("routed site row")
                } else {
                    continue;
                };
                for request in &input.requests {
                    let record = topology
                        .sources
                        .source_catalog
                        .source_record(request.root());
                    let first = operation == OverlayOp::Difference;
                    if let Some(axes) = topology
                        .sources
                        .source_catalog
                        .original_non_areal_axes(record, first)
                    {
                        *needs = needs.union(axes);
                    }
                }
                destinations.push(destination);
                requests.push(input);
            }
            for (destination, value) in destinations
                .into_iter()
                .zip(resolve_request_rows(&requests, topology, metric, work)?)
            {
                *destination = value;
            }
            let mut components = super::emission::QOverlayRequests {
                polygons: selected.polygon_fields.clone(),
                lines: Vec::new(),
                points: Vec::new(),
            };
            #[expect(
                clippy::indexing_slicing,
                reason = "required field masks align with the realized native node roster"
            )]
            let required_at = |node: u32| required[node as usize];
            #[expect(
                clippy::indexing_slicing,
                reason = "resolved field values are scattered back into that same native node roster"
            )]
            let ordinates_at = |node: u32| ordinates[node as usize];
            for walk in &layout.lines {
                components.lines.push(
                    walk.nodes(&drawing).fold(CoordinateAxes::XY, |axes, node| {
                        axes.union(required_at(node))
                    }),
                );
            }
            components
                .points
                .extend(layout.points.iter().copied().map(required_at));
            return drawing.write_layout(
                layout,
                axes,
                strict,
                Self::selected_side(topology),
                ordinates_at,
                None,
                Some(&components),
            );
        }
        drawing.write_layout(
            layout,
            axes,
            strict,
            Self::selected_side(topology),
            |_| NodeOrdinates::default(),
            None,
            None,
        )
    }

    const fn selected_side(topology: &super::ExactGeographicTopology) -> SurfaceSide {
        let orientation = topology.sources.frame.orientation();
        if orientation.longitude_east() == orientation.latitude_north() {
            SurfaceSide::Left
        } else {
            SurfaceSide::Right
        }
    }
}
