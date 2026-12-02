//! Select original closed Chart support and resolve fields at original contacts.

use super::build::ChartGridSelection;
use super::exact_cells::ExactCells;
use super::{ExactGeographicTopology, ExactRational, QDartId, QNodeId};
use crate::error::{ResourceError, Result};
use crate::geometry::constructive::PlanarGrid;
use crate::geometry::graph::row_sets::{RowSet, RowSetBuilder};
use crate::geometry::graph::{
    ArealLayout, CellSelection, CellTopology as _, CellWalk, SelectedLayout,
    selected_layout_with_components_and_work,
};
use crate::geometry::ordinates::{
    RequestRowInput, RootId, RootRequest, SourceArcMetricAccess, resolve_request_rows,
};
use crate::geometry::segments::ordering;
use crate::geometry::{ChartMetric, CoordinateAxes, MOrdinate, OverlayOp, Point, ZOrdinate};
use crate::work::Work;

impl super::ExactGeographicQ {
    /// Publish a walk through the original quotient's exact ports.
    fn walk_ports(&self, walk: &CellWalk, work: &mut impl Work) -> Result<Vec<super::QPortId>> {
        native_walk_ports(walk, &self.darts, &self.ports, |a, b| a == b, work)
    }
}

impl super::QuotientFaces {
    /// Publish a walk through this rotation's ports. The native writer supplies
    /// equality in its written coordinates without changing physical incidence.
    pub(super) fn walk_ports(
        &self,
        walk: &CellWalk,
        same_position: impl Fn(super::QPortId, super::QPortId) -> bool,
        work: &mut impl Work,
    ) -> Result<Vec<super::QPortId>> {
        native_walk_ports(walk, &self.darts, &self.ports, same_position, work)
    }
}

/// Walk geometry has one owner: its darts and endpoint ports must come from
/// the same admitted quotient. A gauge change at one physical site adds a
/// coordinate record, not a selected span or a field donor.
#[expect(
    clippy::indexing_slicing,
    reason = "an admitted walk indexes its owner's darts and each dart's admitted endpoint ports"
)]
fn native_walk_ports(
    walk: &CellWalk,
    darts: &[super::QDart],
    ports: &[super::QPort],
    same_position: impl Fn(super::QPortId, super::QPortId) -> bool,
    work: &mut impl Work,
) -> Result<Vec<super::QPortId>> {
    work.charge_product_into_error(walk.darts().len(), 3)?;
    let mut out = Vec::new();
    let node = |port: super::QPortId| ports[port.0 as usize].node;
    let append = |out: &mut Vec<super::QPortId>, port| -> Result<()> {
        if let Some(&last) = out.last() {
            if node(last) != node(port) {
                return Err(crate::geometry::GeometryErrorKind::message(
                    "selected Q walk has disconnected native port uses",
                ));
            }
            if same_position(last, port) {
                return Ok(());
            }
        }
        out.push(port);
        Ok(())
    };
    for &dart in walk.darts() {
        let dart = &darts[dart as usize];
        append(&mut out, dart.from_port)?;
        out.push(dart.to_port);
    }
    if let (Some(&first), Some(&last)) = (out.first(), out.last())
        && node(first) == node(last)
    {
        append(&mut out, first)?;
    }
    Ok(out)
}

/// Literal sites and resolved fields keyed by the original quotient's physical nodes.
struct LiteralChartSites(Vec<Option<Point>>);

impl LiteralChartSites {
    fn new(q: &super::ExactGeographicQ) -> Self {
        Self(vec![None; q.nodes.len()])
    }

    /// Absent until the drawing admits this physical node for publication.
    #[expect(
        clippy::indexing_slicing,
        reason = "node IDs belong to the quotient that sized this bank"
    )]
    fn point(&self, node: QNodeId) -> Option<Point> {
        self.0[node.0 as usize]
    }

    #[expect(
        clippy::indexing_slicing,
        reason = "literal sites are written by admitted physical node ID"
    )]
    fn slot(&mut self, node: QNodeId) -> &mut Option<Point> {
        &mut self.0[node.0 as usize]
    }
}

/// Selected walks and sites in the exact Q namespace; never an encoded layout.
pub(in crate::geometry::topology) struct OriginalChartSelection<'a> {
    pub(super) source: &'a ExactGeographicTopology,
    pub(super) layout: SelectedLayout,
    pub(super) pole_interiors: [bool; 2],
    /// Required areal fields keyed by exact selected face-component root.
    pub(super) polygon_fields: Vec<CoordinateAxes>,
}

impl<'a> OriginalChartSelection<'a> {
    pub(in crate::geometry::topology) fn new(
        source: &'a ExactGeographicTopology,
        operation: OverlayOp,
        work: &mut impl Work,
    ) -> Result<Self> {
        let q = ExactCells(&source.q);
        let support = source.q.support()?;
        let row_count = source.sources.row_count;
        work.charge_product_into_error(row_count, 1)?;
        work.charge_product_into_error(q.face_count(), 3)?;
        work.charge_product_into_error(q.span_count(), 1)?;
        work.charge_product_into_error(q.node_count(), 1)?;
        let mut sets = RowSetBuilder::new(row_count)?;
        let mut faces = vec![RowSet::EMPTY; q.face_count()];
        // Keep a persistent root across original face preorder. Only interval
        // endpoints change it; a common set of occupants is never copied for
        // every face, span, or point.
        let face_rows = &support.face_rows;
        let mut events = Vec::new();
        for (row, intervals) in face_rows.row_intervals().enumerate() {
            for &[low, high] in intervals {
                work.charge_into_error(2)?;
                events.push((low, true, row));
                events.push((high, false, row));
            }
        }
        ordering::try_sort_with_work(&mut events, work)?;
        let mut order = vec![0; q.face_count()];
        for (face, &index) in face_rows.face_order.iter().enumerate() {
            #[expect(
                clippy::indexing_slicing,
                reason = "the face preorder was issued by this global quotient"
            )]
            let slot = &mut order[index];
            *slot = face;
        }
        let mut root = RowSet::EMPTY;
        let mut event = events.into_iter().peekable();
        for (position, face) in order.into_iter().enumerate() {
            work.charge_into_error(1)?;
            while event.peek().is_some_and(|&(at, ..)| at == position) {
                work.charge_into_error(1)?;
                let (_, starts, row) = event.next().expect("checked event");
                root = sets.set(root, row, starts);
            }
            #[expect(
                clippy::indexing_slicing,
                reason = "the inverse preorder contains only faces in the original census"
            )]
            let face_root = &mut faces[face];
            *face_root = root;
        }
        #[expect(
            clippy::indexing_slicing,
            reason = "span sides and isolated hosts are faces issued by this quotient"
        )]
        let face_root = |face: u32| faces[face as usize];
        let choose = |sets: &RowSetBuilder, root| {
            operation.select_count(sets.count(root), sets.contains(root, 0), row_count)
        };
        let mut spans = Vec::with_capacity(q.span_count());
        let mut node_roots = vec![RowSet::EMPTY; q.node_count()];
        for (span, dart) in q.0.darts.iter().step_by(2).enumerate() {
            work.charge_into_error(1)?;
            let [left, right] = q.span_faces(span).map(face_root);
            let mut closed = sets.union(left, right);
            for row in source
                .q
                .span_line_rows
                .row(dart.span.0 as usize)
                .into_iter()
                .flatten()
                .chain(
                    support
                        .span_collapsed_rows
                        .row(dart.span.0 as usize)
                        .into_iter()
                        .flatten(),
                )
            {
                work.charge_into_error(1)?;
                closed = sets.set(closed, row.0 as usize, true);
            }
            spans.push(choose(&sets, closed));
            for node in [dart.from_node, dart.to_node] {
                #[expect(
                    clippy::indexing_slicing,
                    reason = "the paired darts issue physical nodes in this census"
                )]
                let root = &mut node_roots[node.0 as usize];
                *root = sets.union(*root, closed);
            }
        }
        for (node, host) in q.isolated_hosts() {
            work.charge_into_error(1)?;
            #[expect(
                clippy::indexing_slicing,
                reason = "isolated nodes also belong to the original node census"
            )]
            let root = &mut node_roots[node as usize];
            *root = face_root(host);
        }
        let nodes = node_roots
            .into_iter()
            .enumerate()
            .map(|(node, mut root)| {
                work.charge_into_error(1)?;
                for row in support.node_point_rows.row(node).into_iter().flatten() {
                    work.charge_into_error(1)?;
                    root = sets.set(root, row.0 as usize, true);
                }
                Ok(choose(&sets, root))
            })
            .collect::<Result<Vec<_>>>()?;
        let faces = faces
            .into_iter()
            .map(|root| choose(&sets, root))
            .collect::<Vec<_>>();
        #[expect(
            clippy::indexing_slicing,
            reason = "pole hosts belong to the same admitted face census"
        )]
        let pole_interiors = [false, true].map(|north| faces[q.pole_face(north) as usize]);
        work.charge_product_into_error(faces.len(), 2)?;
        let selection = CellSelection {
            faces,
            spans,
            nodes,
        };
        let (layout, components) = selected_layout_with_components_and_work(&q, &selection, work)?;
        let mut polygon_fields = vec![CoordinateAxes::XY; components.len()];
        let first_row_only = operation == OverlayOp::Difference;
        work.charge_product_into_error(support.face_fields.len(), 1)?;
        // An empty field column is valid when there is no seeded areal sweep.
        let fields = support
            .face_fields
            .iter()
            .zip(&selection.faces)
            .zip(components);
        for ((&[all, first], &selected), component) in fields {
            if selected {
                #[expect(
                    clippy::indexing_slicing,
                    reason = "a component root is an original face ordinal"
                )]
                let fields = &mut polygon_fields[component];
                *fields = fields.union(if first_row_only { first } else { all });
            }
        }
        Ok(Self {
            source,
            layout,
            pole_interiors,
            polygon_fields,
        })
    }

    /// Publish already-literal closed-strip cells without a second drawing.
    /// Resolve original donor rows once per physical node. At a pole,
    /// selected walks keep their individual incident meridian spellings.
    pub(super) fn emit_literal_grid<M: ChartMetric, W: Work>(
        &self,
        grid: PlanarGrid,
        axes: CoordinateAxes,
        metric: Option<&SourceArcMetricAccess<'_, '_, M>>,
        work: &mut W,
    ) -> Result<ChartGridSelection> {
        use crate::geometry::{CoordSeq, Shape};
        let area_walks = match &self.layout.areal {
            ArealLayout::Empty => &[][..],
            ArealLayout::Full => {
                return Ok(ChartGridSelection::Selected(Shape::Polygon(
                    crate::geometry::Polygon::full(),
                )));
            },
            ArealLayout::Boundaries(walks) => walks,
        };
        let chart_left = super::super::exact::chart_left_surface_side(self.source.sources.frame);
        let q = &self.source.q;
        let cells = ExactCells(q);
        work.charge_product_into_error(q.nodes.len(), 2)?;
        let mut selected = vec![false; q.nodes.len()];
        for node in area_walks
            .iter()
            .map(|(_, walk)| walk)
            .chain(&self.layout.lines)
            .flat_map(|walk| walk.nodes(&cells))
            .chain(self.layout.points.iter().copied())
        {
            work.charge_into_error(1)?;
            #[expect(
                clippy::indexing_slicing,
                reason = "selected walks and point IDs come from this quotient's node roster"
            )]
            let selected = &mut selected[node as usize];
            *selected = true;
        }
        let mut nodes = Vec::new();
        let mut sites = LiteralChartSites::new(q);
        for ((source, site), wanted) in q.nodes.iter().zip(&mut sites.0).zip(selected) {
            work.charge_into_error(1)?;
            if !wanted {
                continue;
            }
            // At a pole one physical field recipient can have several
            // admitted meridian gauges; a standalone point uses the first.
            let ports = q.node_port_ids(source.id);
            if source.pole.is_none() && ports.len() != 1 {
                return Ok(ChartGridSelection::Unresolved);
            }
            let port = *ports.first().expect("an admitted Q node has a port");
            let Some(xy) = self.literal_grid_port(port, work)? else {
                return Ok(ChartGridSelection::Unresolved);
            };
            *site = Some(xy);
            nodes.push(source.id);
        }
        self.resolve_literal_grid_sites(&nodes, &mut sites, axes, metric, work)?;
        let gauged = |port: super::QPortId, site: Point, work: &mut W| -> Result<Option<Point>> {
            Ok(self
                .literal_grid_port(port, work)?
                .map(|xy| site.with_xy_raw(xy.x, xy.y)))
        };
        let mut parts = Vec::new();
        work.charge_product_into_error(area_walks.len(), 1)?;
        let mut area_walks = area_walks.iter().collect::<Vec<_>>();
        ordering::try_sort_by_with_work(&mut area_walks, work, |left, right, _| {
            Ok(left.0.cmp(&right.0))
        })?;
        work.charge_product_into_error(area_walks.len(), 1)?;
        for component in area_walks.chunk_by(|left, right| left.0 == right.0) {
            let mut shell = None;
            let mut has_pole = false;
            let mut holes = Vec::new();
            let mut common = axes;
            for (_, walk) in component {
                let mut points = Vec::new();
                let mut area = ExactRational::zero();
                let mut previous: Option<&super::ExactChartPoint> = None;
                let written = q.walk_ports(walk, work)?;
                for port in written {
                    work.charge_into_error(1)?;
                    let record = q.port(port);
                    let node = record.node;
                    let site = sites.point(node).expect("selected literal boundary site");
                    let site = if q.physical_node(node).pole.is_some() {
                        has_pole = true;
                        let Some(site) = gauged(port, site, work)? else {
                            return Ok(ChartGridSelection::Unresolved);
                        };
                        site
                    } else {
                        site
                    };
                    common = common.intersection(site.axes());
                    points.push(site);
                    let point = &record.point;
                    if let Some(prior) = previous {
                        // Ring roles come from the continuous native lift.
                        // Signed longitude labels can invert the raw shoelace
                        // of a seam-crossing shell or hole at publication.
                        let forward = prior.x.try_product_with_work(&point.y, work)?;
                        let backward = prior.y.try_product_with_work(&point.x, work)?;
                        area = area.try_add_with_work(
                            &forward.try_subtract_with_work(&backward, work)?,
                            work,
                        )?;
                    }
                    previous = Some(point);
                }
                match area.try_cmp_with_work(&ExactRational::zero(), work)? {
                    std::cmp::Ordering::Greater if shell.is_none() => shell = Some(points),
                    std::cmp::Ordering::Less => holes.push(points),
                    std::cmp::Ordering::Equal | std::cmp::Ordering::Greater => {
                        return Ok(ChartGridSelection::Unresolved);
                    },
                }
            }
            // One polygon has one axes contract. A missing axis on any
            // selected shell or hole port removes only that axis from the
            // component, without changing fields on other selected walks.
            let mut ring = |mut points: Vec<Point>| {
                Self::restrict_literal_grid_axes(&mut points, common, work)?;
                crate::geometry::Ring::try_from_closed(CoordSeq::try_from_points(&points)?)
            };
            let shell = shell.map(&mut ring).transpose()?;
            let holes = holes.into_iter().map(ring).collect::<Result<Vec<_>>>()?;
            if let Some(shell) = shell {
                if has_pole {
                    use crate::geometry::types::SurfaceRing;
                    if !holes.is_empty() {
                        return Ok(ChartGridSelection::Unresolved);
                    }
                    parts.push(Shape::Polygon(crate::geometry::Polygon::surface(
                        SurfaceRing::new(shell, chart_left),
                        Vec::new(),
                    )));
                } else {
                    parts.push(Shape::Polygon(crate::geometry::Polygon::new(shell, holes)));
                }
            } else if !holes.is_empty() {
                // With no bounded shell, the clockwise boundaries enclose
                // excluded disks. Native Q keeps the selected background on
                // Chart left. Use the ordinary explicitly directed surface
                // representation for all boundaries of this one component.
                use crate::geometry::types::SurfaceRing;
                work.charge_product_into_error(holes.len(), 1)?;
                let mut boundaries = holes
                    .into_iter()
                    .map(|ring| SurfaceRing::new(ring, chart_left));
                let shell = boundaries
                    .next()
                    .expect("selected background has a boundary");
                parts.push(Shape::Polygon(crate::geometry::Polygon::surface(
                    shell,
                    boundaries.collect(),
                )));
            } else {
                return Ok(ChartGridSelection::Unresolved);
            }
        }

        for walk in &self.layout.lines {
            let line = match self.literal_grid_line(
                walk,
                grid,
                axes,
                metric,
                |port, work| {
                    let node = q.port(port).node;
                    let site = sites.point(node);
                    if q.physical_node(node).pole.is_some() {
                        gauged(port, site.expect("selected literal line site"), work)
                    } else {
                        Ok(site)
                    }
                },
                work,
            )? {
                ChartGridSelection::Selected(line) => line,
                declined @ (ChartGridSelection::IncompatibleMandatoryPin
                | ChartGridSelection::IncompatibleSelectedSignedBranch
                | ChartGridSelection::Unresolved) => return Ok(declined),
            };
            parts.push(line);
        }
        for &node in &self.layout.points {
            work.charge_into_error(1)?;
            parts.push(Shape::Point(
                sites.point(QNodeId(node)).expect("selected literal site"),
            ));
        }
        work.charge_product_into_error(parts.len(), 1)?;
        super::retained::assemble(parts, axes).map(ChartGridSelection::Selected)
    }

    /// Decorate only admitted output sites using their original donor clocks.
    fn resolve_literal_grid_sites<M: ChartMetric>(
        &self,
        nodes: &[QNodeId],
        sites: &mut LiteralChartSites,
        axes: CoordinateAxes,
        metric: Option<&SourceArcMetricAccess<'_, '_, M>>,
        work: &mut impl Work,
    ) -> Result<()> {
        if axes != CoordinateAxes::XY && !nodes.is_empty() {
            let inputs = self
                .donors(nodes, work)?
                .iter()
                .zip(nodes)
                .map(|(donors, node)| {
                    let literal = sites.point(*node).expect("selected literal site");
                    self.literal_grid_requests(donors, literal, axes, work)
                })
                .collect::<Result<Vec<_>>>()?;
            for (node, values) in
                nodes
                    .iter()
                    .zip(resolve_request_rows(&inputs, self.source, metric, work)?)
            {
                work.charge_into_error(1)?;
                let site = sites.slot(*node);
                let xy = site.expect("selected literal site");
                *site = Some(Point::new_raw_axes(
                    xy.x,
                    xy.y,
                    ZOrdinate(values.z.value()),
                    MOrdinate(values.m.value()),
                ));
            }
        }
        Ok(())
    }

    /// Replace ambiguous span clocks with the winning original crossing. The
    /// winner can lie on an omitted zero link and need not be a span endpoint.
    fn literal_grid_requests(
        &self,
        donors: &[ChartDonor],
        literal: Point,
        axes: CoordinateAxes,
        work: &mut impl Work,
    ) -> Result<RequestRowInput> {
        let choices = self
            .source
            .chart
            .grid_field_choices
            .at(crate::geometry::PointKey::new(literal), work)?;
        if choices.is_empty() {
            return Self::requests(donors, axes, None, work);
        }
        work.charge_product_into_error(donors.len(), choices.len().ilog2() as usize + 1)?;
        let mut requests = Vec::new();
        for donor in donors {
            if donor.parameter.is_zero()
                || donor.parameter.is_one()
                || choices
                    .binary_search_by_key(&donor.root, |entry| entry.1.0)
                    .is_err()
            {
                requests.push(RootRequest::new_with_work(
                    RootId::from_index(donor.root),
                    donor.parameter.try_clone_with_work(work)?,
                    work,
                )?);
            }
        }
        for (_, edge, parameter) in choices {
            requests.push(RootRequest::new_with_work(
                RootId::from_index(edge.0),
                parameter.try_clone_with_work(work)?,
                work,
            )?);
        }
        Ok(RequestRowInput { axes, requests })
    }

    /// Publish each native periodic component on its selected left. The cut
    /// and encoding-only signed seam stations share the same continuity
    /// check: both incidences must use one original carrier and abutting
    /// directed source intervals.
    pub(super) fn emit_literal_periodic<M: ChartMetric, W: Work>(
        &self,
        signed_seam_splits: &[bool],
        axes: CoordinateAxes,
        metric: Option<&SourceArcMetricAccess<'_, '_, M>>,
        work: &mut W,
    ) -> Result<Option<crate::geometry::Shape>> {
        use crate::geometry::types::SurfaceRing;
        use crate::geometry::{CoordSeq, Polygon, Ring, Shape};
        let chart_left = super::super::exact::chart_left_surface_side(self.source.sources.frame);
        let q = &self.source.q;
        #[expect(
            clippy::indexing_slicing,
            reason = "quotient node keys are aligned with admitted physical nodes"
        )]
        let topology_only = |node: QNodeId| match q.node_keys[node.0 as usize] {
            super::QNodeKey::Cut(_) => true,
            super::QNodeKey::Source(id) => signed_seam_splits
                .get(id.0 as usize)
                .copied()
                .unwrap_or(false),
        };
        let sites = if axes == CoordinateAxes::XY {
            None
        } else {
            let mut nodes = Vec::new();
            work.charge_product_into_error(q.nodes.len(), 1)?;
            let mut sites = LiteralChartSites::new(q);
            let areal = match &self.layout.areal {
                ArealLayout::Boundaries(walks) => &walks[..],
                ArealLayout::Empty | ArealLayout::Full => &[],
            };
            let cells = ExactCells(q);
            for node in areal
                .iter()
                .map(|(_, walk)| walk)
                .chain(&self.layout.lines)
                .flat_map(|walk| walk.nodes(&cells))
                .chain(self.layout.points.iter().copied())
            {
                work.charge_into_error(1)?;
                let node = QNodeId(node);
                if topology_only(node) || q.physical_node(node).pole.is_some() {
                    continue;
                }
                let slot = sites.slot(node);
                if slot.is_some() {
                    continue;
                }
                let Some(site) = self.literal_grid_port(q.first_node_port(node), work)? else {
                    return Ok(None);
                };
                *slot = Some(site);
                nodes.push(node);
            }
            self.resolve_literal_grid_sites(&nodes, &mut sites, axes, metric, work)?;
            Some(sites)
        };
        let literal = |port: super::QPortId, work: &mut W| {
            sites
                .as_ref()
                .and_then(|sites| sites.point(q.port(port).node))
                .map_or_else(|| self.literal_grid_port(port, work), |site| Ok(Some(site)))
        };
        let mut parts = Vec::new();
        match &self.layout.areal {
            ArealLayout::Empty => {},
            ArealLayout::Full => return Ok(Some(Shape::Polygon(Polygon::full()))),
            ArealLayout::Boundaries(walks) => {
                work.charge_product_into_error(walks.len(), 1)?;
                let mut walks = walks.iter().collect::<Vec<_>>();
                ordering::try_sort_by_with_work(&mut walks, work, |a, b, _| Ok(a.0.cmp(&b.0)))?;
                for group in walks.chunk_by(|a, b| a.0 == b.0) {
                    let mut boundaries = Vec::new();
                    let mut common = axes;
                    for (_, walk) in group {
                        let darts = walk.darts();
                        let Some(&last) = darts.last() else {
                            return Ok(None);
                        };
                        work.charge_product_into_error(darts.len(), 1)?;
                        let mut stations = Vec::with_capacity(darts.len());
                        let mut prior = last;
                        for &id in darts {
                            work.charge_into_error(1)?;
                            let now = q.dart(QDartId(id));
                            let before = q.dart(QDartId(prior));
                            prior = id;
                            if before.to_node != now.from_node {
                                return Ok(None);
                            }
                            if topology_only(now.from_node) {
                                if !self.literal_cut_continues(before, now, work)? {
                                    return Ok(None);
                                }
                                continue;
                            }
                            let Some(site) = literal(now.from_port, work)? else {
                                return Ok(None);
                            };
                            common = common.intersection(site.axes());
                            stations.push(site);
                        }
                        let Some(&start) = stations.first() else {
                            return Ok(None);
                        };
                        stations.push(start);
                        work.charge_into_error(1)?;
                        boundaries.push(stations);
                    }
                    let mut boundaries = boundaries.into_iter().map(|mut stations| {
                        Self::restrict_literal_grid_axes(&mut stations, common, work)?;
                        let ring = Ring::try_from_closed(CoordSeq::try_from_points(&stations)?)?;
                        Ok(SurfaceRing::new(ring, chart_left))
                    });
                    let shell = boundaries
                        .next()
                        .expect("selected periodic component has boundaries")?;
                    parts.push(Shape::Polygon(Polygon::surface(
                        shell,
                        boundaries.collect::<Result<_>>()?,
                    )));
                }
            },
        }
        for walk in &self.layout.lines {
            let darts = walk.darts();
            let (Some(&first), Some(&last)) = (darts.first(), darts.last()) else {
                return Ok(None);
            };
            let first = q.dart(QDartId(first));
            let last = q.dart(QDartId(last));
            let closed = last.to_node == first.from_node;
            if !closed && (topology_only(first.from_node) || topology_only(last.to_node)) {
                return Ok(None);
            }
            let mut ports = Vec::new();
            let mut before = closed.then_some(last);
            for &id in darts {
                work.charge_into_error(1)?;
                let now = q.dart(QDartId(id));
                if let Some(prior) = before {
                    if prior.to_node != now.from_node {
                        return Ok(None);
                    }
                    if topology_only(now.from_node) {
                        if !self.literal_cut_continues(prior, now, work)? {
                            return Ok(None);
                        }
                    } else if prior.to_port != now.from_port {
                        ports.push(prior.to_port);
                    }
                }
                if !topology_only(now.from_node) {
                    ports.push(now.from_port);
                }
                before = Some(now);
            }
            if closed {
                let Some(&first) = ports.first() else {
                    return Ok(None);
                };
                ports.push(first);
            } else {
                ports.push(last.to_port);
            }
            let Some(line) = Self::literal_grid_line_ports(ports, axes, literal, work)? else {
                return Ok(None);
            };
            parts.push(line);
        }
        for &node in &self.layout.points {
            work.charge_into_error(1)?;
            if topology_only(QNodeId(node)) {
                return Ok(None);
            }
            let Some(p) = literal(q.first_node_port(QNodeId(node)), work)? else {
                return Ok(None);
            };
            parts.push(Shape::Point(p));
        }
        work.charge_product_into_error(parts.len(), 1)?;
        super::retained::assemble(parts, axes).map(Some)
    }

    /// Only a degree-two split of the same directed original intervals can
    /// disappear between adjacent selected darts. A cut is never a donor.
    fn literal_cut_continues(
        &self,
        before: &super::QDart,
        after: &super::QDart,
        work: &mut impl Work,
    ) -> Result<bool> {
        let q = &self.source.q;
        let node = after.from_node.0 as usize;
        if before.to_node != after.from_node || q.node_fan(node).len() != 2 {
            return Ok(false);
        }
        let [a, b] = [before, after].map(|dart| q.span_at(dart.span.0 as usize));
        if a.owners.len() != b.owners.len() || a.owners.is_empty() {
            return Ok(false);
        }
        for (left, right) in a.owners.iter().zip(&b.owners) {
            work.charge_into_error(1)?;
            let forward = (a.ports[0] == before.from_port) != left.reversed;
            if left.source_edge != right.source_edge
                || ((b.ports[0] == after.from_port) != right.reversed) != forward
            {
                return Ok(false);
            }
            let (end, start) = if forward {
                (&left.source_range.end, &right.source_range.start)
            } else {
                (&left.source_range.start, &right.source_range.end)
            };
            if !end.try_eq_with_work(start, work)? {
                return Ok(false);
            }
        }
        Ok(true)
    }

    /// Publish a selected native line. Subdivide a fixed axial branch only
    /// when it is actually written, using the same original inverse cursor.
    fn literal_grid_line<M: ChartMetric, W: Work>(
        &self,
        walk: &CellWalk,
        grid: PlanarGrid,
        axes: CoordinateAxes,
        metric: Option<&SourceArcMetricAccess<'_, '_, M>>,
        mut site: impl FnMut(super::QPortId, &mut W) -> Result<Option<Point>>,
        work: &mut W,
    ) -> Result<ChartGridSelection> {
        let q = &self.source.q;
        let written = q.walk_ports(walk, work)?;
        let mut points = Vec::new();
        let mut prev = None;
        for port in written {
            work.charge_into_error(1)?;
            let Some(point) = site(port, work)? else {
                return Ok(ChartGridSelection::Unresolved);
            };
            if let Some((prior_port, prior)) = prev {
                let [a, b] = [prior_port, port].map(|p: super::QPortId| q.port(p));
                if a.node != b.node
                    && !super::super::exact::grid_link_reads_as(
                        self.source.sources.frame,
                        [&a.point.x, &b.point.x],
                        [prior, point],
                        work,
                    )?
                {
                    use super::super::exact::SignedGridEncoding;

                    // A fixed principal branch may prove unwritable. Only
                    // axial subdivision is allowed after native review.
                    let sources = &self.source.sources;
                    let single_link = sources.edges.len() == 1
                        && sources.pieces.len() == 1
                        && sources.lines.len() == 1
                        && sources.polygons.is_empty();
                    let fixed_sources = &self.source.chart.grid_fixed_axial_sources;
                    if !single_link && fixed_sources.is_empty() {
                        return Ok(ChartGridSelection::Unresolved);
                    }
                    if !a
                        .point
                        .x
                        .try_eq_with_work(&ExactRational::from_f64(prior.x), work)?
                        || !b
                            .point
                            .x
                            .try_eq_with_work(&ExactRational::from_f64(point.x), work)?
                    {
                        return Ok(ChartGridSelection::Unresolved);
                    }
                    let mut span = None;
                    for &d in walk.darts() {
                        work.charge_into_error(1)?;
                        let d = q.dart(QDartId(d));
                        if d.from_port == prior_port && d.to_port == port {
                            span = Some(q.span_at(d.span.0 as usize));
                            break;
                        }
                    }
                    let Some(span) = span else {
                        return Ok(ChartGridSelection::Unresolved);
                    };
                    let [owner] = &span.owners[..] else {
                        return Ok(ChartGridSelection::Unresolved);
                    };
                    let forward = (prior_port == span.ports[0]) != owner.reversed;
                    let clocks = &owner.source_range;
                    if !single_link {
                        work.charge_into_error(u64::from(fixed_sources.len().ilog2()) + 1)?;
                        if !clocks.start.is_zero()
                            || !clocks.end.is_one()
                            || fixed_sources.binary_search(&owner.source_edge).is_err()
                        {
                            return Ok(ChartGridSelection::Unresolved);
                        }
                    }
                    let ends = if forward {
                        [(prior, &clocks.start), (point, &clocks.end)]
                    } else {
                        [(point, &clocks.start), (prior, &clocks.end)]
                    };
                    let mut visits = match self.source.sources.fixed_grid_publication_word(
                        grid,
                        owner.source_edge,
                        ends,
                        |pair, work| {
                            let x = pair.map(|p| ExactRational::from_f64(p.x));
                            super::super::exact::grid_link_reads_as(
                                self.source.sources.frame,
                                [&x[0], &x[1]],
                                pair,
                                work,
                            )
                        },
                        work,
                    )? {
                        SignedGridEncoding::Visits(visits) => visits,
                        SignedGridEncoding::Unsupported => {
                            return Ok(ChartGridSelection::Unresolved);
                        },
                        SignedGridEncoding::Exhausted => {
                            return Ok(ChartGridSelection::IncompatibleSelectedSignedBranch);
                        },
                    };
                    if prior.x > point.x {
                        work.charge_product_into_error(visits.len(), 1)?;
                        visits.reverse();
                    }
                    for knot in visits {
                        let mut p = knot.point;
                        if axes != CoordinateAxes::XY {
                            let requests = [RequestRowInput {
                                axes,
                                requests: vec![RootRequest::new_with_work(
                                    RootId::from_index(
                                        self.source.sources.grid_donor_edge(owner.source_edge).0,
                                    ),
                                    knot.clock,
                                    work,
                                )?],
                            }];
                            let values =
                                resolve_request_rows(&requests, self.source, metric, work)?;
                            let [values] = values.as_slice() else {
                                unreachable!("one request resolves one field row");
                            };
                            p = Point::new_raw_axes(
                                p.x,
                                p.y,
                                ZOrdinate(values.z.value()),
                                MOrdinate(values.m.value()),
                            );
                        }
                        work.charge_into_error(1)?;
                        points.push(p);
                    }
                }
            }
            points.push(point);
            prev = Some((port, point));
        }
        Self::literal_grid_line_points(points, axes, work).map(ChartGridSelection::from)
    }

    fn literal_grid_line_ports<W: Work>(
        written: Vec<super::QPortId>,
        axes: CoordinateAxes,
        mut site: impl FnMut(super::QPortId, &mut W) -> Result<Option<Point>>,
        work: &mut W,
    ) -> Result<Option<crate::geometry::Shape>> {
        let mut points = Vec::new();
        for port in written {
            work.charge_into_error(1)?;
            let Some(p) = site(port, work)? else {
                return Ok(None);
            };
            points.push(p);
        }
        Self::literal_grid_line_points(points, axes, work)
    }

    fn literal_grid_line_points(
        mut points: Vec<Point>,
        axes: CoordinateAxes,
        work: &mut impl Work,
    ) -> Result<Option<crate::geometry::Shape>> {
        use crate::geometry::{CoordSeq, LineSeq, Shape};
        work.charge_product_into_error(points.len(), 1)?;
        let common = points
            .iter()
            .fold(axes, |axes, p| axes.intersection(p.axes()));
        Self::restrict_literal_grid_axes(&mut points, common, work)?;
        Ok(Some(Shape::LineString(LineSeq::try_new(
            CoordSeq::try_from_points(&points)?,
        )?)))
    }

    /// Normalize a selected coordinate sequence to its common admitted axes.
    fn restrict_literal_grid_axes(
        points: &mut [Point],
        axes: CoordinateAxes,
        work: &mut impl Work,
    ) -> Result<()> {
        work.charge_product_into_error(points.len(), 1)?;
        for p in points {
            *p = Point::new_raw_axes(
                p.x,
                p.y,
                ZOrdinate(p.z().filter(|_| axes.has_z())),
                MOrdinate(p.m().filter(|_| axes.has_m())),
            );
        }
        Ok(())
    }

    /// Check a final native port is exactly writable, retaining its pole gauge.
    fn literal_grid_port(
        &self,
        port: super::QPortId,
        work: &mut impl Work,
    ) -> Result<Option<Point>> {
        let point = &self.source.q.port(port).point;
        let longitude = super::ring_roles::exact_canonical_longitude_with_work(
            self.source.sources.frame,
            &point.x,
            work,
        )?;
        let xy = Point::new_raw_xy(
            longitude.round_with_work(work)?,
            point.y.round_with_work(work)?,
        );
        Ok(
            (longitude.try_eq_with_work(&ExactRational::from_f64(xy.x), work)?
                && point
                    .y
                    .try_eq_with_work(&ExactRational::from_f64(xy.y), work)?)
            .then_some(xy),
        )
    }

    /// One original contact with both operands' independent field requests.
    pub(in crate::geometry::topology) fn contact_pair<M: ChartMetric>(
        &self,
        axes: [CoordinateAxes; 2],
        metric: Option<&SourceArcMetricAccess<'_, '_, M>>,
        work: &mut impl Work,
    ) -> Result<Option<(Point, Point)>> {
        let q = ExactCells(&self.source.q);
        let boundary = match &self.layout.areal {
            ArealLayout::Full => {
                let point = Point::new_raw_xy(0.0, 0.0);
                return Ok(Some((point, point)));
            },
            ArealLayout::Empty => None,
            ArealLayout::Boundaries(boundary) => boundary.first().map(|(_, walk)| walk),
        };
        let node = boundary
            .or_else(|| self.layout.lines.first())
            .and_then(|walk| walk.nodes(&q).next())
            .or_else(|| self.layout.points.first().copied());
        let Some(node) = node else {
            return Ok(None);
        };
        let node = QNodeId(node);
        let xy = self.point_xy(node, work)?;
        if axes == [CoordinateAxes::XY; 2] {
            return Ok(Some((xy, xy)));
        }
        let donors = self
            .donors(&[node], work)?
            .pop()
            .expect("one requested site");
        let rows = axes
            .into_iter()
            .enumerate()
            .map(|(row, axes)| Self::requests(&donors, axes, Some(row), work))
            .collect::<Result<Vec<_>>>()?;
        let ordinates = resolve_request_rows(&rows, self.source, metric, work)?;
        let [first, second] = ordinates.as_slice() else {
            unreachable!("two source requests resolve two field rows");
        };
        let points = [first, second].map(|values| {
            Point::new_raw_axes(
                xy.x,
                xy.y,
                ZOrdinate(values.z.value()),
                MOrdinate(values.m.value()),
            )
        });
        Ok(Some(points.into()))
    }

    pub(super) fn point_xy(&self, node: QNodeId, work: &mut impl Work) -> Result<Point> {
        self.point_xy_with_source(node, work)
            .map(|(native, ..)| native)
    }

    /// Round the node's first bank and lend the exact source and pole role
    /// that determined that image. Callers comparing the two need not look
    /// up the physical node or choose a coordinate bank again.
    pub(super) fn point_xy_with_source(
        &self,
        node: QNodeId,
        work: &mut impl Work,
    ) -> Result<(Point, &super::ExactChartPoint, bool)> {
        let q = &self.source.q;
        let point = &q.first_node_bank(node).point;
        let pole = q.physical_node(node).pole.is_some();
        let frame = self.source.sources.frame;
        let x = if pole {
            0.0
        } else {
            super::ring_roles::round_canonical_longitude_with_work(frame, &point.x, work)?
        };
        let native = Point::new_raw_xy(x, point.y.round_with_work(work)?);
        Ok((native, point, pole))
    }

    /// Original root parameters for precisely the requested physical nodes,
    /// including pole-only incidences and authored records without an atom.
    pub(super) fn donors(
        &self,
        nodes: &[QNodeId],
        work: &mut impl Work,
    ) -> Result<Vec<Vec<ChartDonor>>> {
        let q = &self.source.q;
        let sources = &self.source.sources;
        let mut indices = vec![None; q.nodes.len()];
        let mut result = std::iter::repeat_with(Vec::new)
            .take(nodes.len())
            .collect::<Vec<_>>();
        for (index, node) in nodes.iter().enumerate() {
            #[expect(
                clippy::indexing_slicing,
                reason = "requests name physical nodes in the original quotient"
            )]
            let receiver = &mut indices[node.0 as usize];
            *receiver = Some(index);
        }
        #[expect(
            clippy::indexing_slicing,
            reason = "source incidences use the quotient's admitted physical node IDs"
        )]
        let receiver = |node: QNodeId| indices[node.0 as usize];
        let mut add = |node: QNodeId,
                       root: u32,
                       row: usize,
                       parameter: &ExactRational,
                       work: &mut _|
         -> Result<()> {
            if let Some(index) = receiver(node) {
                let parameter = parameter.try_clone_with_work(work)?;
                #[expect(
                    clippy::indexing_slicing,
                    reason = "receiver positions address rows allocated in request order"
                )]
                let row_donors = &mut result[index];
                row_donors.push(ChartDonor {
                    root,
                    row,
                    parameter,
                });
            }
            Ok(())
        };
        for span in &q.spans {
            work.charge_into_error(1)?;
            if span.nodes.iter().all(|node| receiver(*node).is_none()) {
                continue;
            }
            for owner in &span.owners {
                let root = sources.grid_donor_edge(owner.source_edge).0;
                let range = &owner.source_range;
                let parameters = if owner.reversed {
                    [&range.end, &range.start]
                } else {
                    [&range.start, &range.end]
                };
                for (node, parameter) in span.nodes.into_iter().zip(parameters) {
                    add(
                        node,
                        root,
                        sources.active_edge(owner.source_edge).row.0 as usize,
                        parameter,
                        work,
                    )?;
                }
            }
        }
        for edge in &sources.edges {
            work.charge_into_error(1)?;
            #[expect(
                clippy::indexing_slicing,
                reason = "the original source census issued these port rows"
            )]
            let ports = q.source_edge_ports[edge.id.0 as usize];
            let [a, b] = ports.map(|port| q.port(port).node);
            let range = sources.original_grid_endpoints(edge.id, work)?;
            let root = sources.grid_donor_edge(edge.id).0;
            add(a, root, edge.row.0 as usize, &range.start, work)?;
            add(b, root, edge.row.0 as usize, &range.end, work)?;
        }
        for (index, (&port, source)) in q
            .source_point_ports
            .iter()
            .zip(&sources.source_catalog.points)
            .enumerate()
        {
            work.charge_into_error(1)?;
            let root = u32::try_from(sources.edges.len().wrapping_add(index))
                .map_err(|_| ResourceError::SizeOverflow)?;
            add(
                q.port(port).node,
                root,
                source.row,
                &ExactRational::zero(),
                work,
            )?;
        }
        Ok(result)
    }

    pub(super) fn requests(
        donors: &[ChartDonor],
        axes: CoordinateAxes,
        scope: Option<usize>,
        work: &mut impl Work,
    ) -> Result<RequestRowInput> {
        let requests = donors
            .iter()
            .filter(|donor| scope.is_none_or(|row| donor.row == row))
            .map(|donor| {
                RootRequest::new_with_work(
                    RootId::from_index(donor.root),
                    donor.parameter.try_clone_with_work(work)?,
                    work,
                )
            })
            .collect::<Result<Vec<_>>>()?;
        Ok(RequestRowInput { axes, requests })
    }
}

pub(super) struct ChartDonor {
    pub(super) root: u32,
    pub(super) row: usize,
    parameter: ExactRational,
}
