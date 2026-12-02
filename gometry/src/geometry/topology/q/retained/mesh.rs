//! Borrowed local mesh contours over the canonical native Q drawing.
//!
//! The source is routed once with transparent computational guards. Selected
//! walks and physical node/curve identities remain owned by that drawing;
//! local coordinates are exact projections, never another membership graph.

use super::{ExactGeographicTopology, RetainedQDrawing};
use crate::collections::HashMap;
use crate::error::{ResourceError, Result};
use crate::geographic::{GeographicFrame, ScalarGeographicView};
use crate::geometry::graph::support::{OriginalSupport, PolygonSupport, RowSupport};
use crate::geometry::graph::{
    ArealLayout, CellSelection, CellTopology, SelectedLayout, selected_layout,
};
use crate::geometry::ordinates::resolve_request_rows;
use crate::geometry::topology::q::ring_roles::round_canonical_longitude_with_work;
use crate::geometry::topology::q::{GlobalFaceId, QPortId, SourceRowId};
use crate::geometry::{
    ChartMetric, CoordinateAxes, ExactDyadic, ExactRational, ExpansionBudget, GeometryErrorKind,
    MOrdinate, Point, Shape, SourceArcContext, ZOrdinate,
};
use crate::work::Unmetered;

mod conversion;
pub(crate) use conversion::SelectedChartCut;
mod distance;
mod preparation;
mod scaffold;
mod span_site;
pub(super) use scaffold::MeshScaffold;

/// One selected Chart source, its native incidence and subdivision contours.
pub(crate) struct SelectedChartComplex {
    topology: ExactGeographicTopology,
    drawing: RetainedQDrawing,
    rows: RowSupport,
    polygons: Option<PolygonSupport>,
    scaffold: MeshScaffold,
    labels: Vec<usize>,
    layout: SelectedLayout,
}

impl SelectedChartComplex {
    /// Build one canonical native source with transparent mesh chart cuts.
    pub(crate) fn build(shape: &Shape, frame: GeographicFrame) -> Result<Self> {
        Self::build_rows(std::slice::from_ref(shape), frame)
    }

    /// Route native rows without preparing unrequested original-member products.
    pub(in crate::geometry) fn build_rows(
        shapes: &[Shape],
        frame: GeographicFrame,
    ) -> Result<Self> {
        Self::build_rows_with_support::<false>(shapes, frame, None)
    }

    /// Construct one original source and its member projection in the same pass.
    #[cfg(test)]
    pub(in crate::geometry) fn build_original(
        shape: &Shape,
        frame: GeographicFrame,
    ) -> Result<Self> {
        Self::build_original_rows(std::slice::from_ref(shape), frame)
    }

    /// Original-source factory entry retaining members alongside feature rows.
    pub(in crate::geometry) fn build_original_rows(
        shapes: &[Shape],
        frame: GeographicFrame,
    ) -> Result<Self> {
        Self::build_rows_with_support::<true>(shapes, frame, None)
    }

    /// Admit original rows and stored interfaces before deriving a drawing.
    pub(in crate::geometry) fn build_coverage_rows(
        shapes: &[Shape],
        frame: GeographicFrame,
        operation: &'static str,
    ) -> Result<Self> {
        Self::build_rows_with_support::<true>(shapes, frame, Some(operation))
    }

    fn build_rows_with_support<const MEMBERS: bool>(
        shapes: &[Shape],
        frame: GeographicFrame,
        coverage: Option<&'static str>,
    ) -> Result<Self> {
        let views = shapes
            .iter()
            .map(|shape| {
                ScalarGeographicView::try_new(frame, shape)
                    .map_err(|error| GeometryErrorKind::message(error.to_string()))
            })
            .collect::<Result<Vec<_>>>()?;
        let topology = ExactGeographicTopology::from_views(frame, views.into_iter())?;
        if let Some(operation) = coverage {
            let issues = topology.row_validity_issues(shapes)?;
            if issues.iter().any(Option::is_some)
                || topology
                    .coverage_invalid_source_edges(&issues, &mut Unmetered)?
                    .into_iter()
                    .any(|invalid| invalid)
            {
                return Err(GeometryErrorKind::InvalidCoverage { operation }.into());
            }
        }
        let mut scaffold = MeshScaffold::default();
        let drawing = RetainedQDrawing::build_impl(
            &topology,
            "triangulate",
            &mut Unmetered,
            Some(&mut scaffold),
        )?;
        let (rows, polygons) = if MEMBERS {
            let OriginalSupport { rows, polygons } =
                drawing.original_support(&topology, &mut Unmetered)?;
            (rows, Some(polygons))
        } else {
            (drawing.row_support(&topology, &mut Unmetered)?, None)
        };
        if let Some(operation) = coverage
            && rows.faces.iter().any(|&face| rows.sets.count(face) > 1)
        {
            return Err(GeometryErrorKind::InvalidCoverage { operation }.into());
        }
        let labels = scaffold.labels(&drawing)?;
        let faces = labels
            .iter()
            .enumerate()
            .map(|(face, &patch)| {
                rows.any_face(u32::try_from(face).expect("admitted Q face"))
                    .then_some(patch)
            })
            .collect();
        let layout = selected_layout(&drawing, &CellSelection {
            faces,
            spans: vec![false; drawing.span_count()],
            nodes: vec![false; drawing.node_count()],
        });
        Ok(Self {
            topology,
            drawing,
            rows,
            polygons,
            scaffold,
            labels,
            layout,
        })
    }

    pub(crate) const fn frame(&self) -> GeographicFrame {
        self.topology.sources.frame
    }

    /// Borrow area and closed-support queries from this same native construction.
    ///
    /// The query owns only derived indexes; its incidence, selection and source
    /// frame remain attached to this complex for the query's lifetime.
    pub(crate) fn area_query(&self) -> Result<crate::geometry::NativeChartQuery<'_>> {
        crate::geometry::NativeChartQuery::borrow(&self.topology, &self.drawing, &self.rows)
    }

    /// Size of the original complex's canonical node namespace.
    #[expect(
        clippy::same_name_method,
        reason = "crate consumers need the count without the geometry-private CellTopology trait"
    )]
    pub(crate) fn node_count(&self) -> usize {
        CellTopology::node_count(self)
    }

    /// Encoded geometry only; original record selection belongs to the resolver.
    pub(crate) fn node(&self, node: u32) -> Point {
        self.drawing.node_point(node)
    }

    /// Native coordinate handedness relative to physical left interiors.
    pub(crate) const fn native_left_is_physical_left(&self) -> bool {
        let orientation = self.frame().orientation();
        orientation.longitude_east() == orientation.latitude_north()
    }

    /// Resolve canonical node records through the existing original-root owner.
    ///
    /// Node order and duplicates survive. Guard-only sites have no invented
    /// original contributor; the shared resolver retains conservative axes.
    pub(crate) fn resolve_sites<M: ChartMetric>(
        &self,
        nodes: &[u32],
        axes: CoordinateAxes,
        context: &SourceArcContext<'_, '_, M>,
    ) -> Result<Vec<Point>> {
        if axes == CoordinateAxes::XY {
            return Ok(nodes.iter().map(|&node| self.node(node)).collect());
        }
        let sites = nodes
            .iter()
            .map(|&node| (node, axes, None))
            .collect::<Vec<_>>();
        let requests = self
            .drawing
            .source_requests(&self.topology, &sites, &mut Unmetered)?;
        let values = resolve_request_rows(
            &requests,
            &self.topology,
            context.metric_access(),
            &mut Unmetered,
        )?;
        Ok(nodes
            .iter()
            .zip(values)
            .map(|(&node, value)| {
                let point = self.node(node);
                Point::new_raw_axes(
                    point.x,
                    point.y,
                    ZOrdinate(value.z_value()),
                    MOrdinate(value.m_value()),
                )
            })
            .collect())
    }

    /// True source constraints, independent of artificial patch interfaces.
    pub(crate) fn is_constraint(&self, dart: u32) -> bool {
        self.rows.any_face(self.drawing.left_face(dart))
            != self.rows.any_face(self.drawing.left_face(dart ^ 1))
    }

    /// Lend a complete pre-scaffold source span when two directed selected
    /// boundary pieces cover it exactly and still have its outside endpoints.
    pub(crate) fn mesh_unsplit_span(
        &self,
        [incoming, outgoing]: [u32; 2],
    ) -> Result<Option<usize>> {
        use crate::geometry::topology::q::ring_roles::exact_canonical_longitude_with_work;

        let section = |dart: u32| {
            let span = self.drawing.dart(dart).span.0 as usize;
            let mut uses = self
                .drawing
                .span_atoms(span)
                .iter()
                .flat_map(|&(atom, alias)| {
                    self.drawing
                        .original_uses(atom)
                        .map(move |input| (input, alias))
                });
            let (input, alias) = uses.next()?;
            if uses.next().is_some() {
                return None;
            }
            let source = self
                .drawing
                .source_inputs
                .get(input.input)
                .expect("original atom use names an admitted source input");
            let reverse = input.reversed ^ alias ^ (dart & 1 != 0);
            Some((source.span as usize, reverse, &source.interval))
        };
        let (Some((first, rev, a)), Some((second, next_rev, b))) =
            (section(incoming), section(outgoing))
        else {
            return Ok(None);
        };
        if first != second || rev != next_rev {
            return Ok(None);
        }
        let (low, high) = if rev { (b, a) } else { (a, b) };
        if !low.start.is_zero()
            || !high.end.is_one()
            || !low.end.try_cmp(&high.start)?.is_eq()
            || low.end.is_zero()
            || low.end.is_one()
        {
            return Ok(None);
        }
        // The uncut endpoints must still be exactly writable. Verify against
        // the actual outside ports, allowing only exact whole-period shifts.
        let original = self.topology.q.span_at(first);
        let [incoming_dart, outgoing_dart] =
            [incoming, outgoing].map(|dart| self.drawing.dart(dart));
        if incoming_dart.to_node != outgoing_dart.from_node
            || !self.is_constraint(incoming)
            || !self.is_constraint(outgoing)
        {
            return Ok(None);
        }
        if [
            incoming_dart.from_node,
            incoming_dart.to_node,
            outgoing_dart.to_node,
        ]
        .into_iter()
        .any(|node| self.drawing.cells.physical_node(node).pole.is_some())
        {
            return Ok(None);
        }
        let ends = [incoming_dart.from_port, outgoing_dart.to_port];
        let canonical = |x| exact_canonical_longitude_with_work(self.frame(), x, &mut Unmetered);
        let mut original_ports = original.ports;
        if rev {
            original_ports.reverse();
        }
        for (original_port, end) in original_ports.into_iter().zip(ends) {
            let point = &self.topology.q.port(original_port).point;
            let actual = &self.drawing.cells.port(end).point;
            if !point.y.try_cmp(&actual.y)?.is_eq()
                || !canonical(&point.x)?
                    .try_cmp(&canonical(&actual.x)?)?
                    .is_eq()
            {
                return Ok(None);
            }
        }
        Ok(Some(first))
    }

    pub(crate) fn region_patches(&self) -> impl Iterator<Item = Result<ChartRegionPatch<'_>>> {
        (0..8).map(|patch| ChartRegionPatch::build(self, patch))
    }

    pub(crate) fn subdivision_residual<M: ChartMetric>(
        &self,
        mut layout: SelectedLayout,
        axes: CoordinateAxes,
        context: &SourceArcContext<'_, '_, M>,
    ) -> Result<Shape> {
        layout.areal = ArealLayout::Empty;
        self.drawing.emit_layout(
            &self.topology,
            layout,
            axes,
            false,
            Some(0),
            context.metric_access(),
            &mut Unmetered,
        )
    }

    /// Admit the actual written partition and count unique generated cells.
    #[expect(
        clippy::indexing_slicing,
        reason = "all node, port and edge IDs come from this admitted original-and-output quotient"
    )]
    pub(crate) fn admit_chart_subdivision(
        &self,
        source: &Shape,
        drawing: &[Shape],
        face_count: usize,
        drop_collapsed: bool,
        budget: &mut ExpansionBudget,
    ) -> Result<()> {
        let frame = self.frame();
        let parts = std::iter::once(source).chain(drawing).collect::<Vec<_>>();
        let views = parts
            .iter()
            .map(|&shape| ScalarGeographicView::previously_admitted(frame, shape));
        let result = ExactGeographicTopology::from_views_as_set(frame, views)?;
        let refusal = || GeometryErrorKind::unrepresentable_output("subdivide");
        let issues = result.row_validity_issues(&parts)?;
        if issues.iter().skip(1).take(face_count).any(Option::is_some) {
            return Err(refusal());
        }
        let q = &result.q;
        let support = q.support()?;
        let original = SourceRowId(0);
        let occupied = |face| support.face_rows.contains(face, original);
        for (face, &count) in support.face_rows.face_counts.iter().enumerate() {
            let face = GlobalFaceId(u32::try_from(face).map_err(|_| ResourceError::SizeOverflow)?);
            if count != if occupied(face) { 2 } else { 0 } {
                return Err(refusal());
            }
        }
        if !drop_collapsed {
            // The two areal closures now agree. Check the residual cells on
            // this same arrangement; endpoint parity is irrelevant to closed
            // support, including when a residual line is split into parts.
            let mut incident = vec![false; q.nodes.len()];
            let membership = |rows: &[SourceRowId]| {
                [
                    rows.first() == Some(&original),
                    rows.last().is_some_and(|&row| row != original),
                ]
            };
            for (index, (span, faces)) in q.spans.iter().zip(&q.span_global_faces).enumerate() {
                if span.nodes[0] == span.nodes[1] {
                    continue;
                }
                let covered = if faces.is_some_and(|faces| faces.into_iter().any(occupied)) {
                    true
                } else {
                    let [a, b] = membership(q.span_line_rows.row(index).unwrap_or_default());
                    let [c, d] =
                        membership(support.span_collapsed_rows.row(index).unwrap_or_default());
                    if (a || c) != (b || d) {
                        return Err(refusal());
                    }
                    a || c
                };
                if covered {
                    for node in span.nodes {
                        incident[node.0 as usize] = true;
                    }
                }
            }
            for (index, (covered, host)) in
                incident.into_iter().zip(&q.source_node_faces).enumerate()
            {
                if !covered && !host.is_some_and(occupied) {
                    let [a, b] = membership(support.node_point_rows.row(index).unwrap_or_default());
                    if a != b {
                        return Err(refusal());
                    }
                }
            }
        }
        let mut sites = vec![[false; 2]; result.q.nodes.len()];
        let mut constructed = 0_usize;
        for (edge, ports) in result.sources.edges.iter().zip(&result.q.source_edge_ports) {
            for &port in ports {
                sites[result.q.port(port).node.0 as usize][usize::from(edge.row.0 != 0)] = true;
            }
        }
        for (point, &port) in result
            .sources
            .source_catalog
            .points
            .iter()
            .zip(&result.q.source_point_ports)
        {
            sites[result.q.port(port).node.0 as usize][usize::from(point.row != 0)] = true;
        }
        let mut credits = std::collections::BTreeSet::new();
        for span in &result.q.spans {
            if !span
                .owners
                .iter()
                .any(|owner| result.sources.active_edge(owner.source_edge).row.0 != 0)
            {
                continue;
            }
            constructed = constructed.wrapping_add(1);
            for owner in &span.owners {
                let edge = owner.source_edge.0 as usize;
                let source = &result.sources.edges[edge];
                if source.row.0 != 0 {
                    continue;
                }
                let nodes = result.q.source_edge_ports[edge].map(|port| result.q.port(port).node.0);
                let longitude = source.retained_longitude();
                // Physical endpoints alone do not distinguish opposite
                // half-turns or departures at different pole gauges.
                let [a, b] = *longitude.endpoints();
                let [start, end] = nodes;
                let bits = |x: f64| if x == 0.0 { 0 } else { x.to_bits() };
                let ends = [(start, bits(a.get())), (end, bits(b.get()))];
                let turns = longitude.periods();
                credits.insert((ends, turns).min(([ends[1], ends[0]], turns.wrapping_neg())));
            }
        }
        let generated = sites
            .into_iter()
            .filter(|&[source, written]| written && !source)
            .count();
        budget.add(
            generated
                .checked_add(constructed.saturating_sub(credits.len()))
                .ok_or(ResourceError::SizeOverflow)?,
        )?;
        Ok(())
    }

    /// Re-admit the literal result of exceptional fan surgery. Both source
    /// support and individual coverage members matter: union equality alone
    /// would hide doubled faces or an unsewn interface.
    pub(crate) fn admit_retired_mesh(&self, source: &Shape, drawing: &[Shape]) -> Result<()> {
        let frame = self.frame();
        let topology = ExactGeographicTopology::from_views(
            frame,
            drawing
                .iter()
                .map(|shape| ScalarGeographicView::previously_admitted(frame, shape)),
        )?;
        let issues = topology.row_validity_issues(drawing)?;
        let refusal = || {
            GeometryErrorKind::triangulation(
                "retired Chart mesh ports do not retain literal coverage",
            )
        };
        if issues.iter().any(Option::is_some)
            || topology
                .coverage_invalid_source_edges(&issues, &mut Unmetered)?
                .into_iter()
                .any(|invalid| invalid)
        {
            return Err(refusal());
        }
        drop(topology);
        let union = Shape::MultiPolygon(
            crate::geometry::MultiPolygon::from_dense(
                drawing
                    .iter()
                    .map(|shape| {
                        let Shape::Polygon(polygon) = shape else {
                            unreachable!("Chart mesh output consists of polygon faces");
                        };
                        polygon.clone()
                    })
                    .collect(),
            )
            .ok_or_else(refusal)?,
        );
        let pair = ExactGeographicTopology::from_views(
            frame,
            [source, &union]
                .into_iter()
                .map(|shape| ScalarGeographicView::previously_admitted(frame, shape)),
        )?;
        if !pair.relate_pair()?.is_equal_topo() {
            return Err(refusal());
        }
        Ok(())
    }

    /// Publish an exact native port in the canonical longitude spelling.
    pub(crate) fn native_record(&self, point: &[ExactDyadic; 2]) -> Result<Point> {
        let x = round_canonical_longitude_with_work(
            self.frame(),
            &ExactRational::from_dyadic(point[0].clone()),
            &mut Unmetered,
        )?;
        Ok(Point::new_raw_xy(
            x,
            ExactRational::from_dyadic(point[1].clone()).round()?,
        ))
    }

    /// Encode a centroid in the supplied continuous native bank.
    ///
    /// This constructs geometry, not an original source record. The mesh must
    /// admit the encoded position against its old footprint before mutation.
    pub(crate) fn native_centroid(
        &self,
        corners: &[[ExactDyadic; 2]; 3],
    ) -> Result<(Point, [ExactDyadic; 2])> {
        let mean = |a: &ExactDyadic, b: &ExactDyadic, c: &ExactDyadic| -> Result<ExactRational> {
            ExactRational::new(
                a.clone().try_add(b.clone())?.try_add(c.clone())?,
                ExactDyadic::from_f64(3.0),
            )
        };
        let [[ax, ay], [bx, by], [cx, cy]] = corners;
        self.encode_mesh_point(&[mean(ax, bx, cx)?, mean(ay, by, cy)?])
    }

    /// Construct a native site in a mesh face's continuous bank.
    ///
    /// Face banks have width at most one period and a canonically spelled
    /// anchor. Translating by one period lets the shared source encoder cover
    /// their west aliases as well. Admission consumes the returned coordinates
    /// unchanged; this method is not a mapped-candidate admission operation.
    pub(crate) fn encode_mesh_point(
        &self,
        [raw_x, raw_y]: &[ExactRational; 2],
    ) -> Result<(Point, [ExactDyadic; 2])> {
        let period = ExactRational::from_f64(self.frame().longitude().period());
        let shifted = raw_x.try_add_with_work(&period, &mut Unmetered)?;
        let (x, _, bank) = super::encode_longitude(self.frame(), &shifted, &mut Unmetered)?;
        let bank = bank.try_subtract_with_work(&period, &mut Unmetered)?;
        let y = raw_y.round()?;
        let (numerator, denominator) = bank.components();
        debug_assert_eq!(*denominator, ExactDyadic::one());
        Ok((Point::new_raw_xy(x, y), [
            numerator.clone(),
            ExactDyadic::from_f64(y),
        ]))
    }
}

/// Exact local port geometry, distinct from its physical world identity.
pub(crate) struct ChartMeshPort {
    world: u32,
    native: [ExactDyadic; 2],
    homogeneous: [ExactDyadic; 3],
}

impl ChartMeshPort {
    pub(crate) const fn world_node(&self) -> u32 {
        self.world
    }
    pub(crate) const fn native(&self) -> &[ExactDyadic; 2] {
        &self.native
    }
    pub(crate) const fn homogeneous(&self) -> &[ExactDyadic; 3] {
        &self.homogeneous
    }
}

/// A real canonical curve or a physically collapsed local pole connector.
#[derive(Clone, Copy)]
pub(crate) enum ChartMeshSide {
    Curve { ports: [u32; 2], dart: u32 },
    PoleConnector { ports: [u32; 2] },
}

impl ChartMeshSide {
    pub(crate) const fn ports(self) -> [u32; 2] {
        match self {
            Self::Curve { ports, .. } | Self::PoleConnector { ports } => ports,
        }
    }
    pub(crate) const fn world_dart(self) -> Option<u32> {
        match self {
            Self::Curve { dart, .. } => Some(dart),
            Self::PoleConnector { .. } => None,
        }
    }
}

/// One native quarter-strip/hemisphere, lending selected contours only.
pub(crate) struct ChartRegionPatch<'a> {
    complex: &'a SelectedChartComplex,
    window: [ExactDyadic; 2],
    latitude_low: ExactDyadic,
    height: ExactDyadic,
    ports: Vec<ChartMeshPort>,
    loops: Vec<(usize, Vec<ChartMeshSide>)>,
}

impl<'a> ChartRegionPatch<'a> {
    fn build(complex: &'a SelectedChartComplex, patch: usize) -> Result<Self> {
        let window = complex
            .scaffold
            .window(&complex.drawing, &complex.topology, patch)?;
        let pole = ExactDyadic::from_f64(
            complex
                .frame()
                .chart_pole_latitude(crate::geographic::ChartPole::North)
                .abs(),
        );
        let latitude_low = if patch < 4 {
            pole.clone().neg()
        } else {
            ExactDyadic::zero()
        };
        let mut result = Self {
            complex,
            window,
            latitude_low,
            height: pole,
            ports: Vec::new(),
            loops: Vec::new(),
        };
        let walks = match &complex.layout.areal {
            ArealLayout::Empty => &[][..],
            ArealLayout::Boundaries(walks) => walks.as_slice(),
            ArealLayout::Full => unreachable!("distinct mesh patch labels retain interfaces"),
        };
        let mut by_position = crate::collections::try_hash_map()?;
        for (region, walk) in walks {
            let darts = walk.darts();
            let first = *darts.first().expect("a selected walk is nonempty");
            let &label = complex
                .labels
                .get(complex.drawing.left_face(first) as usize)
                .expect("a selected walk's left face has a patch label");
            if label != patch {
                continue;
            }
            let mut sides = Vec::with_capacity(darts.len());
            for (&dart, &next) in darts
                .iter()
                .zip(darts.iter().cycle().skip(1))
                .take(darts.len())
            {
                let edge = complex.drawing.dart(dart);
                let following = complex.drawing.dart(next);
                let start = result.port(edge.from_port.0, &mut by_position)?;
                let end = result.port(edge.to_port.0, &mut by_position)?;
                sides.push(ChartMeshSide::Curve {
                    ports: [start, end],
                    dart,
                });
                let departure = result.port(following.from_port.0, &mut by_position)?;
                debug_assert_eq!(edge.to_node, following.from_node);
                if end != departure {
                    debug_assert!(
                        complex
                            .drawing
                            .cells
                            .physical_node(edge.to_node)
                            .pole
                            .is_some()
                    );
                    sides.push(ChartMeshSide::PoleConnector {
                        ports: [end, departure],
                    });
                }
            }
            result.loops.push((*region, sides));
        }
        Ok(result)
    }

    fn port(&mut self, port: u32, by_position: &mut HashMap<[ExactDyadic; 2], u32>) -> Result<u32> {
        let [mut x, y] = self.complex.drawing.graph.exact_site(port)?;
        let period = ExactDyadic::from_f64(self.complex.frame().longitude().period());
        if x.cmp(&self.window[0]).is_lt() {
            x = x.try_add(period.clone())?;
        }
        if x.cmp(&self.window[1]).is_gt() {
            x = x.try_subtract(period)?;
        }
        if x.cmp(&self.window[0]).is_lt() || x.cmp(&self.window[1]).is_gt() {
            return Err(GeometryErrorKind::triangulation(
                "selected Q port is outside its computational mesh patch",
            ));
        }
        let native = [x, y];
        let world = self.complex.drawing.port(QPortId(port)).node.0;
        if let Some(&local) = by_position.get(&native) {
            debug_assert_eq!(
                self.ports.get(local as usize).map(|port| port.world),
                Some(world)
            );
            return Ok(local);
        }
        let homogeneous = self.project(&native)?;
        let local = u32::try_from(self.ports.len()).map_err(|_| ResourceError::SizeOverflow)?;
        by_position.insert(native.clone(), local);
        self.ports.push(ChartMeshPort {
            world,
            native,
            homogeneous,
        });
        Ok(local)
    }

    fn project(&self, [x, y]: &[ExactDyadic; 2]) -> Result<[ExactDyadic; 3]> {
        let width = self.window[1]
            .clone()
            .try_subtract(self.window[0].clone())?;
        let x = x.clone().try_subtract(self.window[0].clone())?;
        let y = y.clone().try_subtract(self.latitude_low.clone())?;
        Ok([
            x.try_product(&self.height)?,
            y.try_product(&width)?,
            width.try_product(&self.height)?,
        ])
    }

    pub(crate) fn ports(&self) -> impl Iterator<Item = (u32, &ChartMeshPort)> {
        self.ports
            .iter()
            .enumerate()
            .map(|(port, value)| (u32::try_from(port).expect("admitted patch port"), value))
    }

    pub(crate) fn loops(
        &self,
    ) -> impl Iterator<Item = (usize, impl Iterator<Item = ChartMeshSide> + '_)> {
        self.loops
            .iter()
            .map(|(region, sides)| (*region, sides.iter().copied()))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::geographic::AngularFactor;
    use crate::geometry::types::{SurfaceRing, SurfaceSide};
    use crate::geometry::{CoordSeq, Polygon, Ring};

    fn degrees() -> GeographicFrame {
        let unit = AngularFactor::try_new("degree", std::f64::consts::PI / 180.0).unwrap();
        GeographicFrame::try_new(unit, unit, 0.0).unwrap()
    }

    #[test]
    fn full_zero_cut_has_complete_unconstrained_native_mesh_contours() {
        let complex =
            SelectedChartComplex::build(&Shape::Polygon(Polygon::full()), degrees()).unwrap();
        assert!(complex.topology.q.cut.is_zero());
        let mut occupied = 0;
        for patch in complex.region_patches() {
            let patch = patch.unwrap();
            assert!(patch.window[0].cmp(&patch.window[1]).is_lt());
            for (_, walk) in patch.loops() {
                occupied += 1;
                for side in walk {
                    if let Some(dart) = side.world_dart() {
                        assert!(!complex.is_constraint(dart));
                    }
                }
            }
        }
        assert!(
            occupied >= 8,
            "Full retains every quarter/hemisphere, not an empty source"
        );
    }

    #[test]
    fn native_mesh_windows_follow_an_off_phase_selected_cut() {
        let ring = Ring::try_from_closed(
            CoordSeq::try_from_points(&[
                Point::new_raw_xy(17.0, 5.0),
                Point::new_raw_xy(33.0, 5.0),
                Point::new_raw_xy(33.0, 11.0),
                Point::new_raw_xy(17.0, 11.0),
                Point::new_raw_xy(17.0, 5.0),
            ])
            .unwrap(),
        )
        .unwrap();
        let source = Shape::Polygon(Polygon::surface(
            SurfaceRing::new(ring, SurfaceSide::Left),
            Vec::new(),
        ));
        let complex = SelectedChartComplex::build(&source, degrees()).unwrap();
        let cut = &complex.topology.q.cut;
        assert!(!cut.is_zero());
        assert!(
            !cut.try_cmp(&ExactRational::from_f64(180.0))
                .unwrap()
                .is_eq()
        );
        assert!(
            !cut.try_cmp(&ExactRational::from_f64(-180.0))
                .unwrap()
                .is_eq()
        );
        let mut patches = complex.region_patches().map(|patch| patch.unwrap());
        let first = patches.next().unwrap();
        assert_eq!(first.window[0], ExactDyadic::from_f64(cut.round().unwrap()));
        let mut previous = first.window[1].clone();
        for patch in patches.take(3) {
            assert_eq!(previous, patch.window[0]);
            assert!(patch.window[0].cmp(&patch.window[1]).is_lt());
            previous = patch.window[1].clone();
        }
        assert_eq!(
            previous,
            first.window[0]
                .clone()
                .try_add(ExactDyadic::from_f64(360.0))
                .unwrap(),
        );
    }
}
