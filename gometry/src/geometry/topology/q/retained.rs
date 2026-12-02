//! Native-site encoding for retained geographic chart publication.
//!
//! The original proper Q atom inventory is routed once. Native longitudes are
//! encoded before exact period lifts; neither lifted floating coordinates nor
//! selected output chords become a second geometry authority.

use std::collections::BTreeMap;

use super::model::port_record;
use super::{
    ChartPole, ChartSpan, ChartSpanId, CutChart, ExactChartPoint, ExactGeographicTopology,
    ExactRational, ExactSourceRange, GlobalFaceStructure, QNode, QNodeId, QPort, QPortId,
    QuotientFaces, Result, global_face_structure,
};
use crate::collections::csr::{CsrBuilder, CsrRows};
use crate::geometry::XY;
use crate::geometry::embedding_completion::rounding::{LongitudeLift, RoundedGraph, RoundedUse};
use crate::geometry::graph::row_sets::{RowSet, RowSetBuilder};
use crate::geometry::graph::support::{
    OccupancyRuns, OriginalSupport, PolygonSupportBuilder, RingCellBuilder, RowSupport,
    include_cell_row,
};
use crate::geometry::graph::{
    CellTopology, FaceDual, RingWindings, WindingDeltaBuilder, forward_dart,
};
use crate::geometry::topology::q::ring_roles::round_canonical_longitude_with_work;
use crate::work::Work;

mod bindings;
mod emission;
pub(super) use emission::{append_selected_parts, assemble};
mod encoding;
pub(in crate::geometry::topology) use emission::QRecipient;
mod linework;
mod mesh;
mod realization;
mod repair;
mod scores;
pub(crate) use mesh::{SelectedChartComplex, SelectedChartCut};
mod sources;
pub(in crate::geometry::topology) use bindings::RetainedQSourceBinding;

/// The canonical native-site drawing, indexed back to original Q ports/spans.
pub(in crate::geometry::topology) struct RetainedQDrawing {
    pub(in crate::geometry::topology) graph: RoundedGraph,
    /// Rotation and global faces of these encoded sites, including quotient aliases.
    pub(in crate::geometry::topology) cells: QuotientFaces,
    pub(in crate::geometry::topology) faces: GlobalFaceStructure,
    /// Alias atom uses grouped by canonical quotient span.
    span_atoms: CsrRows<(usize, bool)>,
    /// Source prefix of router inputs, with original atomic interval identity.
    source_inputs: Vec<SourceInput>,
}

/// Geometric columns borrowed from one properly noded quotient.
///
/// Original and derived owners store these columns differently. Their port and
/// span identities stay in the supplying owner's namespace; encoding needs no
/// original catalog, occupancy or global-face storage.
struct QDrawingInput<'a> {
    cut: &'a ExactRational,
    ports: &'a [QPort],
    spans: &'a [ChartSpan],
    selection: Option<&'a [bool]>,
    port_latitudes: Option<&'a [Option<f64>]>,
    port_longitudes: Option<&'a [Option<f64>]>,
    source_edge_ports: &'a [[QPortId; 2]],
    source_point_ports: &'a [QPortId],
}

/// A source atom section conditioned before native encoding.
#[derive(Clone)]
struct SourceInput {
    span: u32,
    /// Exact local interval in the original Q span, before native routing.
    interval: ExactSourceRange,
}

/// One original use of a native departure, after chart-alias orientation.
struct DirectedUse<'a> {
    /// Rounded graph atom whose alias occupies the quotient span.
    atom: usize,
    /// Original routing input; transparent walls never reach this view.
    source: &'a RoundedUse,
    /// Whether the departure runs against the original input interval.
    reversed: bool,
}

/// Operation-local areal composition on the encoded face namespace.
pub(super) struct RetainedQArea {
    pub(super) windings: RingWindings,
    pub(super) sets: RowSetBuilder,
    pub(super) faces: Vec<RowSet>,
    collapsed: Vec<bool>,
    hole_runs: Vec<Option<OccupancyRuns>>,
}

#[cfg(test)]
impl RetainedQArea {
    /// Whether an original source row occupies an admitted retained face.
    pub(super) fn contains(&self, face: super::GlobalFaceId, row: super::SourceRowId) -> bool {
        self.sets
            .contains(self.faces[face.0 as usize], row.0 as usize)
    }
}

impl CellTopology for RetainedQDrawing {
    fn node_count(&self) -> usize {
        self.cells.nodes.len()
    }

    fn span_count(&self) -> usize {
        self.cells.darts.len() / 2
    }

    fn face_count(&self) -> usize {
        self.faces.count
    }

    fn span_nodes(&self, span: usize) -> [u32; 2] {
        self.cells.rotation().span_nodes(span)
    }

    fn left_face(&self, dart: u32) -> u32 {
        self.faces
            .sewn_face(self.cells.dart_local_face(super::QDartId(dart)))
            .0
    }

    fn successor(&self, dart: u32) -> u32 {
        self.cells.rotation().left_successor(super::QDartId(dart)).0
    }

    fn incident_darts(&self, node: u32) -> impl Iterator<Item = u32> + '_ {
        self.cells.node_fan(node as usize).iter().map(|dart| dart.0)
    }

    fn isolated_hosts(&self) -> impl Iterator<Item = (u32, u32)> + '_ {
        self.cells.isolated_node_hosts(&self.faces)
    }
}

#[derive(Clone, Copy, Eq, Ord, PartialEq, PartialOrd)]
enum SiteKey {
    Pole(bool),
    Point(u64, u64),
}

/// Recover the encoded port image of an original chart's admitted port.
fn rounded_port_image(graph: &RoundedGraph, original: QPortId) -> QPortId {
    QPortId(graph.node_image(original.0))
}

/// Exact comparison point of an original or newly inserted chart port.
#[expect(
    clippy::indexing_slicing,
    reason = "retained chart-port IDs index the exact position table that issued them"
)]
const fn exact_port(exact: &[ExactChartPoint], port: QPortId) -> &ExactChartPoint {
    &exact[port.0 as usize]
}

impl RetainedQDrawing {
    /// Longitude at this drawing's chart cut, rounded in native angular units.
    ///
    /// The cut bounds a computational chart; it is not a selected boundary.
    pub(in crate::geometry::topology) fn chart_cut_longitude(&self) -> Result<f64> {
        self.cells.cut.round()
    }

    /// Actual encoded site of the first port of a physical quotient node.
    /// The node namespace belongs to this drawing, not its original source roots.
    pub(in crate::geometry::topology) fn node_point(&self, node: u32) -> crate::geometry::Point {
        let port = self.cells.first_node_port(QNodeId(node));
        self.encoded_site(port).point()
    }

    /// Whether any port of this physical node is a native cut, codec seam or pole.
    /// `frame` is the frame of the source construction that owns this drawing.
    pub(in crate::geometry::topology) fn node_is_chart_cut(
        &self,
        node: u32,
        frame: crate::geographic::GeographicFrame,
    ) -> bool {
        let node = self.cells.physical_node(QNodeId(node));
        let native_seam = -frame.longitude().half_period();
        node.pole.is_some()
            || self
                .cells
                .node_port_ids(node.id)
                .expect("admitted Q node membership")
                .iter()
                .any(|&port| {
                    self.port(port).cut
                        || crate::geometry::same_topological_coordinate(
                            self.encoded_site(port).x,
                            native_seam,
                        )
                })
    }

    /// Actual directed curve use in this drawing's paired-dart namespace.
    pub(in crate::geometry::topology) fn dart(&self, dart: u32) -> &super::QDart {
        self.cells.dart(super::QDartId(dart))
    }

    /// Exact chart bank of an already encoded native site.
    pub(in crate::geometry::topology) fn port(&self, port: QPortId) -> &QPort {
        self.cells.port(port)
    }

    /// Unlifted XY written for this drawing's encoded port, not the exact
    /// lifted chart bank used for comparison.
    pub(in crate::geometry::topology) fn encoded_site(&self, port: QPortId) -> XY {
        self.graph.site_xy(port.0)
    }

    /// Actual physical images of the two original endpoint records.
    pub(in crate::geometry::topology) fn source_edge_nodes(
        &self,
        edge: super::SourceEdgeId,
    ) -> [QNodeId; 2] {
        self.cells
            .source_edge_endpoints(edge)
            .map(|port| self.cells.port(port).node)
    }

    /// Charge only native growth beyond the already charged source construction.
    ///
    /// The caller continues the source construction's operation account once
    /// before publishing recipients. Exact source nodes and their actual images
    /// are already paid; Q-cut contacts and native routing/conditioning are not.
    /// Pure structural walls do not count as generated output.
    pub(in crate::geometry::topology) fn charge_growth(
        &self,
        topology: &ExactGeographicTopology,
        budget: &mut crate::geometry::ExpansionBudget,
        work: &mut impl Work,
    ) -> Result<()> {
        let mut paid = vec![false; self.cells.nodes.len()];
        #[expect(
            clippy::indexing_slicing,
            reason = "all referenced encoded ports name nodes in this drawing's charge census"
        )]
        let mark_port = |mask: &mut [bool], port: QPortId| {
            mask[self.cells.port(port).node.0 as usize] = true;
        };
        for &port in self
            .cells
            .source_edge_ports
            .iter()
            .flatten()
            .chain(&self.cells.source_point_ports)
        {
            mark_port(&mut paid, port);
        }
        for port in &topology.q.ports {
            #[expect(
                clippy::indexing_slicing,
                reason = "original ports and node identities share one admitted Q roster"
            )]
            let key = &topology.q.node_keys[port.node.0 as usize];
            if matches!(key, super::QNodeKey::Source(_)) {
                let image = rounded_port_image(&self.graph, port.id);
                mark_port(&mut paid, image);
            }
        }
        let mut live = vec![false; self.cells.nodes.len()];
        for (atom, record) in self.graph.atoms.iter().enumerate() {
            if self.original_uses(atom).next().is_some() {
                for port in record.ends {
                    mark_port(&mut live, QPortId(port));
                }
            }
        }
        let nodes = live
            .iter()
            .zip(paid)
            .filter(|&(live, paid)| *live && !paid)
            .count();
        let spans = (0..self.cells.darts.len() / 2)
            .filter(|&span| {
                self.dart_atoms(forward_dart(span))
                    .iter()
                    .any(|&(atom, _)| self.original_uses(atom).next().is_some())
            })
            .count();
        let baseline = topology
            .sources
            .distinct_source_piece_count_with_work(work)?;
        budget.add(
            nodes
                .checked_add(spans.saturating_sub(topology.chart.atoms.len().max(baseline)))
                .ok_or(crate::error::ResourceError::SizeOverflow)?,
        )?;
        Ok(())
    }

    /// Original contributors to one directed physical span.
    ///
    /// The paired-dart namespace belongs to this drawing. Bindings retain
    /// original source intervals and conditioning sections, not an inverse
    /// parameterization of the routed span. Structural guards have no binding.
    pub(in crate::geometry::topology) fn span_bindings<'a>(
        &'a self,
        topology: &'a ExactGeographicTopology,
        dart: u32,
    ) -> impl Iterator<Item = RetainedQSourceBinding<'a>> + 'a {
        self.dart_uses(dart).flat_map(move |use_| {
            let original = topology.q.span_at(self.original_span(use_.source.input));
            original.owners.iter().map(move |owner| {
                bindings::RetainedQSourceBinding::new(
                    self,
                    owner,
                    use_.source.input,
                    use_.atom,
                    use_.reversed,
                )
            })
        })
    }

    /// Original uses carried by a single dart, in source-occurrence order.
    fn dart_uses(&self, dart: u32) -> impl Iterator<Item = DirectedUse<'_>> + '_ {
        self.dart_atoms(dart)
            .iter()
            .flat_map(move |&(atom, reversed)| {
                self.original_uses(atom).map(move |source| DirectedUse {
                    atom,
                    source,
                    reversed: source.reversed ^ reversed ^ (dart & 1 != 0),
                })
            })
    }

    /// Chart-bank atoms contributing to this admitted span in stored order.
    fn span_atoms(&self, span: usize) -> &[(usize, bool)] {
        self.span_atoms.row(span)
    }

    /// Chart-bank atoms carried by an admitted native dart.
    fn dart_atoms(&self, dart: u32) -> &[(usize, bool)] {
        self.span_atoms(self.cells.dart(super::QDartId(dart)).span.0 as usize)
    }

    /// Original source contributors, excluding transparent structural meridians.
    pub(super) fn original_uses(&self, atom: usize) -> impl Iterator<Item = &RoundedUse> + '_ {
        self.graph
            .atom_uses(self.graph.atom(atom))
            .iter()
            .filter(|source| source.input < self.source_inputs.len())
    }

    /// Original conditioned input designated by an encoded source use.
    #[expect(
        clippy::indexing_slicing,
        reason = "original_uses exposes only the admitted source section namespace"
    )]
    fn source_input(&self, input: usize) -> &SourceInput {
        &self.source_inputs[input]
    }

    /// Original Q span of an admitted source contributor, excluding structural guards.
    pub(super) fn original_span(&self, input: usize) -> usize {
        self.source_input(input).span as usize
    }

    /// Original Q span contributors of one native paired span in this drawing.
    pub(in crate::geometry::topology) fn original_spans(
        &self,
        span: usize,
    ) -> impl Iterator<Item = usize> + '_ {
        self.dart_uses(forward_dart(span))
            .map(|use_| self.original_span(use_.source.input))
    }

    /// Source atom uses in a paired native span's canonical forward direction.
    ///
    /// The span namespace belongs to the admitted input quotient, independently
    /// of source records or catalog ownership. Structural meridians have no use.
    pub(super) fn directed_original_spans(
        &self,
        span: usize,
    ) -> impl Iterator<Item = (usize, bool)> + '_ {
        self.dart_uses(forward_dart(span))
            .map(|use_| (self.original_span(use_.source.input), use_.reversed))
    }

    /// Compose genuine lower-dimensional sources against encoded area and holes.
    pub(in crate::geometry::topology) fn row_support(
        &self,
        topology: &ExactGeographicTopology,
        work: &mut impl Work,
    ) -> Result<RowSupport> {
        self.compose_original_support::<false>(topology, work)
            .map(|(rows, _)| rows)
    }

    /// Retain original-member projection before this native row union.
    pub(in crate::geometry::topology) fn original_support(
        &self,
        topology: &ExactGeographicTopology,
        work: &mut impl Work,
    ) -> Result<OriginalSupport> {
        let (rows, polygons) = if topology.sources.source_catalog.polygon_rows_are_scopes() {
            self.compose_original_support::<false>(topology, work)?
        } else {
            self.compose_original_support::<true>(topology, work)?
        };
        Ok(OriginalSupport::new(rows, polygons))
    }

    fn compose_original_support<const POLYGONS: bool>(
        &self,
        topology: &ExactGeographicTopology,
        work: &mut impl Work,
    ) -> Result<(RowSupport, Option<RowSupport>)> {
        let windings = self.ring_windings(topology, work)?;
        let rules = &topology.q.support()?.ring_rules;
        self.compose_support::<POLYGONS>(topology, windings, rules, work)
    }

    fn compose_support<const POLYGONS: bool>(
        &self,
        topology: &ExactGeographicTopology,
        windings: RingWindings,
        rules: &[super::RingFaceRule],
        work: &mut impl Work,
    ) -> Result<(RowSupport, Option<RowSupport>)> {
        let (
            RetainedQArea {
                windings,
                mut sets,
                faces,
                collapsed,
                hole_runs,
            },
            mut members,
        ) = self.area_rows_with_polygons::<POLYGONS>(topology, windings, rules, work)?;
        let sources = &topology.sources;
        let mut ring_support = RingCellBuilder::new(sources.rings.len());
        let mut lines = vec![RowSet::EMPTY; self.span_count()];
        let mut loose = vec![RowSet::EMPTY; self.node_count()];
        for (span, line) in lines.iter_mut().enumerate() {
            for use_ in self.dart_uses(forward_dart(span)) {
                for owner in &topology
                    .q
                    .span_at(self.original_span(use_.source.input))
                    .owners
                {
                    work.charge_into_error(1)?;
                    let record = sources.active_edge(owner.source_edge);
                    match record.kind {
                        super::SourceEdgeKind::Line { .. } => {
                            *line = sets.set(*line, record.row.0 as usize, true);
                        },
                        super::SourceEdgeKind::Ring { ring, .. } => {
                            ring_support.record_span(ring.0 as usize, span, self.span_nodes(span));
                        },
                    }
                }
            }
        }
        for (atom_id, atom) in self.graph.atoms.iter().enumerate() {
            let [start, end] = atom.ends.map(|site| self.cells.port(QPortId(site)).node);
            let pole_point = start == end && self.cells.physical_node(start).pole.is_some();
            if atom.ends[0] != atom.ends[1] && !pole_point {
                continue;
            }
            let node = start.0 as usize;
            for source in self.original_uses(atom_id) {
                for owner in &topology.q.span_at(self.original_span(source.input)).owners {
                    work.charge_into_error(1)?;
                    let record = sources.active_edge(owner.source_edge);
                    match record.kind {
                        super::SourceEdgeKind::Line { .. } => {
                            include_cell_row(&mut sets, &mut loose, node, record.row.0 as usize);
                        },
                        super::SourceEdgeKind::Ring { ring, .. } => {
                            ring_support.record_node(ring.0 as usize, start.0);
                        },
                    }
                }
            }
        }
        // Original endpoints also cover zero-length carriers that had no atom.
        for edge in &sources.edges {
            for port in self.cells.source_edge_endpoints(edge.id) {
                work.charge_into_error(1)?;
                let node = self.cells.port(port).node.0;
                match edge.kind {
                    super::SourceEdgeKind::Line { .. } => {
                        include_cell_row(&mut sets, &mut loose, node as usize, edge.row.0 as usize);
                    },
                    super::SourceEdgeKind::Ring { ring, .. } => {
                        ring_support.record_node(ring.0 as usize, node);
                    },
                }
            }
        }
        for (source, &port) in self.cells.source_point_ports.iter().enumerate() {
            let node = self.cells.port(port).node.0 as usize;
            let row = sources.source_catalog.admitted_point_record(source).row;
            include_cell_row(&mut sets, &mut loose, node, row);
        }
        let ring_support = ring_support.finish();
        let mut hole_nodes = Vec::new();
        let mut hole_spans = Vec::new();
        for (ring, (((record, support), rule), &collapsed)) in sources
            .rings
            .iter()
            .zip(ring_support.iter())
            .zip(rules)
            .zip(&collapsed)
            .enumerate()
        {
            let polygon = record.polygon.0 as usize;
            #[expect(
                clippy::indexing_slicing,
                reason = "the original ring's member ID addresses its hole-run column"
            )]
            let collapsed_shell = hole_runs[polygon].is_some();
            if !record.hole || !collapsed_shell {
                continue;
            }
            for &span in &support.spans {
                let [left, right] = self.span_faces(span);
                if rule.contains(windings.value(ring, left))
                    != rule.contains(windings.value(ring, right))
                {
                    hole_nodes.extend(self.span_nodes(span).map(|node| (polygon, node)));
                }
            }
            if collapsed {
                hole_spans.extend(support.spans.iter().map(|&span| (polygon, span)));
                hole_nodes.extend(support.nodes.iter().map(|&node| (polygon, node)));
            }
        }
        hole_nodes.sort_unstable();
        hole_nodes.dedup();
        hole_spans.sort_unstable();
        hole_spans.dedup();
        let mut residual = vec![RowSet::EMPTY; self.span_count()];
        for (polygon, (record, holes)) in sources.polygons.iter().zip(&hole_runs).enumerate() {
            let Some(holes) = holes else {
                continue;
            };
            let shell = record.rings.start;
            let hole_face = |face| holes.contains(windings.position(face));
            let support = ring_support.ring(shell);
            for &span in &support.spans {
                let dart = forward_dart(span);
                if !hole_face(self.left_face(dart))
                    && !hole_face(self.left_face(dart ^ 1))
                    && hole_spans.binary_search(&(polygon, span)).is_err()
                {
                    include_cell_row(&mut sets, &mut residual, span, record.row.0 as usize);
                    if let Some(members) = &mut members {
                        members.residual_span(polygon, span);
                    }
                }
            }
            for &node in &support.nodes {
                let anchor = self
                    .incident_darts(node)
                    .next()
                    .map(|dart| self.left_face(dart))
                    .or_else(|| {
                        self.faces
                            .source_node_host(QNodeId(node))
                            .map(|face| face.0)
                    });
                if !anchor.is_some_and(hole_face)
                    && hole_nodes.binary_search(&(polygon, node)).is_err()
                {
                    include_cell_row(&mut sets, &mut loose, node as usize, record.row.0 as usize);
                    if let Some(members) = &mut members {
                        members.residual_node(polygon, node);
                    }
                }
            }
        }
        drop((hole_nodes, hole_spans, hole_runs, windings, ring_support));
        let boundary = super::build_node_line_boundary_rows(sources, &self.cells)?;
        let line_boundaries = (0..self.node_count()).flat_map(|node| {
            boundary.row(node).into_iter().flatten().map(move |row| {
                (
                    u32::try_from(node).expect("admitted Q node"),
                    row.0 as usize,
                )
            })
        });
        let rows =
            RowSupport::from_parts(self, sets, faces, lines, residual, loose, line_boundaries);
        Ok((rows, members.map(|members| members.finish(self))))
    }

    /// Compose admitted original regions over the canonical encoded faces.
    #[cfg(test)]
    pub(super) fn area_rows(
        &self,
        topology: &ExactGeographicTopology,
        work: &mut impl Work,
    ) -> Result<RetainedQArea> {
        self.area_rows_with_polygons::<false>(
            topology,
            self.ring_windings(topology, work)?,
            &topology.q.support()?.ring_rules,
            work,
        )
        .map(|(area, _)| area)
    }

    fn area_rows_with_polygons<const POLYGONS: bool>(
        &self,
        topology: &ExactGeographicTopology,
        windings: RingWindings,
        rules: &[super::RingFaceRule],
        work: &mut impl Work,
    ) -> Result<(RetainedQArea, Option<PolygonSupportBuilder>)> {
        let collapsed = topology
            .sources
            .rings
            .iter()
            .zip(rules)
            .map(|(ring, rule)| match rule {
                super::RingFaceRule::Collapsed => true,
                super::RingFaceRule::Planar => !ring.has_areal_winding(),
                super::RingFaceRule::Level { .. } | super::RingFaceRule::Repair { .. } => false,
            })
            .collect::<Vec<_>>();
        let initial = windings.seed_values().collect::<Vec<_>>();
        let sources = &topology.sources;
        let mut state = super::FaceOccupancyState::new(
            sources,
            &initial,
            super::RegionRules::admitted(rules.to_vec()),
        )?;
        let mut members = if POLYGONS {
            Some(PolygonSupportBuilder::new(
                self,
                sources.polygons.len(),
                |polygon| state.polygon_occupied(polygon),
            )?)
        } else {
            None
        };
        let mut hole_runs = sources
            .polygons
            .iter()
            .enumerate()
            .map(|(polygon, source)| {
                if source.rings.is_empty() {
                    return None;
                }
                #[expect(
                    clippy::indexing_slicing,
                    reason = "a nonempty source polygon starts with its admitted shell ring"
                )]
                let shell_collapsed = collapsed[source.rings.start];
                shell_collapsed.then(|| OccupancyRuns::new(state.polygon_hole_count(polygon) != 0))
            })
            .collect::<Vec<_>>();
        let events = windings.events();
        let mut next = 0_usize;
        let mut sets = RowSetBuilder::new(sources.row_count)?;
        let mut root = sets.initial_rows(|row| state.row_polygon_count(row) != 0);
        let mut faces = vec![RowSet::EMPTY; self.face_count()];
        let mut changed = Vec::new();
        let mut changed_polygons = Vec::new();
        for (position, &face) in windings.faces().iter().enumerate() {
            work.charge_into_error(1)?;
            changed.clear();
            changed_polygons.clear();
            while let Some(&(_, ring, value)) = events.get(next).filter(|event| event.0 == position)
            {
                work.charge_into_error(1)?;
                let delta = value.wrapping_sub(state.ring_winding(ring));
                let ring = super::SourceRingId(u32::try_from(ring).expect("admitted source ring"));
                state.apply_transition(super::RingTransition { ring, delta }, 1, sources)?;
                let polygon = sources.active_ring(ring).polygon.0 as usize;
                changed_polygons.push(polygon);
                next = next.wrapping_add(1);
            }
            changed_polygons.sort_unstable();
            changed_polygons.dedup();
            for &polygon in &changed_polygons {
                #[expect(
                    clippy::indexing_slicing,
                    reason = "changed polygons index the enrolled hole-run and original row columns"
                )]
                let (runs, row) = (&mut hole_runs[polygon], sources.polygons[polygon].row);
                if let Some(runs) = runs {
                    runs.record(position, state.polygon_hole_count(polygon) != 0);
                }
                changed.push(row.0 as usize);
            }
            changed.sort_unstable();
            changed.dedup();
            root = sets.set_rows(root, &changed, |row| state.row_polygon_count(row) != 0);
            #[expect(
                clippy::indexing_slicing,
                reason = "retained winding events use this drawing's native face census"
            )]
            let face_root = &mut faces[face as usize];
            *face_root = root;
            if let Some(members) = &mut members {
                members.face(face, &changed_polygons, |polygon| {
                    state.polygon_occupied(polygon)
                });
            }
        }
        Ok((
            RetainedQArea {
                windings,
                sets,
                faces,
                collapsed,
                hole_runs,
            },
            members,
        ))
    }

    /// Windings of original rings on the encoded quotient's actual faces.
    ///
    /// A ring's admitted pole gauge survives encoding, but its encoded
    /// pole-only paths remove their own contribution. Thus a tiny north cap
    /// that rounds onto the pole becomes Empty, while its complement becomes
    /// Full; the old north-cut face is never replayed as a surviving region.
    fn ring_windings(
        &self,
        topology: &ExactGeographicTopology,
        work: &mut impl Work,
    ) -> Result<RingWindings> {
        let frame = topology.sources.frame;
        let mut north = topology
            .sources
            .rings
            .iter()
            .map(|ring| {
                if ring.interior.is_none()
                    && matches!(ring.summary.domain, crate::geographic::RingDomain::SeamOnly)
                {
                    0
                } else if ring.summary.bounded_pole() == Some(ChartPole::North) {
                    ring.summary.chart_turn
                } else {
                    0
                }
            })
            .collect::<Vec<_>>();
        let pole_latitude = frame.chart_pole_latitude(ChartPole::North);
        for (atom_id, atom) in self.graph.atoms.iter().enumerate() {
            if atom.ends[0] == atom.ends[1]
                || atom.ends.iter().any(|&site| {
                    !crate::geometry::same_topological_coordinate(
                        self.encoded_site(QPortId(site)).y,
                        pole_latitude,
                    )
                })
            {
                continue;
            }
            let [a, b] = atom.ends.map(|site| self.graph.exact_site(site));
            let [a, b] = [a?, b?].map(|xy| ExactRational::from_dyadic(xy[0].clone()));
            let (low, high) = if a.try_cmp_with_work(&b, work)?.is_gt() {
                (b, a)
            } else {
                (a, b)
            };
            // Cut faces use the chart-west limit, represented just below the
            // eastern alias. Include that high endpoint and exclude a low
            // endpoint so original and routed splits count the same flux.
            if !low.try_cmp_with_work(&self.cells.cut_east, work)?.is_lt()
                || !self.cells.cut_east.try_cmp_with_work(&high, work)?.is_le()
            {
                continue;
            }
            for source in self.original_uses(atom_id) {
                for owner in &topology.q.span_at(self.original_span(source.input)).owners {
                    let Some(transition) = owner.ring_transition else {
                        continue;
                    };
                    let ring = topology.sources.active_ring(transition.ring);
                    if ring.interior.is_none()
                        && matches!(ring.summary.domain, crate::geographic::RingDomain::SeamOnly)
                    {
                        continue;
                    }
                    work.charge_into_error(1)?;
                    let delta = if source.reversed {
                        transition.delta.wrapping_neg()
                    } else {
                        transition.delta
                    };
                    #[expect(
                        clippy::indexing_slicing,
                        reason = "the source transition names a ring in the admitted pole seed column"
                    )]
                    let value = &mut north[transition.ring.0 as usize];
                    *value = value.wrapping_add(delta);
                }
            }
        }
        let mut deltas = WindingDeltaBuilder::new(self.span_count());
        let mut scratch = Vec::new();
        for span in 0..self.span_count() {
            scratch.clear();
            for use_ in self.dart_uses(forward_dart(span)) {
                for owner in &topology
                    .q
                    .span_at(self.original_span(use_.source.input))
                    .owners
                {
                    let Some(transition) = owner.ring_transition else {
                        continue;
                    };
                    work.charge_into_error(1)?;
                    let delta = if use_.reversed {
                        transition.delta.wrapping_neg()
                    } else {
                        transition.delta
                    };
                    scratch.push((transition.ring.0 as usize, delta));
                }
            }
            deltas.push_span(&mut scratch)?;
        }
        let deltas = deltas.finish()?;
        let seed = self
            .faces
            .cut_interval_faces
            .last()
            .map_or(0, |face| face.0);
        let arcs = FaceDual::from_topology(self);
        deltas.transport(seed, &arcs, north, work)
    }

    /// Build from all proper original atoms, before output-specific selection.
    pub(in crate::geometry::topology) fn build(
        topology: &ExactGeographicTopology,
        operation: &'static str,
        work: &mut impl Work,
    ) -> Result<Self> {
        Self::build_impl(topology, operation, work, None)
    }

    fn build_impl(
        topology: &ExactGeographicTopology,
        operation: &'static str,
        work: &mut impl Work,
        scaffold: Option<&mut mesh::MeshScaffold>,
    ) -> Result<Self> {
        Self::build_cells(
            topology.sources.frame,
            &QDrawingInput {
                cut: &topology.q.cut,
                ports: &topology.q.ports,
                spans: &topology.q.spans,
                selection: None,
                port_latitudes: None,
                port_longitudes: None,
                source_edge_ports: &topology.q.source_edge_ports,
                source_point_ports: &topology.q.source_point_ports,
            },
            operation,
            work,
            scaffold,
        )
    }

    /// Encode a properly noded derived quotient without an original catalog.
    ///
    /// Input span ordinals remain geometry labels. Native rounding, period
    /// lifts, zero atoms, quotient aliases and reconstructed faces use the same
    /// owner as original publication; callers retain their own source bindings.
    pub(super) fn build_derived(
        frame: crate::geographic::GeographicFrame,
        topology: &QuotientFaces,
        operation: &'static str,
        work: &mut impl Work,
    ) -> Result<Self> {
        Self::build_cells(
            frame,
            &QDrawingInput {
                cut: &topology.cut,
                ports: &topology.ports,
                spans: &topology.spans,
                selection: None,
                port_latitudes: None,
                port_longitudes: None,
                source_edge_ports: &topology.source_edge_ports,
                source_point_ports: &topology.source_point_ports,
            },
            operation,
            work,
            None,
        )
    }

    fn build_cells(
        frame: crate::geographic::GeographicFrame,
        topology: &QDrawingInput<'_>,
        operation: &'static str,
        work: &mut impl Work,
        scaffold: Option<&mut mesh::MeshScaffold>,
    ) -> Result<Self> {
        let period = frame.longitude().period();
        let half = ExactRational::from_f64(frame.longitude().half_period());
        let mut exact = topology
            .ports
            .iter()
            .map(|port| port.point.clone())
            .collect::<Vec<_>>();
        let mut seam = Vec::new();
        for (port, point) in exact.iter().enumerate() {
            if point.x.try_cmp_with_work(&half, work)?.is_eq() {
                seam.push(u32::try_from(port).expect("admitted Q port"));
            }
        }
        // The native seam is a structural guard, not selected source linework.
        // Source chart pieces are already split there; add only absent poles.
        for pole in [ChartPole::South, ChartPole::North] {
            let latitude = ExactRational::from_f64(frame.chart_pole_latitude(pole));
            if !seam
                .iter()
                .any(|&port| exact_port(&exact, QPortId(port)).y == latitude)
            {
                let port = u32::try_from(exact.len())
                    .map_err(|_| crate::error::ResourceError::SizeOverflow)?;
                exact.push(ExactChartPoint::from_rationals(half.clone(), latitude));
                seam.push(port);
            }
        }
        // Admitted source edges use their shortest longitude connection, with
        // authentic half-turn direction retained. Condition that same proper
        // inventory before encoding so a half-turn cannot change direction
        // when only one endpoint's ordinary longitude spelling wraps.
        let quarter = ExactRational::from_f64(period)
            .try_quotient_with_work(&ExactRational::from_f64(4.0), work)?;
        let mut source_inputs = Vec::with_capacity(topology.spans.len());
        #[expect(
            clippy::indexing_slicing,
            reason = "optional selection was issued by this original span roster"
        )]
        let selected = |span: ChartSpanId| {
            topology
                .selection
                .is_none_or(|selected| selected[span.0 as usize])
        };
        for span in topology.spans {
            if !selected(span.id) {
                continue;
            }
            let [a, b] = span.ports.map(|port| &exact_port(&exact, port).x);
            let width = if a.try_cmp_with_work(b, work)?.is_gt() {
                a.try_subtract_with_work(b, work)?
            } else {
                b.try_subtract_with_work(a, work)?
            };
            let sections: &[[f64; 2]] = if width.try_cmp_with_work(&quarter, work)?.is_le() {
                &[[0.0, 1.0]]
            } else {
                &[[0.0, 0.5], [0.5, 1.0]]
            };
            source_inputs.extend(sections.iter().map(|&[start, end]| SourceInput {
                span: span.id.0,
                interval: ExactSourceRange {
                    start: ExactRational::from_f64(start),
                    end: ExactRational::from_f64(end),
                },
            }));
        }
        let generated = source_inputs
            .iter()
            .filter(|section| !section.interval.start.is_zero())
            .count();
        exact.reserve(generated);
        let input_count = source_inputs
            .len()
            .checked_add(seam.len().saturating_sub(1))
            .ok_or(crate::error::ResourceError::SizeOverflow)?;
        let mut inputs = Vec::with_capacity(input_count);
        for sections in source_inputs.chunk_by(|left, right| left.span == right.span) {
            let section = sections.first().expect("nonempty contiguous span sections");
            let span = super::model::span_record(topology.spans, section.span as usize);
            let [a, b] = span.ports.map(|port| exact_port(&exact, port).clone());
            let [first, last] = span.ports.map(|port| port.0);
            let dx = b.x.try_subtract_with_work(&a.x, work)?;
            let dy = b.y.try_subtract_with_work(&a.y, work)?;
            let mut start = first;
            for section in sections {
                let parameter = &section.interval.end;
                let end = if parameter.is_one() {
                    last
                } else {
                    let x =
                        a.x.try_add_with_work(&dx.try_product_with_work(parameter, work)?, work)?;
                    let y =
                        a.y.try_add_with_work(&dy.try_product_with_work(parameter, work)?, work)?;
                    let site = u32::try_from(exact.len())
                        .map_err(|_| crate::error::ResourceError::SizeOverflow)?;
                    exact.push(ExactChartPoint::from_rationals(x, y));
                    site
                };
                inputs.push([start, end]);
                start = end;
            }
        }
        super::try_sort_by(&mut seam, |&a, &b| {
            exact_port(&exact, QPortId(a))
                .y
                .try_cmp(&exact_port(&exact, QPortId(b)).y)
        })?;
        inputs.extend(seam.array_windows::<2>().copied());
        if let Some(scaffold) = scaffold {
            scaffold.append_inputs(
                frame,
                topology.cut,
                source_inputs.len()..inputs.len(),
                &mut exact,
                &mut inputs,
                work,
            )?;
            scaffold.prepare_contacts(&mut exact, &mut inputs, &mut source_inputs, work)?;
        }
        let sites = encoding::prepare(
            frame,
            exact,
            topology.port_latitudes,
            topology.port_longitudes,
            work,
        )?;
        let graph = RoundedGraph::build_lifted(sites, inputs.into_iter(), operation, work)?;
        let (_, _, cut) = encode_longitude(frame, topology.cut, work)?;
        let cut_east = cut.try_add_with_work(&ExactRational::from_f64(period), work)?;
        let mut nodes = Vec::<QNode>::new();
        let mut by_key = BTreeMap::new();
        let mut ports = Vec::with_capacity(graph.sites.len());
        let bits = |value: f64| if value == 0.0 { 0 } else { value.to_bits() };
        for (site, &native) in graph.sites.iter().enumerate() {
            work.charge_into_error(1)?;
            let site = u32::try_from(site).expect("rounded sites retain admitted Q port width");
            let [x, y] = graph.exact_site(site)?;
            let point = ExactChartPoint::from_rationals(
                ExactRational::from_dyadic(x),
                ExactRational::from_dyadic(y),
            );
            let pole = frame.chart_pole_at(native.y);
            let key = pole.map_or_else(
                || SiteKey::Point(bits(native.x), bits(native.y)),
                |pole| SiteKey::Pole(matches!(pole, ChartPole::North)),
            );
            let at_cut = point.x.try_cmp_with_work(&cut, work)?.is_eq()
                || point.x.try_cmp_with_work(&cut_east, work)?.is_eq();
            let node = *by_key.entry(key).or_insert_with(|| {
                let node =
                    QNodeId(u32::try_from(nodes.len()).expect("Q nodes are a subset of ports"));
                nodes.push(QNode { id: node, pole });
                node
            });
            ports.push(QPort {
                id: QPortId(site),
                point,
                node,
                cut: at_cut,
            });
        }
        let mut node_ports = ports.iter().map(|port| port.id).collect::<Vec<_>>();
        let node_of = |port| port_record(&ports, port).node;
        node_ports.sort_unstable_by_key(|&port| (node_of(port), port));
        let mut grouped = CsrBuilder::<_, usize>::with_capacity(0, nodes.len());
        let mut end = 0_usize;
        for group in node_ports.chunk_by(|&a, &b| node_of(a) == node_of(b)) {
            end = end.wrapping_add(group.len());
            grouped.push_end(end)?;
        }
        *grouped.values_mut() = node_ports;
        let node_ports = grouped.finish_rows()?;
        let mut atoms = Vec::with_capacity(graph.atoms.len());
        for (atom, record) in graph.atoms.iter().enumerate() {
            if record.ends[0] == record.ends[1] {
                continue;
            }
            let mut ends = record.ends;
            let mut turns = (graph.longitude_turn(ends[1]) as i8)
                .wrapping_sub(graph.longitude_turn(ends[0]) as i8);
            let endpoint = |site: u32| {
                let point = graph.site_xy(site);
                (bits(point.x), bits(point.y))
            };
            let reversed = endpoint(ends[0]) > endpoint(ends[1])
                || (endpoint(ends[0]) == endpoint(ends[1]) && turns < 0);
            if reversed {
                ends.reverse();
                turns = turns.wrapping_neg();
            }
            atoms.push((
                (endpoint(ends[0]), endpoint(ends[1]), turns),
                atom,
                reversed,
                ends,
            ));
        }
        atoms.sort_unstable_by_key(|&(key, atom, ..)| (key, atom));
        let mut span_atoms = CsrBuilder::<_, usize>::with_capacity(atoms.len(), 0);
        let mut spans = Vec::new();
        for group in atoms.chunk_by(|a, b| a.0 == b.0) {
            let id = ChartSpanId(
                u32::try_from(spans.len())
                    .map_err(|_| crate::error::ResourceError::SizeOverflow)?,
            );
            let &(_, _, _, ends) = group.first().expect("nonempty chart atom group");
            #[expect(
                clippy::indexing_slicing,
                reason = "encoded atom ends name admitted ports in this drawing's own roster"
            )]
            let nodes = ends.map(|site| ports[site as usize].node);
            spans.push(ChartSpan {
                id,
                ports: ends.map(QPortId),
                nodes,
                owners: Box::new([]),
            });
            span_atoms.push_row(group.iter().map(|&(_, atom, reversed, _)| (atom, reversed)))?;
        }
        let source_edge_ports = topology
            .source_edge_ports
            .iter()
            .map(|ends| ends.map(|port| rounded_port_image(&graph, port)))
            .collect();
        let source_point_ports = topology
            .source_point_ports
            .iter()
            .map(|&port| rounded_port_image(&graph, port))
            .collect();
        let cells = QuotientFaces::build(frame, CutChart {
            cut,
            cut_east,
            ports,
            nodes,
            node_ports,
            spans,
            source_edge_ports,
            source_point_ports,
        })?;
        let faces = global_face_structure(frame, &cells)?;
        Ok(Self {
            graph,
            cells,
            faces,
            span_atoms: span_atoms.finish_rows()?,
            source_inputs,
        })
    }
}

/// Encode one canonical longitude, then choose its nearest exact chart alias.
fn encode_longitude(
    frame: crate::geographic::GeographicFrame,
    raw: &ExactRational,
    work: &mut impl Work,
) -> Result<(f64, LongitudeLift, ExactRational)> {
    let native = round_canonical_longitude_with_work(frame, raw, work)?;
    lift_longitude(frame, raw, native, work)
}

/// Keep the chosen native longitude and recover its nearest lifted spelling.
fn lift_longitude(
    frame: crate::geographic::GeographicFrame,
    raw: &ExactRational,
    native: f64,
    work: &mut impl Work,
) -> Result<(f64, LongitudeLift, ExactRational)> {
    let x = ExactRational::from_f64(native);
    let period = ExactRational::from_f64(frame.longitude().period());
    let mut best = None;
    for (lift, turn) in [
        (LongitudeLift::Native, ExactRational::zero()),
        (LongitudeLift::East, period.try_clone_with_work(work)?),
        (
            LongitudeLift::EastTwice,
            period.try_add_with_work(&period, work)?,
        ),
    ] {
        let candidate = x.try_add_with_work(&turn, work)?;
        let distance = if candidate.try_cmp_with_work(raw, work)?.is_lt() {
            raw.try_subtract_with_work(&candidate, work)?
        } else {
            candidate.try_subtract_with_work(raw, work)?
        };
        let replace = match &best {
            None => true,
            Some((_, _, old_distance)) => distance.try_cmp_with_work(old_distance, work)?.is_lt(),
        };
        if replace {
            best = Some((lift, candidate, distance));
        }
    }
    let (lift, point, _) = best.expect("a cut chart admits native/east longitude spellings");
    Ok((native, lift, point))
}
