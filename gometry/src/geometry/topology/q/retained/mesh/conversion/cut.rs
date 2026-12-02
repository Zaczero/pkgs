//! The fixed native longitude opening of an already routed Chart source.
//!
//! Native Q atoms supply every contact and original face. This view only unfolds
//! their existing ports, opens the encoding seam, and closes the unselected pole
//! boundary. It neither nodes source curves again nor classifies mapped geometry.

use std::collections::{BTreeMap, BTreeSet};
use std::ops::ControlFlow;
use std::sync::OnceLock;

use super::super::SelectedChartComplex;
use crate::error::{ResourceError, Result};
use crate::geometry::embedding_completion::rounding::RoundedCells;
use crate::geometry::graph::support::PolygonFaces;
use crate::geometry::graph::{
    CellSelection, CellTopology, SelectedLayout, forward_dart, selected_layout, try_forward_dart,
};
use crate::geometry::ordinates::{RequestRowInput, RootCatalog as _, RootId, RootSourceData};
use crate::geometry::point_location::{
    AreaLocationLabels, ExactLocationCells, ExactLocationDart, ExactLocationEdge,
    ExactLocationIndex,
};
use crate::geometry::sources::{OriginalScope, SourceCatalog};
use crate::geometry::topology::q::QPortId;
use crate::geometry::{CoordinateAxes, ExactDyadic, GeometryErrorKind, Point, XY};
use crate::work::Unmetered;

/// An unchanged canonical Chart source with distinct fixed-seam coordinate banks.
pub(crate) struct SelectedChartCut {
    original: std::sync::Arc<SelectedChartComplex>,
    cells: RoundedCells,
    /// Original physical node for each unfolded native coordinate site.
    nodes: Vec<u32>,
    /// Original directed native span for every derived input; pole closures have none.
    inputs: Vec<Option<u32>>,
    /// Original global face for each bounded derived face; Exterior0 has none.
    parents: Vec<Option<u32>>,
    /// Prepared membership in these literal cut cells and their selected parents.
    membership: OnceLock<ExactLocationIndex<AreaLocationLabels>>,
}

/// Coordinate interning retains the existing physical-node identity.
struct Ports {
    ids: BTreeMap<(u64, u64), u32>,
    points: Vec<XY>,
    originals: Vec<u32>,
}

impl Ports {
    const fn new() -> Self {
        Self {
            ids: BTreeMap::new(),
            points: Vec::new(),
            originals: Vec::new(),
        }
    }

    #[expect(
        clippy::indexing_slicing,
        reason = "the position index stores IDs issued alongside the original-node column"
    )]
    fn intern(&mut self, point: XY, original: u32) -> Result<u32> {
        let bits = |value: f64| if value == 0.0 { 0 } else { value.to_bits() };
        let key = (bits(point.x), bits(point.y));
        if let Some(&id) = self.ids.get(&key) {
            debug_assert_eq!(self.originals[id as usize], original);
            return Ok(id);
        }
        let id = u32::try_from(self.points.len()).map_err(|_| ResourceError::SizeOverflow)?;
        self.ids.insert(key, id);
        self.points.push(point);
        self.originals.push(original);
        Ok(id)
    }
}

#[expect(
    clippy::float_cmp,
    reason = "fixed native seam and pole spellings define the coordinate banks"
)]
impl SelectedChartCut {
    /// Open the source frame's fixed encoding seam after selected-pole admission.
    ///
    /// The source scaffold already contains this seam and all its contacts.
    /// Pole coordinate ports bound the strip but must remain outside selected
    /// support, since the raw Mercator executor excludes both physical poles.
    pub(crate) fn build(original: impl Into<std::sync::Arc<SelectedChartComplex>>) -> Result<Self> {
        Self::build_with_pole_admission(original.into(), true)
    }

    /// Open the complete original source into its standard coordinate chart.
    ///
    /// Selected poles expand into their existing incident chart ports. A bounded
    /// Mercator consumer restricts this view before coordinate execution; an
    /// identity planar re-expression can retain the complete closed chart.
    pub(crate) fn open_complete_chart(
        original: impl Into<std::sync::Arc<SelectedChartComplex>>,
    ) -> Result<Self> {
        Self::build_with_pole_admission(original.into(), false)
    }

    fn build_with_pole_admission(
        original: std::sync::Arc<SelectedChartComplex>,
        exclude_poles: bool,
    ) -> Result<Self> {
        let half_period = original.frame().longitude().half_period();
        let pole = original.frame().pole();
        let drawing = &original.drawing;
        if exclude_poles
            && drawing
                .cells
                .nodes
                .iter()
                .any(|node| node.pole.is_some() && original.rows.any_node(node.id.0 as usize))
        {
            return Err(GeometryErrorKind::projection_domain(
                "to_space source support contains a pole outside the finite Web Mercator domain",
            ));
        }
        let mut atom_darts = vec![None; drawing.graph.atoms.len()];
        for span in 0..drawing.span_count() {
            let dart = try_forward_dart(span)?;
            let physical_span = drawing.dart(dart).span.0 as usize;
            for &(atom, reversed) in drawing.span_atoms(physical_span) {
                #[expect(
                    clippy::indexing_slicing,
                    reason = "span incidence names an atom of the original drawing"
                )]
                let original = &mut atom_darts[atom];
                *original = Some(dart ^ u32::from(reversed));
            }
        }
        let mut ports = Ports::new();
        for (&point, port) in drawing.graph.sites.iter().zip(drawing.cells.ports.iter()) {
            ports.intern(point, port.node.0)?;
        }
        let mut edges = Vec::with_capacity(drawing.graph.atoms.len());
        let mut inputs = Vec::with_capacity(drawing.graph.atoms.len());
        let mut unfolded = BTreeSet::new();
        for (record, original_dart) in drawing.graph.atoms.iter().zip(atom_darts) {
            let endpoints = record.ends.map(QPortId);
            let mut points = endpoints.map(|port| drawing.encoded_site(port));
            let nodes = endpoints.map(|port| drawing.port(port).node.0);
            let [first, last] = points;
            // Quotient pole curves are points, not strip-interior edges. Their
            // expanded coordinate boundary is installed once below.
            if first.y.abs() == pole && first.y == last.y {
                for (point, node) in points.into_iter().zip(nodes) {
                    ports.intern(point, node)?;
                }
                continue;
            }
            let seam = points.map(|point| point.x == -half_period);
            let banks: &[bool] = match seam {
                [true, true] => &[false, true],
                [true, false] if last.x > 0.0 => &[true],
                [false, true] if first.x > 0.0 => &[true],
                _ => &[false],
            };
            for &east in banks {
                for (point, at_seam) in points.iter_mut().zip(seam) {
                    if at_seam {
                        point.x = if east { half_period } else { -half_period };
                    }
                }
                let [first, last] = points;
                let [a, b] = nodes;
                let ends @ [start, end] = [ports.intern(first, a)?, ports.intern(last, b)?];
                // Different lifted chart atoms can be aliases of the SAME
                // directed physical Q span. Opening identifies those aliases,
                // while the two fixed-seam banks retain distinct endpoints.
                // Distinct source spans at equal XY still reach incidence
                // admission independently; coordinates alone cannot fold them.
                let reversed = start > end;
                let key = original_dart.map(|dart| {
                    (
                        if reversed { [end, start] } else { ends },
                        dart ^ u32::from(reversed),
                    )
                });
                if key.is_none_or(|key| unfolded.insert(key)) {
                    edges.push(ends);
                    inputs.push(original_dart);
                }
            }
        }
        drop(unfolded);
        // The Q poles are single physical nodes. Unfolding their incident
        // longitude ports supplies the strip's formal top and bottom edges.
        // Their interiors are excluded, so they supply no source records.
        for latitude in [-pole, pole] {
            let mut boundary = ports
                .points
                .iter()
                .enumerate()
                .filter_map(|(node, point)| {
                    (point.y == latitude)
                        .then_some(u32::try_from(node).expect("admitted unfolded port count"))
                })
                .collect::<Vec<_>>();
            #[expect(
                clippy::indexing_slicing,
                reason = "boundary port ordinals were just enumerated from these positions"
            )]
            let longitude = |node: u32| ports.points[node as usize].x;
            boundary.sort_unstable_by(|&a, &b| longitude(a).total_cmp(&longitude(b)));
            for &pair in boundary.array_windows::<2>() {
                edges.push(pair);
                inputs.push(None);
            }
        }
        let cells = match RoundedCells::from_literal(ports.points, &edges, &mut Unmetered)? {
            ControlFlow::Continue(cells) => cells,
            ControlFlow::Break(_) => {
                return Err(GeometryErrorKind::UnrepresentableOutput {
                    operation: "to_space",
                    detail: ": the fixed native Chart opening has inconsistent port incidence"
                        .into(),
                }
                .into());
            },
        };
        #[expect(
            clippy::indexing_slicing,
            reason = "the literal noder emits representatives of its input roster"
        )]
        let original_id = |input: u32| ports.originals[input as usize];
        let nodes = cells
            .graph
            .representatives
            .iter()
            .copied()
            .map(original_id)
            .collect();
        let mut parents = vec![None; cells.face_count()];
        for (span, span_inputs) in cells.span_input_rows().enumerate() {
            let dart = try_forward_dart(span)?;
            for source in span_inputs {
                #[expect(
                    clippy::indexing_slicing,
                    reason = "each noded span use references one of the admitted literal inputs"
                )]
                let chosen = inputs[source.input];
                let Some(original_dart) = chosen else {
                    continue;
                };
                let original_dart = original_dart ^ u32::from(source.reversed);
                for (new, old) in [
                    (cells.left_face(dart), drawing.left_face(original_dart)),
                    (
                        cells.left_face(dart ^ 1),
                        drawing.left_face(original_dart ^ 1),
                    ),
                ] {
                    if new != 0 {
                        #[expect(
                            clippy::indexing_slicing,
                            reason = "face IDs come from the same rounded cells that sized these parents"
                        )]
                        let parent = &mut parents[new as usize];
                        if parent.is_some_and(|previous| previous != old) {
                            return Err(GeometryErrorKind::message(
                                "fixed Chart source opening has inconsistent original face ancestry",
                            ));
                        }
                        *parent = Some(old);
                    }
                }
            }
        }
        if parents.iter().skip(1).any(Option::is_none) {
            return Err(GeometryErrorKind::message(
                "fixed Chart source opening has a face without original scaffold ancestry",
            ));
        }
        Ok(Self {
            original,
            cells,
            nodes,
            inputs,
            parents,
            membership: OnceLock::new(),
        })
    }

    /// Closed selected support in this opening, without quotient aliasing.
    ///
    /// The standard location index uses this cut's already-established
    /// incidence and face ancestry. A later restricted drawing must query its
    /// own owner instead of lending this unrestricted membership.
    pub(crate) fn native_covers(&self, point: Point) -> Result<bool> {
        let query = self.membership.get_or_try_init(|| -> Result<_> {
            let selected = self.conversion_selection()?;
            let faces = selected
                .faces
                .into_iter()
                .map(|face| face.is_some())
                .collect::<Vec<_>>();
            let mut spans = selected.spans;
            let mut nodes = selected.nodes;
            #[expect(
                clippy::indexing_slicing,
                reason = "span sides and isolated hosts belong to this cut's face column"
            )]
            let face_selected = |face: u32| faces[face as usize];
            let mut edges = Vec::with_capacity(self.span_count());
            for (span, selected) in spans.iter_mut().enumerate() {
                let dart = (span as u32).wrapping_mul(2);
                let [start, end] = self.span_nodes(span);
                let sides = [self.left_face(dart), self.left_face(dart ^ 1)];
                *selected |= sides.into_iter().any(face_selected);
                if *selected {
                    for node in [start, end] {
                        #[expect(
                            clippy::indexing_slicing,
                            reason = "span endpoints belong to this cut's selected node column"
                        )]
                        let node = &mut nodes[node as usize];
                        *node = true;
                    }
                }
                edges.push(ExactLocationEdge {
                    start,
                    end,
                    faces: sides,
                });
            }
            let mut fans = Vec::with_capacity(self.node_count());
            for node in 0..self.node_count() {
                fans.push(
                    self.incident_darts(node as u32)
                        .map(|dart| ExactLocationDart {
                            target: self.dart_endpoint(dart, true),
                            span: dart / 2,
                            left_face: self.left_face(dart),
                        })
                        .collect(),
                );
            }
            let mut hosts = vec![0; self.node_count()];
            for (node, face) in self.isolated_hosts() {
                #[expect(
                    clippy::indexing_slicing,
                    reason = "isolated cut nodes belong to the membership node and host columns"
                )]
                let (host, selected) = (&mut hosts[node as usize], &mut nodes[node as usize]);
                *host = face;
                *selected |= face_selected(face);
            }
            let points = (0..self.node_count())
                .map(|node| {
                    let point = self.node(node as u32);
                    [
                        ExactDyadic::from_f64(point.x),
                        ExactDyadic::from_f64(point.y),
                        ExactDyadic::one(),
                    ]
                })
                .collect::<Vec<_>>()
                .into();
            Ok(ExactLocationIndex::from_cells(ExactLocationCells::new(
                points,
                edges,
                fans,
                hosts,
                AreaLocationLabels::new(faces, spans, nodes),
            )?))
        })?;
        query.locate_xy(point.x, point.y)
    }

    /// The canonical source remains the sole record and selected-support owner.
    pub(crate) fn original(&self) -> &SelectedChartComplex {
        &self.original
    }

    /// Native-original parent of this opened face; the generated exterior has none.
    #[expect(
        clippy::indexing_slicing,
        reason = "open face IDs come from the drawing that sized this parent column"
    )]
    pub(crate) fn original_face(&self, face: u32) -> Option<u32> {
        self.parents[face as usize]
    }

    /// Original records, independent of coordinate-bank multiplicity.
    pub(crate) fn sources(&self) -> &SourceCatalog {
        self.original.conversion_sources()
    }

    /// Literal coordinate bank of this unfolded native site.
    #[expect(
        clippy::indexing_slicing,
        reason = "literal nodes are admitted by the cut's own rounded graph"
    )]
    pub(crate) fn node(&self, node: u32) -> Point {
        self.cells.graph.sites[node as usize].point()
    }

    /// Original physical node behind an unfolded coordinate port.
    #[expect(
        clippy::indexing_slicing,
        reason = "the original-node column is aligned with the cut site roster"
    )]
    pub(crate) fn original_node(&self, node: u32) -> u32 {
        self.nodes[node as usize]
    }

    /// Native source darts represented by one opened span, in its direction.
    pub(crate) fn source_darts(&self, dart: u32) -> impl Iterator<Item = u32> + '_ {
        self.cells
            .span_inputs((dart / 2) as usize)
            .iter()
            .filter_map(move |source| {
                #[expect(
                    clippy::indexing_slicing,
                    reason = "cut spans reference their own input incidence table"
                )]
                let original = self.inputs[source.input];
                original.map(|old| old ^ u32::from(source.reversed) ^ (dart & 1))
            })
    }

    /// Source-established selected faces and one bank for standalone seam support.
    pub(crate) fn selected_layout(&self) -> Result<SelectedLayout> {
        Ok(selected_layout(&self.cells, &self.conversion_selection()?))
    }

    /// Original-source selection in this opened coordinate sheet.
    pub(in crate::geometry) fn conversion_selection(&self) -> Result<CellSelection<Option<usize>>> {
        self.selection_for_scope(None)
    }

    /// One original feature's support in this same opened coordinate sheet.
    pub(in crate::geometry) fn conversion_row_selection(
        &self,
        row: usize,
    ) -> Result<CellSelection> {
        self.conversion_scope_selection(OriginalScope::Feature(row))
    }

    /// One original feature's closed support under the available window banks.
    pub(in crate::geometry) fn window_row_cells(
        &self,
        row: usize,
        both_banks: bool,
    ) -> Result<CellSelection> {
        self.window_scope_cells(OriginalScope::Feature(row), both_banks)
    }

    fn selection_for_scope(
        &self,
        scope: Option<OriginalScope>,
    ) -> Result<CellSelection<Option<usize>>> {
        let half_period = self.original.frame().longitude().half_period();
        let support = self
            .original
            .conversion_scope_support(scope)
            .expect("original-source construction retains member support");
        let original = selected_layout(self.original.as_ref(), &support.selection());
        let mut residual_spans = vec![false; self.original.span_count()];
        for walk in &original.lines {
            for &dart in walk.darts() {
                #[expect(
                    clippy::indexing_slicing,
                    reason = "selected walk darts come from the original span census"
                )]
                let residual = &mut residual_spans[(dart / 2) as usize];
                *residual = true;
            }
        }
        let mut residual_points = vec![false; self.original.node_count()];
        for node in original.points {
            #[expect(
                clippy::indexing_slicing,
                reason = "selected isolated sites come from the original node census"
            )]
            let residual = &mut residual_points[node as usize];
            *residual = true;
        }
        let preferred_banks = residual_banks(&self.original, &residual_spans, scope)?;
        let faces = self
            .parents
            .iter()
            .map(|parent| parent.filter(|&face| support.face(face)).map(|_| 0_usize))
            .collect();
        #[expect(
            clippy::indexing_slicing,
            reason = "both span columns use the original topology's undirected span ordinal"
        )]
        let keeps_bank = |old: u32, bank: Option<bool>| {
            let span = (old / 2) as usize;
            residual_spans[span] && bank.is_none_or(|bank| bank == preferred_banks[span])
        };
        let spans = (0..self.span_count())
            .map(|span| {
                let dart = forward_dart(span);
                let [a, b] = self.span_nodes(span).map(|node| self.node(node));
                let bank =
                    (self.original.frame().is_literal_seam(a.x) && a.x == b.x).then_some(a.x > 0.0);
                self.source_darts(dart).any(|old| keeps_bank(old, bank))
            })
            .collect();
        let nodes = self
            .nodes
            .iter()
            .enumerate()
            .map(|(node, &old)| {
                #[expect(
                    clippy::indexing_slicing,
                    reason = "opened nodes retain the physical node ID from the original topology"
                )]
                let residual = residual_points[old as usize];
                residual && self.node(node as u32).x != half_period
            })
            .collect();
        Ok(CellSelection {
            faces,
            spans,
            nodes,
        })
    }

    /// Closed original support before the requested window removes any faces.
    ///
    /// A restriction can leave a boundary line or point after all original area
    /// disappears. A narrow window chooses its available coordinate bank;
    /// complete-sheet residual curves keep their existing component spelling.
    pub(in crate::geometry) fn window_selection(
        &self,
        windows: &[crate::geometry::Bounds],
    ) -> Result<CellSelection<Option<usize>>> {
        let mut selected = self.conversion_selection()?;
        let half_period = self.original.frame().longitude().half_period();
        let both_banks = windows
            .iter()
            .any(|bounds| bounds.minx() <= -half_period && bounds.maxx() >= -half_period)
            && windows
                .iter()
                .any(|bounds| bounds.minx() <= half_period && bounds.maxx() >= half_period);
        self.close_window_scope(&mut selected, None, both_banks);
        Ok(selected)
    }

    /// Original feature or polygon support in this same opened coordinate sheet.
    pub(in crate::geometry) fn conversion_scope_selection(
        &self,
        scope: OriginalScope,
    ) -> Result<CellSelection> {
        let selection = self.selection_for_scope(Some(scope))?;
        Ok(CellSelection {
            faces: selection
                .faces
                .into_iter()
                .map(|face| face.is_some())
                .collect(),
            spans: selection.spans,
            nodes: selection.nodes,
        })
    }

    /// Original areal membership through this same opening's sewn face parents.
    pub(in crate::geometry) fn conversion_polygon_faces(&self) -> Option<PolygonFaces<'_>> {
        Some(
            self.original
                .conversion_polygon_support()?
                .faces()
                .project(self.parents.as_slice()),
        )
    }

    /// Closed original support under the actual available window banks.
    pub(in crate::geometry) fn window_scope_cells(
        &self,
        scope: OriginalScope,
        both_banks: bool,
    ) -> Result<CellSelection> {
        let mut selected = self.selection_for_scope(Some(scope))?;
        self.close_window_scope(&mut selected, Some(scope), both_banks);
        Ok(CellSelection {
            faces: selected
                .faces
                .into_iter()
                .map(|face| face.is_some())
                .collect(),
            spans: selected.spans,
            nodes: selected.nodes,
        })
    }

    fn close_window_scope(
        &self,
        selected: &mut CellSelection<Option<usize>>,
        scope: Option<OriginalScope>,
        both_banks: bool,
    ) {
        let support = self
            .original
            .conversion_scope_support(scope)
            .expect("original-source construction retains member support");
        for (span, selection) in selected.spans.iter_mut().enumerate() {
            let dart = forward_dart(span);
            let mut closed = false;
            let mut area = false;
            for old in self.source_darts(dart) {
                closed |= support.span((old / 2) as usize);
                area |= [old, old ^ 1]
                    .into_iter()
                    .any(|old| support.face(self.original.left_face(old)));
            }
            if !both_banks || area {
                *selection = closed;
            }
        }
        selected.nodes = self
            .nodes
            .iter()
            .map(|&old| support.node(old as usize))
            .collect();
    }

    /// Original field requests are shared across banks without new contributors.
    pub(crate) fn requests(
        &self,
        nodes: &[u32],
        axes: CoordinateAxes,
    ) -> Result<Vec<RequestRowInput>> {
        self.original.conversion_requests(
            &nodes
                .iter()
                .map(|&node| self.original_node(node))
                .collect::<Vec<_>>(),
            axes,
        )
    }
}

/// Each connected residual seam component keeps its earliest original spelling.
#[expect(
    clippy::float_cmp,
    reason = "the seam has an exact native coordinate spelling"
)]
fn residual_banks(
    original: &SelectedChartComplex,
    residual: &[bool],
    scope: Option<OriginalScope>,
) -> Result<Vec<bool>> {
    let mut banks = vec![false; original.span_count()];
    let mut visited = vec![false; original.span_count()];
    let half_period = original.frame().longitude().half_period();
    let seam = |span: usize| {
        original
            .span_nodes(span)
            .into_iter()
            .all(|node| original.node(node).x == -half_period)
    };
    #[expect(
        clippy::indexing_slicing,
        reason = "residual masks and visits share the original span census"
    )]
    let eligible = |span: usize, visited: &[bool]| !visited[span] && residual[span] && seam(span);
    let sources = original.conversion_sources();
    let mut pending = Vec::new();
    let mut component = Vec::new();
    for start in 0..residual.len() {
        if !eligible(start, &visited) {
            continue;
        }
        pending.push(start);
        let mut first = None::<RootId>;
        while let Some(span) = pending.pop() {
            #[expect(
                clippy::indexing_slicing,
                reason = "the frontier contains only admitted original spans"
            )]
            let visited_span = &mut visited[span];
            if std::mem::replace(visited_span, true) {
                continue;
            }
            component.push(span);
            let dart = forward_dart(span);
            for (root, _) in original.conversion_span_sources(dart)? {
                if scope.is_some_and(|scope| !scope.includes_root(sources, root)) {
                    continue;
                }
                first = Some(first.map_or(root, |previous| previous.min(root)));
            }
            for node in original.span_nodes(span) {
                for dart in original.incident_darts(node) {
                    let next = (dart / 2) as usize;
                    if eligible(next, &visited) {
                        pending.push(next);
                    }
                }
            }
        }
        let longitude = match sources
            .source_root(first.expect("a residual source span has an original root"))
            .expect("retained original root")
        {
            RootSourceData::ChartEdge { points, .. } => points[0].x,
            RootSourceData::Point(_)
            | RootSourceData::PlanarEdge(_)
            | RootSourceData::SphericalEdge { .. } => {
                unreachable!("a native Chart span has a Chart source edge")
            },
        };
        for &span in &component {
            #[expect(
                clippy::indexing_slicing,
                reason = "the component contains only spans visited in the original census"
            )]
            let bank = &mut banks[span];
            *bank = longitude > 0.0;
        }
        component.clear();
    }
    Ok(banks)
}

impl CellTopology for SelectedChartCut {
    fn node_count(&self) -> usize {
        self.cells.node_count()
    }
    fn span_count(&self) -> usize {
        self.cells.span_count()
    }
    fn face_count(&self) -> usize {
        self.cells.face_count()
    }
    fn span_nodes(&self, span: usize) -> [u32; 2] {
        self.cells.span_nodes(span)
    }
    fn left_face(&self, dart: u32) -> u32 {
        self.cells.left_face(dart)
    }
    fn successor(&self, dart: u32) -> u32 {
        self.cells.successor(dart)
    }
    fn incident_darts(&self, node: u32) -> impl Iterator<Item = u32> + '_ {
        self.cells.incident_darts(node)
    }
    fn isolated_hosts(&self) -> impl Iterator<Item = (u32, u32)> + '_ {
        self.cells.isolated_hosts()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::geographic::{AngularFactor, GeographicAxisOrientation, GeographicFrame};
    use crate::geometry::ordinates::RequestProvenance;
    use crate::geometry::same_topological_coordinate;

    #[test]
    fn native_membership_uses_current_literal_faces_holes_and_residuals() {
        let originals = [
            crate::io::parse_wkt(
                "POLYGON((-5 -5,5 -5,5 5,-5 5,-5 -5),(-1 -1,-1 1,1 1,1 -1,-1 -1))",
            )
            .unwrap(),
            crate::io::parse_wkt("LINESTRING(7 0,8 0)").unwrap(),
            crate::io::parse_wkt("POINT(10 0)").unwrap(),
        ];
        let original = std::sync::Arc::new(
            SelectedChartComplex::build_original_rows(&originals, GeographicFrame::crs84())
                .unwrap(),
        );
        let cut = SelectedChartCut::open_complete_chart(original).unwrap();
        for (point, selected) in [
            ((3.0, 0.0), true),
            ((0.0, 0.0), false),
            ((1.0, 0.0), true),
            ((7.5, 0.0), true),
            ((10.0, 0.0), true),
            ((10.0, 1.0), false),
            ((363.0, 0.0), false),
        ] {
            assert_eq!(
                cut.native_covers(Point::new_raw_xy(point.0, point.1))
                    .unwrap(),
                selected,
                "literal cut input {point:?}",
            );
        }
    }

    #[rstest::rstest]
    #[case::line("LINESTRING ZM(-60 60 11 101,60 60 29 307)", false)]
    #[case::overlap_box("POLYGON((-1 -1,1 -1,1 1,-1 1,-1 -1))", true)]
    #[case::disjoint_box("POLYGON((-2 0,-1 0,-1 1,-2 1,-2 0))", true)]
    fn complete_opening_preserves_ordinary_original_rows(#[case] text: &str, #[case] areal: bool) {
        use crate::geometry::graph::ArealLayout;
        use crate::geometry::{GeometryKind, Shape};

        let shape = crate::io::parse_wkt(text).unwrap();
        let empty = Shape::typed_empty(GeometryKind::Polygon, CoordinateAxes::XY);
        let original = std::sync::Arc::new(
            SelectedChartComplex::build_original_rows(&[empty, shape], GeographicFrame::crs84())
                .unwrap(),
        );
        let cut = SelectedChartCut::open_complete_chart(std::sync::Arc::clone(&original)).unwrap();
        assert!(std::ptr::eq(cut.original(), original.as_ref()));
        let empty = selected_layout(&cut, &cut.conversion_row_selection(0).unwrap());
        assert!(matches!(empty.areal, ArealLayout::Empty));
        assert!(empty.lines.is_empty());
        assert!(empty.points.is_empty());
        let selected = selected_layout(&cut, &cut.conversion_row_selection(1).unwrap());
        if areal {
            assert!(matches!(selected.areal, ArealLayout::Boundaries(_)));
            assert!(selected.lines.is_empty());
        } else {
            assert!(matches!(selected.areal, ArealLayout::Empty));
            assert!(!selected.lines.is_empty());
            let nodes = selected
                .lines
                .iter()
                .flat_map(|walk| walk.nodes(&cut))
                .collect::<Vec<_>>();
            assert!(
                nodes
                    .iter()
                    .all(|&node| same_topological_coordinate(cut.node(node).y, 60.0))
            );
            for x in [-60.0, 60.0] {
                let node = nodes
                    .iter()
                    .copied()
                    .find(|&node| same_topological_coordinate(cut.node(node).x, x))
                    .unwrap();
                let requests = cut.requests(&[node], CoordinateAxes::XYZM).unwrap();
                let expected = original
                    .conversion_requests(&[cut.original_node(node)], CoordinateAxes::XYZM)
                    .unwrap();
                assert_eq!(requests[0].axes, CoordinateAxes::XYZM);
                assert!(!requests[0].requests.is_empty());
                assert_eq!(requests[0].requests, expected[0].requests);
            }
        }
        for face in 1..cut.face_count() {
            assert!(cut.original_face(face as u32).is_some());
        }
    }

    #[test]
    #[expect(
        clippy::float_cmp,
        reason = "literal native source sites identify the two original endpoints"
    )]
    fn complete_opening_keeps_each_shared_line_root_request() {
        let originals = [
            crate::io::parse_wkt("LINESTRING ZM(-60 60 11 101,60 60 29 307)").unwrap(),
            crate::io::parse_wkt("LINESTRING ZM(-60 60 71 503,60 60 83 709)").unwrap(),
        ];
        let original = std::sync::Arc::new(
            SelectedChartComplex::build_original_rows(&originals, GeographicFrame::crs84())
                .unwrap(),
        );
        let cut = SelectedChartCut::open_complete_chart(original).unwrap();
        for (longitude, end) in [(-60.0, false), (60.0, true)] {
            let node = (0..cut.node_count())
                .map(|node| node as u32)
                .find(|&node| cut.node(node).x == longitude && cut.node(node).y == 60.0)
                .unwrap();
            let row = cut
                .requests(&[node], CoordinateAxes::XYZM)
                .unwrap()
                .remove(0);
            assert_eq!(row.axes, CoordinateAxes::XYZM);
            assert_eq!(row.requests.len(), 2);
            assert_ne!(row.requests[0].root(), row.requests[1].root());
            for request in row.requests {
                assert_eq!(
                    request.parameter(),
                    &crate::geometry::ExactRational::from_f64(if end { 1.0 } else { 0.0 }),
                );
                assert_eq!(request.provenance(), RequestProvenance::Retained,);
            }
        }
    }

    #[test]
    #[expect(
        clippy::float_cmp,
        reason = "native seam/pole spellings and stored endpoint coordinates have exact identity"
    )]
    fn complete_opening_uses_native_angular_banks_and_retains_the_source() {
        let longitude = AngularFactor::try_new("custom longitude", 0.007).unwrap();
        let latitude = AngularFactor::try_new("custom latitude", 0.009).unwrap();
        for (east, north) in [(true, true), (false, true), (true, false)] {
            let frame = GeographicFrame::try_new_with_orientation(
                longitude,
                latitude,
                0.3,
                GeographicAxisOrientation::from_axis_directions(east, north),
            )
            .unwrap();
            let half_period = frame.longitude().half_period();
            let pole = frame.pole();
            let input = crate::io::parse_wkt(&format!(
                "LINESTRING({half_period} 0.125,{half_period} 0.375)"
            ))
            .unwrap();
            let original = std::sync::Arc::new(SelectedChartComplex::build(&input, frame).unwrap());
            let cut =
                SelectedChartCut::open_complete_chart(std::sync::Arc::clone(&original)).unwrap();
            assert!(std::ptr::eq(cut.original(), original.as_ref()));
            for bank in [-half_period, half_period] {
                for latitude in [-pole, pole] {
                    assert!(
                        (0..cut.node_count()).any(|node| {
                            let point = cut.node(node as u32);
                            point.x == bank && point.y == latitude
                        }),
                        "the declared frame owns every formal seam/pole corner: east={east}, north={north}"
                    );
                }
            }
            let layout = cut.selected_layout().unwrap();
            assert!(!layout.lines.is_empty());
            let points = layout
                .lines
                .iter()
                .flat_map(|walk| walk.nodes(&cut))
                .map(|node| cut.node(node))
                .collect::<Vec<_>>();
            assert!(
                points.iter().all(|point| point.x == half_period),
                "the positive native seam spelling selects its bank: east={east}, north={north}"
            );
            assert!(points.iter().any(|point| point.y == 0.125));
            assert!(points.iter().any(|point| point.y == 0.375));
        }
    }
}
