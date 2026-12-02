//! Source-conforming triangle incidence and shared concave-hull peeling.
//!
//! Model owners construct triangles from their existing source incidence and
//! pass source-face, edge, and site facts here. This owner performs no source
//! noding or membership classification. Peeling changes only the live-face
//! column; the model owner publishes the resulting boundary through its retained
//! source bindings.

use std::cmp::Ordering;
use std::collections::{BinaryHeap, VecDeque};

use crate::error::Result;
use crate::geometry::graph::{
    ArealLayout, CellSelection, CellTopology, selected_layout_with_components, try_forward_dart,
};
use crate::geometry::tessellation::{
    DirectedSourceSpan, EMPTY, Triangulation, next_halfedge, prev_halfedge,
};
use crate::geometry::{GeometryErrorKind, Point, PointKey};

/// Public erosion controls shared by every source-conforming mesh.
#[derive(Clone, Copy)]
pub(super) struct HullPeelPolicy {
    concavity: f64,
    length_threshold: f64,
    allow_holes: bool,
}

impl HullPeelPolicy {
    /// Preserve admitted concavity and a length threshold in the selected metric's public units.
    pub(super) const fn new(concavity: f64, length_threshold: f64, allow_holes: bool) -> Self {
        Self {
            concavity,
            length_threshold,
            allow_holes,
        }
    }
}

/// Model-specific distance authority for one admitted source-conforming mesh.
///
/// Coordinate metrics apply one common normalization to avoid overflow.
/// Geodesic metrics use their selected surface normalized to semi-major radius
/// one. `scale` converts either returned length to the operation's public units.
pub(super) trait HullMetric {
    /// Admit a stable operation-wide coordinate scale when the metric needs one.
    fn prepare_sites(&mut self, _sites: &[Point]) {}

    /// Compare a normalized edge length with a threshold in public units.
    fn threshold_reached(&self, length: f64, threshold: f64) -> Result<bool>;

    /// Measure the complete directed mesh edge on the source curve model.
    fn edge_length(&mut self, start: Point, end: Point) -> Result<f64>;

    /// Apply both concavity guards in the same metric and normalization as the edge.
    fn permits_concavity(
        &mut self,
        start: Point,
        end: Point,
        opposite: Point,
        length: f64,
        concavity: f64,
    ) -> Result<bool>;
}

/// Source-conforming mesh plus transient face and support facts.
///
/// `source_spans` records the source-owner span behind each constrained mesh
/// dart. It is consumed while building marks and is not retained by the peeler.
pub(super) struct HullMesh {
    /// Coordinates in the site domain used by `topology`.
    points: Vec<Point>,
    /// Original node identity, absent only for auxiliary boundary construction.
    source_nodes: Vec<Option<u32>>,
    /// Triangle vertices and reciprocal directed-edge adjacency.
    topology: Triangulation,
    /// Source-filled faces that may not be peeled.
    protected_faces: Vec<bool>,
    /// Source line spans that must remain incident to a live face.
    required_edges: Vec<bool>,
    /// Original support sites that must remain incident to a live face.
    required_sites: Vec<bool>,
    /// Mesh sites eligible to form newly exposed boundary corners.
    eligible_sites: Vec<bool>,
    /// Faces included in the model builder's initial hull region.
    initial_faces: Vec<bool>,
    /// Closed-sphere exterior seed face; `None` denotes a Planar outside face.
    exterior_face: Option<usize>,
    /// Cell-complex incidence derived from `topology`.
    cell: HullCellTopology,
}

#[expect(
    clippy::indexing_slicing,
    reason = "construction validates topology indices and parallel lengths; peel transitions keep face, edge, and site state in those admitted domains"
)]
impl HullMesh {
    /// Construct the canonical triangle-mesh view from parallel mesh columns.
    pub(super) fn new(
        points: Vec<Point>,
        source_nodes: Vec<Option<u32>>,
        topology: Triangulation,
        ancestry: Vec<Option<DirectedSourceSpan>>,
        required_source_spans: &[bool],
        protected_faces: Vec<bool>,
        required_sites: Vec<bool>,
        eligible_sites: Vec<bool>,
        initial_faces: Vec<bool>,
        exterior_face: Option<usize>,
    ) -> Result<Self> {
        let face_count = topology.triangles.len() / 3;
        if !topology.triangles.len().is_multiple_of(3)
            || topology.halfedges.len() != topology.triangles.len()
            || ancestry.len() != topology.triangles.len()
            || source_nodes.len() != points.len()
            || protected_faces.len() != face_count
            || initial_faces.len() != face_count
            || required_sites.len() != points.len()
            || eligible_sites.len() != points.len()
        {
            return Err(GeometryErrorKind::message(
                "concave-hull mesh columns have inconsistent lengths",
            ));
        }
        if exterior_face.is_some_and(|face| {
            face >= face_count || initial_faces.get(face).is_none_or(|&live| live)
        }) {
            return Err(GeometryErrorKind::message(
                "the spherical exterior seed must be an excluded mesh face",
            ));
        }
        let outside_face = exterior_face.is_none();
        let edge_count = topology.halfedges.len();
        if topology.triangles.iter().any(|&site| site >= points.len())
            || topology
                .halfedges
                .iter()
                .any(|&twin| twin != EMPTY && twin >= edge_count)
        {
            return Err(GeometryErrorKind::message(
                "concave-hull topology references an absent site or halfedge",
            ));
        }
        let cell = HullCellTopology::new(&points, &topology, outside_face)?;
        let mut required_edges = vec![false; cell.spans.len()];
        for (edge, source) in ancestry.into_iter().enumerate() {
            let Some(source) = source else {
                continue;
            };
            let Some(&required) = required_source_spans.get(source.span) else {
                return Err(GeometryErrorKind::message(
                    "concave-hull mesh edge names an unknown source span",
                ));
            };
            let span = cell.span_index_for_halfedge(edge);
            required_edges[span] |= required;
        }
        Ok(Self {
            points,
            source_nodes,
            topology,
            protected_faces,
            required_edges,
            required_sites,
            eligible_sites,
            initial_faces,
            exterior_face,
            cell,
        })
    }

    pub(super) fn points(&self) -> &[Point] {
        &self.points
    }

    pub(super) fn source_nodes(&self) -> &[Option<u32>] {
        &self.source_nodes
    }

    /// Expand the spherical exterior carrier until its live boundary has only
    /// source-eligible vertices.
    ///
    /// The source-conforming mesh already splits every retained arc. An
    /// auxiliary vertex on such an arc is eligible at admission; any remaining
    /// auxiliary boundary vertex lies in a source-free carrier star. Removing
    /// its live star grows the same exterior complement without changing the
    /// source or selecting a frontier from an arbitrary seed scale.
    ///
    /// # Errors
    ///
    /// Returns an error if an auxiliary boundary star includes protected area,
    /// would remove the last live face of a required source site/span, or leaves
    /// a non-source vertex or multiple exterior boundaries on the initial
    /// boundary.
    ///
    /// # Returns
    ///
    /// The validated initial boundary cycles, with the exterior cycle marked.
    pub(super) fn source_bounded_exterior(&mut self) -> Result<Vec<(bool, Vec<usize>)>> {
        if self.exterior_face.is_none() {
            return Ok(Vec::new());
        }
        let mut live_face_count = vec![0_usize; self.points.len()];
        let mut excluded_face_count = vec![0_usize; self.points.len()];
        let mut required_span_live_count = vec![0_usize; self.required_edges.len()];
        for face in 0..self.initial_faces.len() {
            let live = self.initial_faces[face];
            for side in 0..3 {
                let edge = face.wrapping_mul(3).wrapping_add(side);
                let site = self.topology.triangles[edge];
                if live {
                    live_face_count[site] = live_face_count[site].wrapping_add(1);
                    let span = self.cell.span_index_for_halfedge(edge);
                    if self.required_edges[span] {
                        required_span_live_count[span] =
                            required_span_live_count[span].wrapping_add(1);
                    }
                } else {
                    excluded_face_count[site] = excluded_face_count[site].wrapping_add(1);
                }
            }
        }

        let mut queue = VecDeque::new();
        let mut queued = vec![false; self.points.len()];
        for site in 0..self.points.len() {
            if !self.eligible_sites[site]
                && live_face_count[site] > 0
                && excluded_face_count[site] > 0
            {
                queued[site] = true;
                queue.push_back(site);
            }
        }
        let mut removed_site_count = vec![0_usize; self.points.len()];
        let mut touched_sites = Vec::new();
        let mut removed_span_count = vec![0_usize; self.required_edges.len()];
        let mut touched_spans = Vec::new();
        let mut star = Vec::new();
        while let Some(site) = queue.pop_front() {
            queued[site] = false;
            if self.eligible_sites[site]
                || live_face_count[site] == 0
                || excluded_face_count[site] == 0
            {
                continue;
            }
            star.clear();
            star.extend(
                self.cell
                    .incident_faces(site)
                    .filter(|&face| self.initial_faces[face]),
            );
            if star.is_empty() {
                continue;
            }
            for &face in &star {
                if self.protected_faces[face] {
                    return Err(GeometryErrorKind::triangulation(
                        "an auxiliary exterior carrier touches protected source area",
                    ));
                }
                for side in 0..3 {
                    let edge = face.wrapping_mul(3).wrapping_add(side);
                    let incident = self.topology.triangles[edge];
                    if removed_site_count[incident] == 0 {
                        touched_sites.push(incident);
                    }
                    removed_site_count[incident] = removed_site_count[incident].wrapping_add(1);
                    let span = self.cell.span_index_for_halfedge(edge);
                    if self.required_edges[span] {
                        if removed_span_count[span] == 0 {
                            touched_spans.push(span);
                        }
                        removed_span_count[span] = removed_span_count[span].wrapping_add(1);
                    }
                }
            }
            if touched_sites.iter().any(|&candidate| {
                self.required_sites[candidate]
                    && live_face_count[candidate] <= removed_site_count[candidate]
            }) || touched_spans
                .iter()
                .any(|&span| required_span_live_count[span] <= removed_span_count[span])
            {
                return Err(GeometryErrorKind::triangulation(
                    "an auxiliary exterior carrier would remove required source support",
                ));
            }

            for &face in &star {
                self.initial_faces[face] = false;
                for side in 0..3 {
                    let edge = face.wrapping_mul(3).wrapping_add(side);
                    let incident = self.topology.triangles[edge];
                    live_face_count[incident] = live_face_count[incident].wrapping_sub(1);
                    excluded_face_count[incident] = excluded_face_count[incident].wrapping_add(1);
                    let span = self.cell.span_index_for_halfedge(edge);
                    if self.required_edges[span] {
                        required_span_live_count[span] =
                            required_span_live_count[span].wrapping_sub(1);
                    }
                }
            }
            for &candidate in &touched_sites {
                removed_site_count[candidate] = 0;
                if !self.eligible_sites[candidate]
                    && live_face_count[candidate] > 0
                    && excluded_face_count[candidate] > 0
                    && !queued[candidate]
                {
                    queued[candidate] = true;
                    queue.push_back(candidate);
                }
            }
            touched_sites.clear();
            for &span in &touched_spans {
                removed_span_count[span] = 0;
            }
            touched_spans.clear();
        }

        let boundaries = self.boundary_indices(&self.initial_faces)?;
        if boundaries.iter().filter(|(exterior, _)| *exterior).count() != 1 {
            return Err(GeometryErrorKind::triangulation(
                "the spherical exterior carrier does not have one exterior boundary",
            ));
        }
        if boundaries
            .iter()
            .flat_map(|(_, sites)| sites)
            .any(|&site| !self.eligible_sites[site])
        {
            return Err(GeometryErrorKind::triangulation(
                "the spherical exterior carrier still exposes an auxiliary site",
            ));
        }
        Ok(boundaries)
    }

    fn cell_selection(&self, live: &[bool]) -> CellSelection {
        let faces = if self.cell.outside_face {
            std::iter::once(false).chain(live.iter().copied()).collect()
        } else {
            live.to_vec()
        };
        CellSelection {
            faces,
            spans: vec![false; self.span_count()],
            nodes: vec![false; self.points.len()],
        }
    }

    /// Return the directed hull boundary cycles, marking the one facing exterior.
    ///
    /// Holes are separate walks with the selected region still on their left.
    pub(super) fn boundary_indices(&self, live: &[bool]) -> Result<Vec<(bool, Vec<usize>)>> {
        let (layout, components) =
            selected_layout_with_components(self, &self.cell_selection(live));
        let exterior_component = components[self.exterior_face.unwrap_or(0)];
        match layout.areal {
            ArealLayout::Empty => Ok(Vec::new()),
            ArealLayout::Full => Err(GeometryErrorKind::triangulation(
                "hull mesh unexpectedly selected a Full surface",
            )),
            ArealLayout::Boundaries(walks) => {
                let mut boundaries = Vec::with_capacity(walks.len());
                for (_, walk) in walks {
                    let mut nodes = Vec::with_capacity(walk.darts().len());
                    let mut right_component = None;
                    for &dart in walk.darts() {
                        let span = (dart / 2) as usize;
                        let node = self.cell.spans[span][(dart & 1) as usize];
                        nodes.push(node as usize);
                        let right_face = self.cell.left_faces[(dart ^ 1) as usize] as usize;
                        let component = components[right_face];
                        if right_component.is_some_and(|previous| previous != component) {
                            return Err(GeometryErrorKind::triangulation(
                                "concave hull boundary cycle borders multiple complement components",
                            ));
                        }
                        right_component = Some(component);
                    }
                    let exterior = right_component == Some(exterior_component);
                    boundaries.push((exterior, nodes));
                }
                if boundaries.iter().filter(|(exterior, _)| *exterior).count() != 1 {
                    return Err(GeometryErrorKind::triangulation(
                        "concave hull must have exactly one exterior boundary",
                    ));
                }
                Ok(boundaries)
            },
        }
    }

    /// Greedily remove the highest-priority safe live boundary edge.
    ///
    /// The static source seed and every candidate score are threshold
    /// independent. Only the final stop test reads `length_threshold`, making
    /// the lower-threshold execution a continuation of the higher-threshold
    /// execution.
    pub(super) fn peel(
        &self,
        HullPeelPolicy {
            concavity,
            length_threshold,
            allow_holes,
        }: HullPeelPolicy,
        metric: &mut impl HullMetric,
    ) -> Result<Vec<bool>> {
        if self.initial_faces.is_empty() {
            return Ok(Vec::new());
        }
        let mut alive = self.initial_faces.clone();
        let mut boundary_degree = vec![0_usize; self.points.len()];
        let mut heap = BinaryHeap::new();
        for (face, &live) in alive.iter().enumerate() {
            if !live {
                continue;
            }
            for side in 0..3 {
                if self.is_boundary(face, side, &alive) {
                    let edge = face.wrapping_mul(3).wrapping_add(side);
                    self.bump_boundary_degree(&mut boundary_degree, edge, 1);
                    heap.push(self.candidate(face, side, metric)?);
                }
            }
        }

        while let Some(candidate) = heap.pop() {
            let face = candidate.face;
            let side = candidate.side;
            if !alive.get(face).copied().unwrap_or(false)
                || !self.is_boundary(face, side, &alive)
                || self.face_boundary_count(face, &alive) != 1
            {
                continue;
            }
            let edge = face.wrapping_mul(3).wrapping_add(side);
            let length = candidate.length;
            let stopped = metric.threshold_reached(length, length_threshold)?;
            if stopped {
                break;
            }
            if self.protected_faces[face]
                || !self.preserves_required_edges(face, &alive)
                || !self.preserves_required_sites(face, &alive)
            {
                continue;
            }
            let opposite = self.opposite_site(edge);
            if !self.eligible_sites[opposite] || boundary_degree[opposite] != 0 {
                continue;
            }
            let [start, end] = self.edge_sites(edge);
            if !metric.permits_concavity(
                self.points[start],
                self.points[end],
                self.points[opposite],
                length,
                concavity,
            )? {
                continue;
            }
            alive[face] = false;
            for local_side in 0..3 {
                let live_edge = face.wrapping_mul(3).wrapping_add(local_side);
                self.bump_boundary_degree(
                    &mut boundary_degree,
                    live_edge,
                    if self
                        .neighbor(live_edge)
                        .is_some_and(|neighbor| alive[neighbor])
                    {
                        1
                    } else {
                        usize::MAX
                    },
                );
                if let Some(neighbor) = self.neighbor(live_edge)
                    && alive[neighbor]
                {
                    let twin = self.twin(live_edge);
                    let next_side = twin % 3;
                    heap.push(self.candidate(neighbor, next_side, metric)?);
                }
            }
        }
        self.ensure_connected(&alive)?;
        if !allow_holes {
            self.ensure_single_boundary(&alive)?;
        }
        Ok(alive)
    }

    fn candidate(
        &self,
        face: usize,
        side: usize,
        metric: &mut impl HullMetric,
    ) -> Result<ConcaveBoundaryEdge> {
        let edge = face.wrapping_mul(3).wrapping_add(side);
        let [start, end] = self.edge_sites(edge);
        let a = self.points[start];
        let b = self.points[end];
        let (edge_key, _) = ordered_xy(a, b);
        Ok(ConcaveBoundaryEdge {
            length: metric.edge_length(a, b)?,
            edge_key,
            face,
            side,
        })
    }

    fn is_boundary(&self, face: usize, side: usize, alive: &[bool]) -> bool {
        let edge = face.wrapping_mul(3).wrapping_add(side);
        self.neighbor(edge).is_none_or(|neighbor| !alive[neighbor])
    }

    fn face_boundary_count(&self, face: usize, alive: &[bool]) -> usize {
        (0..3)
            .filter(|&side| self.is_boundary(face, side, alive))
            .count()
    }

    fn edge_sites(&self, edge: usize) -> [usize; 2] {
        let next = next_halfedge(edge);
        [self.topology.triangles[edge], self.topology.triangles[next]]
    }

    fn opposite_site(&self, edge: usize) -> usize {
        self.topology.triangles[prev_halfedge(edge)]
    }

    fn neighbor(&self, edge: usize) -> Option<usize> {
        let twin = self.topology.halfedges[edge];
        (twin != EMPTY).then_some(twin / 3)
    }

    fn edge_is_boundary(&self, edge: usize, alive: &[bool]) -> bool {
        alive[edge / 3] && self.neighbor(edge).is_none_or(|neighbor| !alive[neighbor])
    }

    fn twin(&self, edge: usize) -> usize {
        self.topology.halfedges[edge]
    }

    fn preserves_required_edges(&self, removed_face: usize, alive: &[bool]) -> bool {
        for side in 0..3 {
            let edge = removed_face.wrapping_mul(3).wrapping_add(side);
            let span = self.cell.span_index_for_halfedge(edge);
            if !self.required_edges[span] {
                continue;
            }
            if self.neighbor(edge).is_none_or(|neighbor| !alive[neighbor]) {
                return false;
            }
        }
        true
    }

    fn preserves_required_sites(&self, removed_face: usize, alive: &[bool]) -> bool {
        for &site in &self.topology.triangles
            [removed_face.wrapping_mul(3)..removed_face.wrapping_mul(3).wrapping_add(3)]
        {
            if !self.required_sites[site] {
                continue;
            }
            let start = self.cell.incident_offsets[site] as usize;
            let end = self.cell.incident_offsets[site.wrapping_add(1)] as usize;
            let has_other_live_face = self.cell.incident_darts[start..end].iter().any(|&dart| {
                let face = self.cell.left_faces[dart as usize] as usize;
                let Some(face) = face.checked_sub(usize::from(self.cell.outside_face)) else {
                    return false;
                };
                face != removed_face && alive[face]
            });
            if !has_other_live_face {
                return false;
            }
        }
        true
    }

    fn bump_boundary_degree(&self, degree: &mut [usize], edge: usize, delta: usize) {
        let [start, end] = self.edge_sites(edge);
        if delta == usize::MAX {
            degree[start] = degree[start].wrapping_sub(1);
            degree[end] = degree[end].wrapping_sub(1);
        } else {
            degree[start] = degree[start].wrapping_add(delta);
            degree[end] = degree[end].wrapping_add(delta);
        }
    }

    /// Enforce the no-hole policy after `ensure_connected` has admitted faces.
    fn ensure_single_boundary(&self, alive: &[bool]) -> Result<()> {
        let boundary_edges = (0..self.initial_faces.len())
            .filter(|&face| alive[face])
            .flat_map(|face| (0..3).map(move |side| (face, side)))
            .filter(|&(face, side)| self.is_boundary(face, side, alive))
            .count();
        if boundary_edges == 0 {
            return Ok(());
        }
        let mut visited = vec![false; self.topology.halfedges.len()];
        let mut cycles = 0_usize;
        for start in 0..visited.len() {
            if visited[start] || !self.edge_is_boundary(start, alive) {
                continue;
            }
            cycles = cycles.wrapping_add(1);
            let mut edge = start;
            loop {
                if visited[edge] {
                    break;
                }
                visited[edge] = true;
                let mut next = next_halfedge(edge);
                let mut crossed = 0_usize;
                while !self.edge_is_boundary(next, alive) {
                    let twin = self.topology.halfedges[next];
                    if twin == EMPTY {
                        return Err(GeometryErrorKind::triangulation(
                            "concave hull boundary escaped its mesh",
                        ));
                    }
                    next = next_halfedge(twin);
                    crossed = crossed.wrapping_add(1);
                    if crossed > self.topology.halfedges.len() {
                        return Err(GeometryErrorKind::triangulation(
                            "concave hull boundary walk did not close",
                        ));
                    }
                }
                edge = next;
                if edge == start {
                    break;
                }
            }
        }
        if cycles > 1 {
            return Err(GeometryErrorKind::triangulation(
                "concave hull without holes has multiple boundary cycles",
            ));
        }
        Ok(())
    }

    fn ensure_connected(&self, alive: &[bool]) -> Result<()> {
        let Some(seed) = alive.iter().position(|&face| face) else {
            return Ok(());
        };
        let mut visited = vec![false; alive.len()];
        let mut pending = vec![seed];
        visited[seed] = true;
        while let Some(face) = pending.pop() {
            for side in 0..3 {
                let edge = face.wrapping_mul(3).wrapping_add(side);
                if let Some(neighbor) = self.neighbor(edge)
                    && alive[neighbor]
                    && !visited[neighbor]
                {
                    visited[neighbor] = true;
                    pending.push(neighbor);
                }
            }
        }
        if alive
            .iter()
            .zip(visited)
            .any(|(&alive, visited)| alive && !visited)
        {
            return Err(GeometryErrorKind::triangulation(
                "concave hull has disconnected areal support",
            ));
        }
        Ok(())
    }
}

#[expect(
    clippy::indexing_slicing,
    reason = "CellTopology IDs are generated from HullMesh's admitted incidence columns"
)]
impl CellTopology for HullMesh {
    fn node_count(&self) -> usize {
        self.points.len()
    }

    fn span_count(&self) -> usize {
        self.cell.spans.len()
    }

    fn face_count(&self) -> usize {
        self.cell.face_count
    }

    fn span_nodes(&self, span: usize) -> [u32; 2] {
        self.cell.spans[span]
    }

    fn left_face(&self, dart: u32) -> u32 {
        self.cell.left_faces[dart as usize]
    }

    fn successor(&self, dart: u32) -> u32 {
        self.cell.successors[dart as usize]
    }

    fn incident_darts(&self, node: u32) -> impl Iterator<Item = u32> + '_ {
        let start = self.cell.incident_offsets[node as usize] as usize;
        let end = self.cell.incident_offsets[(node as usize).wrapping_add(1)] as usize;
        self.cell.incident_darts[start..end].iter().copied()
    }

    fn isolated_hosts(&self) -> impl Iterator<Item = (u32, u32)> + '_ {
        std::iter::empty()
    }
}

/// Compact cell-complex incidence derived from the triangle halfedges.
struct HullCellTopology {
    /// Unique undirected mesh edges in canonical dart order.
    spans: Vec<[u32; 2]>,
    /// Directed mesh halfedge to its even/odd span dart, not the span index.
    dart_for_halfedge: Vec<u32>,
    /// Left face of each directed span dart.
    left_faces: Vec<u32>,
    /// Next span dart around each face boundary.
    successors: Vec<u32>,
    /// CSR offsets of directed incident darts by site.
    incident_offsets: Vec<u32>,
    /// CSR directed incident darts.
    incident_darts: Vec<u32>,
    /// Number of cell faces, including the exterior when present.
    face_count: usize,
    /// Whether face zero is the explicit exterior.
    outside_face: bool,
}

impl HullCellTopology {
    /// Decode a directed mesh dart before indexing undirected source-span state.
    fn span_index_for_halfedge(&self, edge: usize) -> usize {
        let dart = *self
            .dart_for_halfedge
            .get(edge)
            .expect("mesh edge belongs to the admitted halfedge table");
        usize::try_from(dart).expect("u32 dart fits usize") / 2
    }

    /// Mesh faces incident to one admitted site, from its checked CSR row.
    #[expect(
        clippy::indexing_slicing,
        reason = "the checked CSR and halfedge tables were built from this mesh's validated sites"
    )]
    fn incident_faces(&self, site: usize) -> impl Iterator<Item = usize> + '_ {
        let start = self.incident_offsets[site] as usize;
        let end = self.incident_offsets[site.wrapping_add(1)] as usize;
        self.incident_darts[start..end]
            .iter()
            .map(|&dart| self.left_faces[dart as usize] as usize)
    }
}

/// Assign one model-classified support side to a mesh face.
pub(super) fn assign_source_selection(
    labels: &mut [Option<bool>],
    face: usize,
    selected: bool,
) -> Result<()> {
    let slot = labels.get_mut(face).ok_or_else(|| {
        GeometryErrorKind::triangulation("source support label names an absent mesh face")
    })?;
    if slot.is_some_and(|previous| previous != selected) {
        return Err(GeometryErrorKind::triangulation(
            "directed source-span selection disagrees on a mesh face",
        ));
    }
    *slot = Some(selected);
    Ok(())
}

/// Inherit selected/unselected labels from directed source spans, then fill
/// every remaining face by crossing only unconstrained mesh edges.
///
/// Model builders retain a span ID and its traversal direction on each
/// constrained halfedge. Auxiliary mesh sites remain separate from source
/// identities and do not create source-side labels.
#[expect(
    clippy::indexing_slicing,
    reason = "parallel mesh columns and every twin index are validated before face-label traversal"
)]
pub(super) fn inherit_source_faces(
    triangles: &[usize],
    halfedges: &[usize],
    ancestry: &mut [Option<DirectedSourceSpan>],
    source_span_selection: &[Option<[bool; 2]>],
) -> Result<Vec<bool>> {
    let edge_count = triangles.len();
    if !edge_count.is_multiple_of(3)
        || halfedges.len() != edge_count
        || ancestry.len() != edge_count
    {
        return Err(GeometryErrorKind::message(
            "source face inheritance received inconsistent mesh columns",
        ));
    }
    if halfedges
        .iter()
        .any(|&twin| twin != EMPTY && twin >= edge_count)
    {
        return Err(GeometryErrorKind::triangulation(
            "source face inheritance found an invalid mesh twin",
        ));
    }
    let mut labels = vec![None; edge_count / 3];
    for edge in 0..edge_count {
        let Some(source @ DirectedSourceSpan { span, forward }) = ancestry[edge] else {
            continue;
        };
        let [left, right] = source_span_selection
            .get(span)
            .copied()
            .flatten()
            .ok_or_else(|| {
                GeometryErrorKind::triangulation("source span lost its selected-side labels")
            })?;
        let selected_side = if forward { left } else { right };
        let opposite_side = if forward { right } else { left };
        assign_source_selection(&mut labels, edge / 3, selected_side)?;
        let twin = halfedges[edge];
        if twin != EMPTY {
            assign_source_selection(&mut labels, twin / 3, opposite_side)?;
            source.reversed().bind(ancestry, twin)?;
        }
    }
    propagate_source_selection(ancestry, &mut labels, halfedges)?;
    labels
        .into_iter()
        .map(|selected| {
            selected.ok_or_else(|| {
                GeometryErrorKind::triangulation(
                    "source-conforming mesh contains an unlabelled face",
                )
            })
        })
        .collect()
}

/// Propagate support labels through triangle edges that are not source spans.
///
/// Both directed uses of each source span must be marked by its model builder;
/// this traversal never crosses those edges or reclassifies individual faces.
#[expect(
    clippy::indexing_slicing,
    reason = "queued faces and twin IDs come from the validated mesh and its parallel face-label columns"
)]
fn propagate_source_selection(
    ancestry: &[Option<DirectedSourceSpan>],
    labels: &mut [Option<bool>],
    halfedges: &[usize],
) -> Result<()> {
    let mut pending = VecDeque::new();
    for (face, label) in labels.iter().enumerate() {
        if label.is_some() {
            pending.push_back(face);
        }
    }
    if pending.is_empty() && !labels.is_empty() {
        labels[0] = Some(false);
        pending.push_back(0);
    }
    while let Some(face) = pending.pop_front() {
        let label = labels[face].expect("queued source face has a support label");
        for side in 0..3 {
            let edge = face.wrapping_mul(3).wrapping_add(side);
            if ancestry[edge].is_some() {
                continue;
            }
            let twin = halfedges[edge];
            if twin == EMPTY {
                continue;
            }
            let neighbor = twin / 3;
            match labels[neighbor] {
                None => {
                    labels[neighbor] = Some(label);
                    pending.push_back(neighbor);
                },
                Some(other) if other != label => {
                    return Err(GeometryErrorKind::triangulation(
                        "unconstrained mesh edge crosses source support labels",
                    ));
                },
                Some(_) => {},
            }
        }
    }
    if labels.iter().any(Option::is_none) {
        return Err(GeometryErrorKind::triangulation(
            "source-conforming mesh contains an unlabelled face component",
        ));
    }
    Ok(())
}

impl HullCellTopology {
    #[expect(
        clippy::indexing_slicing,
        reason = "HullMesh admission validates every site and twin index before cell-incidence construction"
    )]
    fn new(points: &[Point], topology: &Triangulation, outside_face: bool) -> Result<Self> {
        let face_count = topology.triangles.len() / 3;
        let mut spans = Vec::with_capacity(topology.halfedges.len() / 2);
        let mut dart_for_halfedge = vec![u32::MAX; topology.halfedges.len()];
        for edge in 0..topology.halfedges.len() {
            let twin = topology.halfedges[edge];
            if twin != EMPTY && edge > twin {
                continue;
            }
            let [start, end] = [
                topology.triangles[edge],
                topology.triangles[next_halfedge(edge)],
            ];
            let span = u32::try_from(spans.len())
                .map_err(|_| crate::error::ResourceError::SizeOverflow)?;
            let dart = span
                .checked_mul(2)
                .ok_or(crate::error::ResourceError::SizeOverflow)?;
            spans.push([
                u32::try_from(start).map_err(|_| crate::error::ResourceError::SizeOverflow)?,
                u32::try_from(end).map_err(|_| crate::error::ResourceError::SizeOverflow)?,
            ]);
            dart_for_halfedge[edge] = dart;
            if twin != EMPTY {
                dart_for_halfedge[twin] = dart.wrapping_add(1);
            }
        }
        let offset = usize::from(outside_face);
        let cell_face_count = face_count
            .checked_add(offset)
            .ok_or(crate::error::ResourceError::SizeOverflow)?;
        let dart_count = spans
            .len()
            .checked_mul(2)
            .ok_or(crate::error::ResourceError::SizeOverflow)?;
        let mut left_faces = vec![u32::MAX; dart_count];
        let mut successors = vec![u32::MAX; dart_count];
        for edge in 0..topology.halfedges.len() {
            let dart = usize::try_from(dart_for_halfedge[edge]).expect("u32 span dart fits usize");
            let face = (edge / 3).wrapping_add(offset);
            left_faces[dart] =
                u32::try_from(face).map_err(|_| crate::error::ResourceError::SizeOverflow)?;
            let next = next_halfedge(edge);
            successors[dart] = dart_for_halfedge[next];
            if topology.halfedges[edge] == EMPTY && outside_face {
                left_faces[dart ^ 1] = 0;
            }
        }
        let mut incident_counts = vec![0_usize; points.len()];
        for &[start, end] in &spans {
            incident_counts[start as usize] = incident_counts[start as usize].wrapping_add(1);
            incident_counts[end as usize] = incident_counts[end as usize].wrapping_add(1);
        }
        let mut incident_offsets = Vec::with_capacity(points.len().wrapping_add(1));
        incident_offsets.push(0_u32);
        for count in &incident_counts {
            let next = incident_offsets
                .last()
                .copied()
                .expect("initial incident offset")
                .checked_add(
                    u32::try_from(*count).map_err(|_| crate::error::ResourceError::SizeOverflow)?,
                )
                .ok_or(crate::error::ResourceError::SizeOverflow)?;
            incident_offsets.push(next);
        }
        let incident_count = spans
            .len()
            .checked_mul(2)
            .ok_or(crate::error::ResourceError::SizeOverflow)?;
        let mut incident_darts = vec![0_u32; incident_count];
        let mut cursors = incident_offsets[..points.len()].to_vec();
        for (span, &[start, end]) in spans.iter().enumerate() {
            let even = try_forward_dart(span)?;
            let start_slot = cursors[start as usize] as usize;
            incident_darts[start_slot] = even;
            cursors[start as usize] = cursors[start as usize].wrapping_add(1);
            let end_slot = cursors[end as usize] as usize;
            incident_darts[end_slot] = even.wrapping_add(1);
            cursors[end as usize] = cursors[end as usize].wrapping_add(1);
        }
        if outside_face {
            let (left_pairs, _) = left_faces.as_chunks::<2>();
            let (successor_pairs, _) = successors.as_chunks_mut::<2>();
            let mut outside_from = vec![u32::MAX; points.len()];
            for (span, (&[start, end], &[left, right])) in spans.iter().zip(left_pairs).enumerate()
            {
                if right == 0 {
                    outside_from[end as usize] = try_forward_dart(span)? ^ 1;
                } else if left == 0 {
                    outside_from[start as usize] = try_forward_dart(span)?;
                }
            }
            for ((&[start, end], &[left, right]), [forward, reverse]) in
                spans.iter().zip(left_pairs).zip(successor_pairs)
            {
                if right == 0 {
                    *reverse = outside_from[start as usize];
                } else if left == 0 {
                    *forward = outside_from[end as usize];
                }
            }
        }
        if left_faces.contains(&u32::MAX) || successors.contains(&u32::MAX) {
            return Err(GeometryErrorKind::triangulation(
                "hull triangle mesh has incomplete cell incidence",
            ));
        }
        Ok(Self {
            spans,
            dart_for_halfedge,
            left_faces,
            successors,
            incident_offsets,
            incident_darts,
            face_count: cell_face_count,
            outside_face,
        })
    }
}

fn ordered_xy(left: Point, right: Point) -> ((PointKey, PointKey), bool) {
    let left = PointKey::new(left.xy());
    let right = PointKey::new(right.xy());
    if left <= right {
        ((left, right), true)
    } else {
        ((right, left), false)
    }
}

#[derive(Debug, Copy, Clone)]
struct ConcaveBoundaryEdge {
    length: f64,
    edge_key: (PointKey, PointKey),
    face: usize,
    side: usize,
}

impl Eq for ConcaveBoundaryEdge {}

impl PartialEq for ConcaveBoundaryEdge {
    fn eq(&self, other: &Self) -> bool {
        self.cmp(other) == Ordering::Equal
    }
}

impl Ord for ConcaveBoundaryEdge {
    fn cmp(&self, other: &Self) -> Ordering {
        self.length
            .total_cmp(&other.length)
            .then_with(|| other.edge_key.cmp(&self.edge_key))
            .then_with(|| other.face.cmp(&self.face))
            .then_with(|| other.side.cmp(&self.side))
    }
}

impl PartialOrd for ConcaveBoundaryEdge {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

#[cfg(test)]
mod tests;
