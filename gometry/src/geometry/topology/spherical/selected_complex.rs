//! Borrowed subdivision and conversion views of canonical selected support.
//!
//! One owner retains construction, source records and row membership. Local
//! patches own only traversal indices and boundary walks; computational ports
//! retain explicit semantic ancestry. Attribute resolution and mapped publication remain
//! consumer operations and never reconstruct a graph from emitted Shapes.

#[cfg(test)]
mod atlas;
#[cfg(test)]
use atlas::SphericalAtlasWindowSite;

use super::cells::{ChartCells, OriginalCells, SphericalCells};
#[cfg(test)]
use super::decomposition::PieceOrigin;
use super::graph::{SourceFragment, SourceSection};
#[cfg(test)]
use super::points::ChartPoints;
use super::publication;
use super::support_view::SelectedSphericalSupport;
use crate::error::Result;
use crate::geographic::GeographicFrame;
use crate::geographic::cube_basis::CubeBasis;
use crate::geographic::spherical_angles::predicates::{Direction, Predicates};
use crate::geometry::arrangement::indexed_edge_slots_with_work;
#[cfg(test)]
use crate::geometry::graph::support::CellSupport;
use crate::geometry::graph::support::{
    OriginalSupport, PolygonMembership, PolygonSupport, RowSupport,
};
use crate::geometry::graph::{
    ArealLayout, CellSelection, CellTopology, SelectedLayout, selected_layout,
};
#[cfg(test)]
use crate::geometry::graph::{forward_dart, shoot_left};
use crate::geometry::numerics::product::ExactSign;
use crate::geometry::ordinates::{
    RequestRowInput, RootEvaluationContext, RootEvaluationStates, RootId, RootRequest,
};
#[cfg(test)]
use crate::geometry::sources::OriginalScope;
use crate::geometry::sources::SourceCatalog;
use crate::geometry::{
    ChartMetric, CoordinateAxes, ExactDyadic, ExactRational, GeometryErrorKind, OverlayOp, Point,
    Shape, SourceArcContext, TopologyDomain, interpolate_f64,
};
use crate::work::Unmetered;

/// One canonical spherical construction for one semantic source scope.
///
/// Semantic cells, computational ports and source roots have separate namespaces
/// scoped to this owner. Borrowed views cannot outlive it. Full uses selected cube patches;
/// it does not acquire a fabricated boundary or original coordinate record.
pub(crate) struct SelectedSphericalComplex {
    cells: SphericalCells,
    rows: RowSupport,
    polygons: Option<PolygonSupport>,
}

impl SelectedSphericalComplex {
    /// Construct and compose one source value's occupied support once.
    pub(crate) fn build(shape: &Shape, frame: GeographicFrame) -> Result<Self> {
        Self::build_rows(std::slice::from_ref(shape), frame)
    }

    /// Build native row support without preparing unrequested member products.
    pub(in crate::geometry) fn build_rows(
        shapes: &[Shape],
        frame: GeographicFrame,
    ) -> Result<Self> {
        Self::build_rows_with_support::<false>(shapes, frame)
    }

    /// Construct one original source with member support in the same sweep.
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
        Self::build_rows_with_support::<true>(shapes, frame)
    }

    fn build_rows_with_support<const MEMBERS: bool>(
        shapes: &[Shape],
        frame: GeographicFrame,
    ) -> Result<Self> {
        let axes = shapes
            .iter()
            .fold(CoordinateAxes::XY, |axes, shape| axes.union(shape.axes()));
        let cells = SphericalCells::build(SourceCatalog::collect(
            TopologyDomain::Spherical(frame),
            shapes.iter(),
            axes,
        )?)?;
        let (rows, polygons) = if MEMBERS {
            let OriginalSupport { rows, polygons } = cells.original_support(false)?;
            (rows, Some(polygons))
        } else {
            (cells.row_support(false)?, None)
        };
        Ok(Self {
            cells,
            rows,
            polygons,
        })
    }

    /// Original coordinates, curve interpretation and optional occurrence weights.
    pub(in crate::geometry) const fn sources(&self) -> &SourceCatalog {
        &self.cells.sources
    }

    /// Borrow this semantic scope without rebuilding its graph or source catalog.
    pub(crate) fn support_view(&self) -> SelectedSphericalSupport<'_> {
        SelectedSphericalSupport::union(&self.cells, &self.rows)
    }

    /// Size of the canonical node namespace, including computational cuts.
    #[expect(
        clippy::same_name_method,
        reason = "crate consumers need this count without the geometry-private CellTopology trait"
    )]
    pub(crate) fn node_count(&self) -> usize {
        CellTopology::node_count(self)
    }

    /// Ordinary source-space coordinates and the same encoded/re-admitted ray.
    pub(crate) fn node(&self, node: u32) -> ([f64; 2], [f64; 3]) {
        self.cells.node(node)
    }

    /// Frame used to admit and encode all positions in this source complex.
    pub(crate) fn spherical_frame(&self) -> GeographicFrame {
        self.cells.sources.spherical_frame()
    }

    /// Encode a native-frame position with this construction's canonical codec.
    ///
    /// Geographic coordinate-domain errors propagate from frame admission.
    /// Pole identity and angular-axis conventions match stored graph sites.
    pub(crate) fn site_ray(&self, point: Point) -> Result<[f64; 3]> {
        self.cells.site_ray(point)
    }

    /// Resolve original contributors at canonical nodes in this source scope.
    ///
    /// Node IDs belong to this complex; output preserves their order and any
    /// duplicates. The context supplies original-source ordinate evaluation.
    /// Endpoint precedence, occurrence weights and generated-source parameters
    /// remain with the shared spherical resolver.
    pub(crate) fn resolve_sites<M: ChartMetric>(
        &self,
        nodes: &[u32],
        axes: CoordinateAxes,
        context: &SourceArcContext<'_, '_, M>,
    ) -> Result<Vec<Point>> {
        self.cells.resolve_sites(nodes, axes, |_, _| true, context)
    }

    /// Resolve retained hull nodes using the same first-original site policy.
    pub(crate) fn resolve_hull_sites<M: ChartMetric>(
        &self,
        nodes: &[u32],
        axes: CoordinateAxes,
        context: &SourceArcContext<'_, '_, M>,
    ) -> Result<Vec<Point>> {
        let points = nodes
            .iter()
            .map(|&node| {
                let ([x, y], _) = self.node(node);
                Point::new_raw_xy(x, y)
            })
            .collect::<Vec<_>>();
        if !axes.has_z() && !axes.has_m() {
            return Ok(points);
        }
        let source_nodes = nodes.iter().copied().map(Some).collect::<Vec<_>>();
        let generated_requests = vec![Vec::new(); nodes.len()];
        self.resolve_hull_mesh_sites(&points, &source_nodes, &generated_requests, axes, context)
    }

    /// Resolve hull sites in one original-source ordinate evaluation.
    ///
    /// Bound original vertices retain their first record; other sites reconcile
    /// generated contributors. `source_nodes` names retained graph nodes, while
    /// `generated_requests` binds new mesh/source intersections and is empty for
    /// auxiliary sites. The point column contains admitted native coordinates.
    pub(crate) fn resolve_hull_mesh_sites<M: ChartMetric>(
        &self,
        points: &[Point],
        source_nodes: &[Option<u32>],
        generated_requests: &[Vec<RootRequest>],
        axes: CoordinateAxes,
        context: &SourceArcContext<'_, '_, M>,
    ) -> Result<Vec<Point>> {
        if points.len() != source_nodes.len() || points.len() != generated_requests.len() {
            return Err(GeometryErrorKind::message(
                "spherical hull site bindings do not match its coordinate column",
            ));
        }
        if !axes.has_z() && !axes.has_m() {
            return Ok(points
                .iter()
                .map(|point| Point::new_raw_xy(point.x, point.y))
                .collect());
        }
        let source_node_ids = source_nodes.iter().flatten().copied().collect::<Vec<_>>();
        let mut node_requests = self
            .cells
            .site_requests(&source_node_ids, axes, |_, row| row == 0)?
            .into_iter();
        let mut requests = source_nodes
            .iter()
            .zip(generated_requests)
            .map(|(node, generated)| {
                if node.is_some() {
                    node_requests
                        .next()
                        .expect("each retained source node has one root-request row")
                } else {
                    RequestRowInput {
                        axes,
                        requests: generated.clone(),
                    }
                }
            })
            .collect::<Vec<_>>();
        debug_assert_eq!(node_requests.len(), 0);
        for row in &mut requests {
            row.retain_first_original_vertex(&self.cells.sources)?;
        }
        let mut states = RootEvaluationStates::default();
        let ordinates =
            RootEvaluationContext::new(&self.cells.sources, context.metric_access(), &mut states)
                .resolve_rows(&requests, &mut Unmetered)?;
        Ok(points
            .iter()
            .zip(ordinates)
            .map(|(point, value)| {
                Point::new_raw_axes(
                    point.x,
                    point.y,
                    crate::geometry::ZOrdinate(value.z_value()),
                    crate::geometry::MOrdinate(value.m_value()),
                )
            })
            .collect())
    }

    /// Size of the complete world-face namespace; there is no planar outside.
    #[expect(
        clippy::same_name_method,
        reason = "crate consumers need this count without the geometry-private CellTopology trait"
    )]
    pub(crate) fn face_count(&self) -> usize {
        CellTopology::face_count(self)
    }

    /// Selected source interior at an admitted world face.
    pub(crate) fn face_selected(&self, face: u32) -> bool {
        self.rows.any_face(face)
    }

    /// Original open face at a point outside this scope's closed support.
    ///
    /// Returns `None` on selected area, boundary, residual line or point support.
    /// The native query and face germ borrow this same canonical construction;
    /// a projection exclusion never supplies an independent selection model.
    #[cfg(test)]
    pub(in crate::geometry) fn unoccupied_face_at(&self, point: Point) -> Result<Option<u32>> {
        let ray = gometry_spherical_sys::Ray {
            coordinates: self.site_ray(point)?,
        };
        let covered = {
            let mut query = self.selected_query()?;
            // SAFETY: site_ray admits the point in this source frame and
            // produces a finite approximately unit normal. The query borrows this
            // unchanged construction and its selected row throughout the call.
            unsafe { query.covers_point(ray) }.map_err(GeometryErrorKind::native_message)?
        };
        if covered {
            return Ok(None);
        }
        let face = self.face_germ_at_ray(ray)?;
        debug_assert!(
            !self.face_selected(face),
            "closed absence has an unselected face germ"
        );
        Ok(Some(face))
    }

    /// Locate a neighbouring source open-face germ without rebuilding incidence.
    ///
    /// `ray` is a finite nonzero source-normal direction. On a native boundary
    /// this chooses an inward left-above chart germ, not closed membership.
    /// A domain caller must separately establish that its excluded point is
    /// outside closed selected support before using this face as Exterior.
    #[cfg(test)]
    pub(crate) fn face_germ_at_ray(&self, ray: gometry_spherical_sys::Ray) -> Result<u32> {
        let mut output = [None];
        self.locate_face_germs(std::slice::from_ref(&ray), &mut output)?;
        Ok(output[0].expect("the source face query resolved every admitted ray"))
    }

    /// Original open-face germs for finite nonzero source-normal directions.
    ///
    /// Queries share each original chart's reflected ray sweep. Candidate charts
    /// and boundary germs follow the scalar query's ordering; output preserves
    /// input order and duplicates. No selected-support membership is inferred.
    #[cfg(test)]
    fn face_germs_at_rays(&self, rays: &[gometry_spherical_sys::Ray]) -> Result<Vec<u32>> {
        let mut output = vec![None; rays.len()];
        self.locate_face_germs(rays, &mut output)?;
        Ok(output
            .into_iter()
            .map(|face| face.expect("the source face query resolved every admitted ray"))
            .collect())
    }

    /// Semantic open-face germs at literal source coordinates, in input order.
    /// A germ labels a neighboring open cell; it is not a membership test.
    #[cfg(test)]
    pub(in crate::geometry) fn face_germs_at_points(
        &self,
        points: impl IntoIterator<Item = Point>,
    ) -> Result<Vec<u32>> {
        self.face_germs_at_rays(&self.germ_query_rays(points)?)
    }

    #[cfg(test)]
    fn germ_query_rays(
        &self,
        points: impl IntoIterator<Item = Point>,
    ) -> Result<Vec<gometry_spherical_sys::Ray>> {
        points
            .into_iter()
            .map(|point| {
                self.site_ray(point)
                    .map(|coordinates| gometry_spherical_sys::Ray { coordinates })
            })
            .collect()
    }

    #[cfg(test)]
    fn locate_face_germs(
        &self,
        rays: &[gometry_spherical_sys::Ray],
        output: &mut [Option<u32>],
    ) -> Result<()> {
        self.locate_computational_face_germs(rays, output)?;
        for face in output.iter_mut().flatten() {
            *face = self.cells.computation.semantic_face(*face);
        }
        Ok(())
    }

    /// Locate exact-chart germs before applying semantic face ancestry.
    ///
    /// Computational proof hosts and ordinary semantic queries share one sweep,
    /// including reflected-chart ordering and the inward left-above convention.
    #[cfg(test)]
    fn locate_computational_face_germs(
        &self,
        rays: &[gometry_spherical_sys::Ray],
        output: &mut [Option<u32>],
    ) -> Result<()> {
        debug_assert_eq!(rays.len(), output.len());
        let mut group = Vec::new();
        for (chart_id, &face) in self.cells.computation.subdivision.faces.iter().enumerate() {
            let chart = &self.cells.charts[chart_id];
            for reflections in [[false, false], [false, true], [true, false], [true, true]] {
                group.clear();
                group.extend(rays.iter().enumerate().filter_map(|(index, &ray)| {
                    (output[index].is_none()
                        && ChartPoints::candidate_for_ray(face, ray)
                        && ChartPoints::query_reflections(face, ray) == reflections)
                        .then_some(index)
                }));
                if group.is_empty() {
                    continue;
                }
                let (points, queries, reflected) = ChartPoints::cuts_with_queries(
                    face,
                    &self.cells.computation.subdivision.nodes,
                    &chart.world_nodes,
                    reflections,
                    group.iter().map(|&index| rays[index]),
                )?;
                let queries = queries.collect::<Vec<_>>();
                for (&index, hit) in group.iter().zip(shoot_left(
                    &points,
                    chart.edges.len(),
                    |edge| chart.edges[edge],
                    &queries,
                )?) {
                    let Some(hit) = hit else {
                        continue;
                    };
                    if let Some(local) =
                        chart.face_at_left_hit_with_work(&points, hit, reflected, &mut Unmetered)?
                    {
                        output[index] = Some(
                            local.in_world(&self.cells.computation.world.chart_faces[chart_id]),
                        );
                    }
                }
            }
            if output.iter().all(Option::is_some) {
                return Ok(());
            }
        }
        Err(GeometryErrorKind::message(
            "source face query did not enter an admitted computational chart",
        ))
    }

    /// Selected global faces, residual lines and points without choosing records.
    ///
    /// Full/Empty remain explicit. Recipient publication selects labels from
    /// these same native cells rather than constructing another arrangement.
    pub(in crate::geometry) fn selected_layout(&self) -> SelectedLayout {
        selected_layout(&self.cells, &self.selected_cells())
    }

    /// Original selected cells before dimensional absorption or domain restriction.
    ///
    /// Keeping closed boundary cells here lets a window retain line or point
    /// contacts even when all incident selected area lies outside the window.
    pub(in crate::geometry) fn selected_cells(&self) -> CellSelection {
        CellSelection::overlay(&self.rows, OverlayOp::Union)
    }

    /// Closed support of one original polygon before feature-row union.
    /// `None` means unrequested member preparation, not Empty polygon support.
    #[cfg(test)]
    pub(in crate::geometry) fn conversion_polygon_selection(
        &self,
        polygon: usize,
    ) -> Option<CellSelection> {
        self.polygons.as_ref().map(|polygons| {
            polygons.selection(&self.rows, polygon, self.cells.sources.polygon_row(polygon))
        })
    }

    /// Lend original membership without staging another native cell table.
    /// An absent scope means the union; only a polygon product can be unavailable.
    #[cfg(test)]
    pub(in crate::geometry) fn conversion_scope_support(
        &self,
        scope: Option<OriginalScope>,
    ) -> Option<CellSupport<'_>> {
        match scope {
            None => Some(self.rows.scope(None)),
            Some(OriginalScope::Feature(row)) => Some(self.rows.scope(Some(row))),
            Some(OriginalScope::Polygon(polygon)) => self.polygons.as_ref().map(|polygons| {
                polygons.support(&self.rows, polygon, self.cells.sources.polygon_row(polygon))
            }),
        }
    }

    /// Original-member areal walks, including native Full and Empty states.
    /// `None` distinguishes a row-only construction from prepared Empty members.
    #[cfg(test)]
    pub(in crate::geometry) fn conversion_polygon_areal_layouts(
        &self,
    ) -> Option<Vec<SelectedLayout>> {
        self.polygons.as_ref().map(|polygons| {
            polygons.areal_layouts(
                &self.cells,
                &self.rows,
                self.cells
                    .sources
                    .polygons
                    .iter()
                    .map(|polygon| polygon.row),
            )
        })
    }

    /// Borrow prepared original membership in the canonical spherical cells.
    pub(in crate::geometry) fn conversion_polygon_support(&self) -> Option<PolygonMembership<'_>> {
        self.polygons
            .as_ref()
            .map(|polygons| polygons.membership(&self.rows, self.sources()))
    }

    /// Prepare native predicates over this scope's closed selected support.
    ///
    /// The operation-local query borrows this complex's canonical rays and
    /// cannot outlive it. Target admission remains the query caller's contract.
    pub(crate) fn selected_query(&self) -> Result<gometry_spherical_sys::SelectedQuery<'_>> {
        self.cells.selected_query(&self.rows)
    }

    /// Prepare prescribed-cut contact queries on this unchanged native drawing.
    ///
    /// The index includes unselected semantic spans in this complex's native
    /// namespace. Computational guards belong to `computational_atlas()` and
    /// its separate window query. Occupancy remains with original row support.
    #[cfg(test)]
    pub(in crate::geometry) fn window_query(&self) -> Result<super::SphericalWindowQuery<'_>> {
        self.cells.all_span_query()
    }

    /// Closed support membership at the physical north and south poles.
    ///
    /// The result is ordered north, south independently of native axis
    /// conventions. Native query failures propagate without inventing absence.
    pub(crate) fn covered_poles(&self) -> Result<[bool; 2]> {
        let mut query = self.selected_query()?;
        let mut covered = [false; 2];
        for (value, z) in covered.iter_mut().zip([1.0, -1.0]) {
            // SAFETY: these exact finite unit directions name the two physical
            // poles. The query borrows this complex throughout each call.
            *value = unsafe {
                query.covers_point(gometry_spherical_sys::Ray {
                    coordinates: [0.0, 0.0, z],
                })
            }
            .map_err(GeometryErrorKind::native_message)?;
        }
        Ok(covered)
    }

    /// Actual isolated source sites with world hosts and host selection.
    ///
    /// The artificial construction reference is absent from this iterator.
    #[cfg(test)]
    pub(crate) fn isolated_sites(&self) -> impl Iterator<Item = (u32, u32, bool)> + '_ {
        self.cells
            .world
            .point_hosts
            .iter()
            .map(|host| (host.node, host.face, self.face_selected(host.face)))
    }

    /// Borrow an admitted directed world span; its twin differs in the low bit.
    pub(crate) fn span(&self, dart: u32) -> SphericalSourceSpan<'_> {
        debug_assert!((dart as usize) < self.cells.world.darts().len());
        SphericalSourceSpan {
            cells: &self.cells,
            dart,
            #[cfg(test)]
            constraint: self.face_selected(self.cells.left_face(dart))
                != self.face_selected(self.cells.left_face(dart ^ 1)),
            rows: None,
            recipient: None,
        }
    }

    /// Actual canonical images of original root endpoints.
    ///
    /// An edge whose complete interval collapsed retains both endpoint records
    /// even when these node IDs agree. A point root has the same image twice.
    pub(in crate::geometry) fn original_images(&self, root: RootId) -> Option<[u32; 2]> {
        self.cells.original_images(root)
    }

    /// Original native fragments incident to a canonical output site.
    ///
    /// Scratch is reused across sites. Directed native incidences are deduplicated
    /// by original fragment ID, not by XY; distinct original records and source
    /// conditioning intervals survive. This is contributor evidence, not a new
    /// source-parameter accuracy claim. Numerical projection onto an original
    /// normal arc remains Unqualified unless its producer supplies stronger data.
    #[cfg(test)]
    fn node_bindings<'a>(
        &'a self,
        node: u32,
        scratch: &'a mut Vec<u32>,
    ) -> impl Iterator<Item = SphericalSourceBinding<'a>> + 'a {
        self.cells.node_bindings(node, scratch)
    }
}

impl CellTopology for SelectedSphericalComplex {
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

/// One original fragment lent by the selected complex.
///
/// The lifetime binds its root and endpoint-image identities to their owner;
/// no record values have been evaluated or merged.
#[derive(Clone, Copy)]
pub(in crate::geometry) struct SphericalSourceBinding<'a> {
    sources: &'a SourceCatalog,
    fragment: u32,
    source: SourceFragment,
    ends: [u32; 2],
}

impl<'a> SphericalSourceBinding<'a> {
    pub(super) fn from_input(
        sources: &'a SourceCatalog,
        occurrences: &impl super::support::Occurrences,
        fragment: u32,
    ) -> Self {
        let (source, ends) = occurrences.input(fragment);
        Self {
            sources,
            fragment,
            source,
            ends,
        }
    }

    /// Original catalog owned by this binding's construction.
    pub(in crate::geometry) const fn sources(&self) -> &'a SourceCatalog {
        self.sources
    }

    /// Original construction-fragment identity, distinct from root and span IDs.
    pub(in crate::geometry) const fn fragment(&self) -> u32 {
        self.fragment
    }

    /// Original edge or point root in this construction's source catalog.
    pub(in crate::geometry) fn root(&self) -> RootId {
        let index = match self.source() {
            SourceFragment::Edge { source, .. } => source,
            SourceFragment::Point { source } => self.sources.edge_count().wrapping_add(source),
        };
        RootId::from_index(u32::try_from(index).expect("admitted original native source width"))
    }

    /// Original role and conditioning interval, never a constructed edge identity.
    pub(in crate::geometry) const fn source(&self) -> SourceFragment {
        self.source
    }

    /// Original angular eligibility interval, absent for a literal point root.
    ///
    /// Conditioning bounds source eligibility, not inverse-parameter accuracy.
    pub(in crate::geometry) const fn interval(&self) -> Option<[f64; 2]> {
        match self.source() {
            SourceFragment::Edge { section, .. } => Some(section.interval()),
            SourceFragment::Point { .. } => None,
        }
    }

    /// Actual images of this fragment's input endpoints.
    ///
    /// An original endpoint uses its literal record. A conditioning midpoint is
    /// a retained original parameter, not a new original vertex or extra weight.
    pub(in crate::geometry) const fn input_images(&self) -> [u32; 2] {
        self.ends
    }

    /// Actual image of an original edge's prescribed conditioning midpoint.
    ///
    /// Its existence supplies one input-sized geometric event, not a new original
    /// record or a qualification of an angular inverse after native routing.
    pub(in crate::geometry) const fn conditioning_image(&self) -> Option<u32> {
        match self.source() {
            SourceFragment::Edge {
                section: SourceSection::FirstHalf,
                ..
            } => Some(self.input_images()[1]),
            SourceFragment::Edge {
                section: SourceSection::SecondHalf,
                ..
            } => Some(self.input_images()[0]),
            SourceFragment::Edge {
                section: SourceSection::Whole,
                ..
            }
            | SourceFragment::Point { .. } => None,
        }
    }
    /// Original coverage/operand row, never a derived component's label.
    pub(in crate::geometry) fn row(&self) -> usize {
        self.sources.source_row(self.root())
    }
}

/// Directed canonical world span, independent of any local patch port numbering.
#[derive(Clone, Copy)]
pub(crate) struct SphericalSourceSpan<'a> {
    /// External canonical graph and original catalog.
    pub(super) cells: &'a SphericalCells,
    /// Directed world identity, independent of local patch numbering.
    pub(super) dart: u32,
    /// Area selection differs across this span in the borrowing semantic scope.
    #[cfg(test)]
    pub(super) constraint: bool,
    /// Views filter contributors by original closed row support.
    pub(super) rows: Option<&'a RowSupport>,
    /// Original row scope for explicit span subsets.
    pub(super) recipient: Option<usize>,
}

impl<'a> SphericalSourceSpan<'a> {
    /// SAME admitted native homogeneous rays in this dart's traversal order.
    ///
    /// These geometry directions are independent of original Root angular or
    /// ordinate parameters. Borrowers do not reconstruct them from published XY.
    #[cfg(test)]
    pub(in crate::geometry) fn native_rays(&self) -> [[f64; 3]; 2] {
        self.nodes().map(|node| self.cells.node(node).1)
    }

    /// Propose a numerical normalized-linear fraction near a source point.
    ///
    /// The projection uses the actual admitted endpoint rays. It is a sampling
    /// hint, not an original-parameter or nearest-point accuracy certificate.
    pub(in crate::geometry) fn projection_parameter(&self, point: Point) -> Result<f64> {
        let rays = self.nodes().map(|node| self.cells.node(node).1);
        let p = super::publication::site(self.cells.sources.spherical_frame(), point)?.ray;
        Ok(super::points::projection_parameter(rays, p))
    }

    /// Sample the actual admitted native arc, retaining literal endpoint sites.
    ///
    /// Interior parameters are normalized linear ray fractions, not original
    /// angular source parameters. Computational guards have no source records.
    /// Consumers evaluating original fields must retain original root parameters
    /// or explicitly project with the corresponding uncertainty.
    pub(in crate::geometry) fn sample_xy(&self, parameter: f64) -> Result<Point> {
        debug_assert!((0.0..=1.0).contains(&parameter));
        let [start, end] = self.nodes().map(|node| self.cells.node(node));
        if parameter <= 0.0 {
            return Ok(Point::new_raw_xy(start.0[0], start.0[1]));
        }
        if parameter >= 1.0 {
            return Ok(Point::new_raw_xy(end.0[0], end.0[1]));
        }
        // The semantic noder admits non-antipodal endpoint rays independently
        // of chart subdivision. A positive affine combination stays on that
        // same minor arc; angular decoding does not require normalizing its norm.
        let [ax, ay, az] = start.1;
        let [bx, by, bz] = end.1;
        let normal = [[ax, bx], [ay, by], [az, bz]].map(|[a, b]| interpolate_f64(a, b, parameter));
        self.cells
            .sources
            .spherical_frame()
            .point_from_spherical_direction(normal)
    }

    /// Sample a retained interval of this unchanged normalized-linear carrier.
    ///
    /// Both interval endpoints and the local fraction belong to `[0, 1]`.
    /// The interval is a native-carrier restriction, not a qualification of an
    /// inverse parameter on an original field root.
    pub(in crate::geometry) fn sample_interval_xy(
        &self,
        interval: [&crate::geometry::ExactRational; 2],
        parameter: f64,
    ) -> Result<Point> {
        let [from, to] = interval;
        let [low, high] = [from.round()?, to.round()?];
        let native = interpolate_f64(low, high, parameter);
        if native > low.min(high) && native < low.max(high) {
            return self.sample_xy(native);
        }
        // A rounded global fraction can equal an endpoint while its local
        // subcarrier still has representable directions. Combine the same
        // original rays before angular decoding instead of replacing that
        // subcarrier by an endpoint or a chord between rounded angular sites.
        let native = from.try_add(
            &to.try_subtract(from)?
                .try_product(&ExactRational::from_f64(parameter))?,
        )?;
        let (numerator, denominator) = native.components();
        let complement = denominator.try_subtract_ref(numerator)?;
        let [[ax, ay, az], [bx, by, bz]] = self.nodes().map(|node| self.cells.node(node).1);
        let component = |a: f64, b: f64| {
            ExactDyadic::from_f64(a)
                .try_product(&complement)?
                .try_add(ExactDyadic::from_f64(b).try_product(numerator)?)
        };
        let direction = [component(ax, bx)?, component(ay, by)?, component(az, bz)?];
        let scale = direction
            .iter()
            .max_by(|a, b| a.cmp_magnitude(b))
            .expect("a native direction has three components")
            .clone()
            .abs();
        debug_assert!(
            !scale.is_zero(),
            "positive native weights cannot cancel a minor arc"
        );
        let scale = ExactRational::from_dyadic(scale);
        let mut normal = [0.0; 3];
        for (output, component) in normal.iter_mut().zip(direction) {
            *output = ExactRational::from_dyadic(component)
                .try_quotient(&scale)?
                .round()?;
        }
        self.cells
            .sources
            .spherical_frame()
            .point_from_spherical_direction(normal)
    }

    /// Shared span ID and traversal direction; twins differ in their low bit.
    pub(crate) const fn world_dart(&self) -> u32 {
        self.dart
    }

    /// Canonical world nodes in this traversal's order.
    pub(crate) fn nodes(&self) -> [u32; 2] {
        self.cells.dart_nodes(self.dart)
    }

    /// World faces on this traversal's left and right.
    pub(crate) fn faces(&self) -> [u32; 2] {
        self.cells.world.directed_faces(self.dart as usize)
    }

    /// Whether occupied source support changes across the span.
    ///
    /// An artificial cut inside selected support is false. An actual boundary
    /// coincident with a computational cut remains true.
    #[cfg(test)]
    pub(crate) const fn is_constraint(&self) -> bool {
        self.constraint
    }

    /// Original edges, allowed parameter intervals and their traversal alignment.
    ///
    /// Intervals bound source eligibility, not inverse accuracy of noded sites.
    /// Repeated directed native occurrences remain visible for source binding.
    /// Artificial scaffold incidence has no original source contributor.
    /// These are geometric contributors across the owning catalog; recipient
    /// attribute scope remains a separate consumer decision.
    pub(crate) fn eligible_sources(&self) -> impl Iterator<Item = (usize, [f64; 2], bool)> + '_ {
        self.source_bindings().map(|(binding, forward)| {
            (
                binding.root().index(),
                binding
                    .interval()
                    .expect("span contributors are original edge fragments"),
                forward,
            )
        })
    }

    /// Original fragment bindings and traversal alignment on this same span.
    ///
    /// Fragment identities preserve separate conditioning sections and original
    /// occurrences; consumers must not substitute native edge indices for them.
    /// This span's geometric row and recipient scope admits the bindings.
    pub(in crate::geometry) fn source_bindings(
        self,
    ) -> impl Iterator<Item = (SphericalSourceBinding<'a>, bool)> + 'a {
        self.cells
            .support_cells()
            .span_bindings(self.dart)
            .filter(|(binding, _)| matches!(binding.source(), SourceFragment::Edge { .. }))
            .filter(move |(binding, ..)| {
                let row = binding.row();
                self.recipient.is_none_or(|recipient| row == recipient)
                    && self.rows.is_none_or(|rows| {
                        rows.span(row, (self.dart / 2) as usize) != crate::geometry::Loc::Exterior
                    })
            })
    }

    /// Original attribute incidents on this unchanged native carrier.
    ///
    /// Recipient identity remains binding; a cancelled contributor's own row
    /// occupancy does not remove its record at an otherwise selected location.
    pub(in crate::geometry) fn attribute_bindings(
        self,
    ) -> impl Iterator<Item = (SphericalSourceBinding<'a>, bool)> + 'a {
        Self { rows: None, ..self }.source_bindings()
    }
}

impl SphericalCells {
    fn original_binding(&self, fragment: u32) -> SphericalSourceBinding<'_> {
        SphericalSourceBinding::from_input(&self.sources, &self.graph, fragment)
    }

    /// Original construction fragments in their unchanged input namespace.
    pub(super) fn original_bindings(
        &self,
    ) -> impl Iterator<Item = SphericalSourceBinding<'_>> + '_ {
        self.graph
            .input_fragments()
            .iter()
            .enumerate()
            .map(|(fragment, _)| {
                self.original_binding(
                    u32::try_from(fragment).expect("native construction admits fragment width"),
                )
            })
    }

    pub(super) fn node(&self, node: u32) -> ([f64; 2], [f64; 3]) {
        let site = self.admitted_site(node);
        (site.coordinates, site.ray)
    }

    pub(super) fn site_ray(&self, point: Point) -> Result<[f64; 3]> {
        Ok(publication::site(self.sources.spherical_frame(), point)?.ray)
    }

    pub(super) fn original_images(&self, root: RootId) -> Option<[u32; 2]> {
        let source = root.index();
        if source < self.sources.edge_count() {
            self.graph.original_edge_endpoints(source)
        } else {
            self.graph
                .original_point_endpoint(source.wrapping_sub(self.sources.edge_count()))
                .map(|node| [node; 2])
        }
    }

    /// Catalog row identity is independent of derived selection/component IDs.
    pub(super) fn source_row(&self, root: RootId) -> usize {
        self.sources.source_row(root)
    }

    pub(super) fn node_bindings<'a>(
        &'a self,
        node: u32,
        scratch: &'a mut Vec<u32>,
    ) -> impl Iterator<Item = SphericalSourceBinding<'a>> + 'a {
        self.support_cells().node_inputs(node, scratch);
        scratch.sort_unstable();
        scratch.dedup();
        scratch
            .iter()
            .map(|&fragment| self.original_binding(fragment))
    }
}

/// Source meaning of one exact computational port.
#[cfg(test)]
pub(crate) enum SphericalPatchOrigin<'a> {
    /// An unchanged actual native semantic Site.
    Semantic(u32),
    /// A computational station on the named semantic world span.
    Carrier {
        /// Undirected span in the semantic world, not a computational span.
        span: u32,
        /// Execution parameter on the span's canonical even carrier.
        parameter: &'a ExactRational,
    },
    /// Pure chart structure without source or attribute ownership.
    Structural,
}

/// One computational patch side, with optional semantic carrier ownership.
#[cfg(test)]
pub(crate) struct SphericalPatchSpan<'a> {
    complex: &'a SelectedSphericalComplex,
    dart: u32,
}

#[cfg(test)]
impl SphericalPatchSpan<'_> {
    /// Computational twin ID; never substitute it for a semantic source dart.
    #[cfg(test)]
    pub(crate) const fn cut_dart(&self) -> u32 {
        self.dart
    }

    /// Semantic carrier traversal, absent for a purely structural side.
    pub(crate) fn semantic_dart(&self) -> Option<u32> {
        self.complex.cells.computation.span_parents[(self.dart / 2) as usize]
            .map(|(span, reversed)| forward_dart(span) | u32::from(reversed ^ (self.dart & 1 != 0)))
    }

    /// Computational shared ports in this side's direction.
    pub(crate) fn nodes(&self) -> [u32; 2] {
        let computation = &self.complex.cells.computation;
        let mut nodes = computation
            .world
            .span_nodes(&computation.atoms, (self.dart / 2) as usize);
        if self.dart & 1 != 0 {
            nodes.reverse();
        }
        nodes
    }

    /// Execution interval on the canonical even semantic carrier, in side
    /// traversal order. An odd `semantic_dart()` reverses traversal without
    /// changing the carrier's clock. The nodes still own the exact stations.
    pub(crate) fn projective_nominations(&self) -> Option<[&ExactRational; 2]> {
        let computation = &self.complex.cells.computation;
        let atom = computation
            .world
            .span_atom(&computation.atoms, (self.dart / 2) as usize);
        computation
            .atoms
            .occurrences(atom)
            .iter()
            .find_map(|&piece| {
                let piece = computation.subdivision.cut_piece(piece as usize);
                let PieceOrigin::Carrier {
                    interval: [from, to],
                    ..
                } = &piece.origin
                else {
                    return None;
                };
                let [start, end] = piece.ends;
                let reverse = (start > end) ^ (self.dart & 1 != 0);
                Some(if reverse { [to, from] } else { [from, to] })
            })
    }

    pub(crate) fn is_shared_cut(&self) -> bool {
        self.chart_mask().count_ones() > 1
    }

    /// Actual cube charts sharing this computational piece, not its parent span.
    pub(crate) fn chart_mask(&self) -> u16 {
        let computation = &self.complex.cells.computation;
        computation
            .world
            .span_atom(&computation.atoms, (self.dart / 2) as usize)
            .faces
    }

    pub(crate) fn is_constraint(&self) -> bool {
        self.semantic_dart()
            .is_some_and(|dart| self.complex.span(dart).is_constraint())
    }

    #[cfg(test)]
    pub(crate) fn eligible_sources(&self) -> impl Iterator<Item = (usize, [f64; 2], bool)> + '_ {
        self.semantic_dart().into_iter().flat_map(|dart| {
            self.complex
                .span(dart)
                .source_bindings()
                .map(|(binding, forward)| {
                    (
                        binding.root().index(),
                        binding.interval().expect("source span"),
                        forward,
                    )
                })
        })
    }
}

/// One source row's selected support, shared by patch recovery and publication.
pub(in crate::geometry) struct OriginalMeshSelection<'a> {
    pub(in crate::geometry) original: &'a OriginalCells,
    pub(super) rows: RowSupport,
}

impl OriginalMeshSelection<'_> {
    pub(in crate::geometry) fn faces(&self) -> (impl CellTopology + '_, impl Fn(u32) -> bool + '_) {
        (self.original.support_cells(), |face| {
            self.rows.face(0, face)
        })
    }

    pub(in crate::geometry) fn visit_patches(
        &self,
        mut visit: impl FnMut(OriginalMeshPatch<'_>) -> Result<()>,
    ) -> Result<()> {
        let original = self.original;
        for (id, (chart, faces)) in original.atlas.patches().enumerate() {
            let layout = chart.region_layout(faces, |face| {
                self.rows.face(0, original.atlas.semantic_face(face))
            })?;
            visit(OriginalMeshPatch {
                original,
                chart,
                rows: &self.rows,
                axes: original.atlas.patch_axes(id),
                layout,
            })?;
        }
        Ok(())
    }
}

/// One selected cube patch with exact source-bound ports and local boundaries.
pub(in crate::geometry) struct OriginalMeshPatch<'a> {
    original: &'a OriginalCells,
    chart: &'a ChartCells,
    rows: &'a RowSupport,
    axes: CubeBasis,
    layout: SelectedLayout,
}

impl OriginalCells {
    pub(in crate::geometry) fn mesh_frame(&self) -> GeographicFrame {
        self.sources.spherical_frame()
    }

    /// Test orientation before the mesh's angular nominations can change it.
    pub(in crate::geometry) fn mesh_orientation(&self, nodes: [u32; 3]) -> Result<ExactSign> {
        let [a, b, c] = nodes.map(|node| self.atlas.direction(node));
        self.atlas.events().predicates().orientation(a, b, c)
    }

    /// Settle source-row membership once for the lifetime of an output mesh.
    pub(in crate::geometry) fn mesh_selection(&self) -> Result<OriginalMeshSelection<'_>> {
        Ok(OriginalMeshSelection {
            original: self,
            rows: self.support_cells().original_composition(false)?.rows,
        })
    }

    /// Computational corners and carrier cuts do not own a semantic fan.
    pub(in crate::geometry) fn semantic_mesh_node(&self, node: u32) -> Option<u32> {
        match self.atlas.node_origin(node) {
            super::decomposition::CutOrigin::Semantic(site) => Some(*site),
            super::decomposition::CutOrigin::Carrier { .. }
            | super::decomposition::CutOrigin::Corner => None,
        }
    }

    /// Nominate a shared site for drawing, independently of its original incidence.
    pub(in crate::geometry) fn mesh_point(&self, node: u32) -> Result<Point> {
        if let Some(site) = self.semantic_mesh_node(node) {
            let [x, y] = self.node_xy(site)?;
            return Ok(Point::new_raw_xy(x, y));
        }
        let predicates = self.atlas.events().predicates();
        self.sources
            .spherical_frame()
            .point_from_spherical_direction(
                predicates.approximate_direction(self.atlas.direction(node))?,
            )
    }

    /// Check literal boundary coordinates against the exact semantic minor arc.
    pub(in crate::geometry) fn mesh_carrier_contains(
        &self,
        dart: u32,
        point: Point,
    ) -> Result<bool> {
        let cells = self.support_cells();
        let [a, b] = cells.span_nodes((dart / 2) as usize);
        let events = self.atlas.events();
        let predicates = events.predicates();
        let written = predicates.original(self.sources.spherical_frame(), point)?;
        predicates.on_minor_arc(
            events.direction(a),
            events.direction(b),
            Direction::Original(&written),
        )
    }

    pub(in crate::geometry) fn build_xy(shape: &Shape, frame: GeographicFrame) -> Result<Self> {
        Self::build(SourceCatalog::collect(
            TopologyDomain::Spherical(frame),
            std::iter::once(shape),
            CoordinateAxes::XY,
        )?)
    }
}

impl OriginalMeshPatch<'_> {
    pub(in crate::geometry) const fn axes(&self) -> CubeBasis {
        self.axes
    }

    pub(in crate::geometry) const fn predicates(&self) -> &Predicates {
        self.original.atlas.events().predicates()
    }

    pub(in crate::geometry) fn direction(&self, port: u32) -> Direction<'_> {
        self.original.atlas.direction(self.node_id(port))
    }

    /// Shared computational identity, including ports with no semantic event.
    pub(in crate::geometry) fn node_id(&self, port: u32) -> u32 {
        self.chart.world_node(port)
    }

    pub(in crate::geometry) fn boundary_ports(&self) -> impl Iterator<Item = [u32; 2]> + '_ {
        self.boundary_darts().map(|dart| self.ports(dart))
    }

    fn boundary_darts(&self) -> impl Iterator<Item = u32> + '_ {
        let walks = match &self.layout.areal {
            ArealLayout::Boundaries(walks) => walks.as_slice(),
            ArealLayout::Empty => &[],
            ArealLayout::Full => unreachable!("the unselected exterior bounds every cube patch"),
        };
        walks
            .iter()
            .flat_map(|(_, walk)| walk.darts().iter().copied())
    }

    fn ports(&self, dart: u32) -> [u32; 2] {
        let mut ports = self.chart.edge_ports((dart / 2) as usize);
        if dart & 1 != 0 {
            ports.reverse();
        }
        ports
    }

    /// Lend only true selected boundaries for global mesh constraints.
    /// The endpoints are computational IDs in semantic-even order.
    pub(in crate::geometry) fn constraints(&self) -> impl Iterator<Item = (u32, [u32; 2])> + '_ {
        self.boundary_darts().filter_map(|dart| {
            #[expect(
                clippy::indexing_slicing,
                reason = "patch boundary darts name atoms in the ordered patch-edge census"
            )]
            let atom = self.chart.atom_ids[(dart / 2) as usize];
            let ends = self.ports(dart).map(|port| self.node_id(port));
            let (carrier, even_ends) = self.original.atlas.chart_carrier(atom, ends)?;
            let semantic = &self.original.atlas.semantic;
            let left = self.rows.face(0, semantic.dart_at(carrier as usize).face);
            let right = self
                .rows
                .face(0, semantic.dart_at((carrier ^ 1) as usize).face);
            debug_assert!(left, "the patch walk keeps selected support to its left");
            (left && !right).then_some((carrier, even_ends))
        })
    }
}

impl ChartCells {
    /// Walk the selected region of this patch, leaving its planar exterior
    /// unoccupied. The caller translates local world faces to selected source
    /// membership; boundary extraction uses only the already-settled CSR.
    pub(super) fn region_layout(
        &self,
        faces: &[u32],
        selected: impl Fn(u32) -> bool,
    ) -> Result<SelectedLayout> {
        let local = PatchTopology {
            chart: self,
            slots: indexed_edge_slots_with_work(
                &self.edges,
                &self.topology,
                &self.edge_of_slot,
                &mut Unmetered,
            )?,
        };
        Ok(selected_layout(&local, &CellSelection {
            faces: std::iter::once(false)
                .chain(faces.iter().copied().map(selected))
                .collect(),
            spans: vec![false; local.span_count()],
            nodes: vec![false; local.node_count()],
        }))
    }
}

/// Paired-dart access to existing local CSR; only reverse lookup indices are owned.
struct PatchTopology<'a> {
    chart: &'a ChartCells,
    slots: Vec<[u32; 2]>,
}

impl PatchTopology<'_> {
    /// Translate a directed departure slot into its paired patch dart.
    #[expect(
        clippy::indexing_slicing,
        reason = "the chart issues both owner and edge ordinals for every enrolled CSR slot"
    )]
    fn dart(&self, slot: u32) -> u32 {
        let edge = self.chart.edge_of_slot[slot as usize];
        let [first, _] = self.chart.edge_ports(edge as usize);
        let reverse = u32::from(self.chart.topology.owners[slot as usize] != first);
        edge.wrapping_mul(2) | reverse
    }

    /// Resolve a paired dart to the slot of its actual original departure.
    #[expect(
        clippy::indexing_slicing,
        reason = "paired darts index the aligned forward and reverse slot columns built for this patch"
    )]
    fn slot(&self, dart: u32) -> u32 {
        let [first, last] = self.slots[(dart / 2) as usize];
        if dart & 1 == 0 { first } else { last }
    }
}

impl CellTopology for PatchTopology<'_> {
    fn node_count(&self) -> usize {
        self.chart.world_nodes.len()
    }

    fn span_count(&self) -> usize {
        self.chart.edges.len()
    }

    fn face_count(&self) -> usize {
        self.chart.faces.count as usize
    }

    fn span_nodes(&self, span: usize) -> [u32; 2] {
        self.chart.edge_ports(span)
    }

    fn left_face(&self, dart: u32) -> u32 {
        self.chart.local_face_at_slot(self.slot(dart) as usize)
    }

    fn successor(&self, dart: u32) -> u32 {
        self.dart(self.chart.topology.successor_slot(self.slot(dart)))
    }

    fn incident_darts(&self, node: u32) -> impl Iterator<Item = u32> + '_ {
        self.chart
            .topology
            .node_slots(node as usize)
            .map(|slot| self.dart(slot as u32))
    }

    fn isolated_hosts(&self) -> impl Iterator<Item = (u32, u32)> + '_ {
        self.chart.topology.isolated_nodes().map(|node| {
            #[expect(
                clippy::indexing_slicing,
                reason = "local isolated nodes retain component IDs in this chart's host census"
            )]
            let component = self.chart.topology.component_of[node] as usize;
            #[expect(
                clippy::indexing_slicing,
                reason = "each isolated component has one host in the admitting chart"
            )]
            let host = self.chart.faces.component_hosts[component];
            (node as u32, host)
        })
    }
}

#[cfg(test)]
mod tests;
