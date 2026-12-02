//! Selected support indices borrowing one canonical graph and original catalog.
//!
//! Only canonical owners construct these views. Selection owns walks and node
//! IDs, while queries borrow external cell rays, not the temporary view/layout.
//! Derived component labels never become original source rows or root IDs.

use super::cells::SphericalCells;
use super::selected_complex::{SphericalSourceBinding, SphericalSourceSpan};
use crate::error::Result;
use crate::geometry::graph::support::RowSupport;
use crate::geometry::graph::{
    ArealLayout, CellSelection, CellTopology as _, SelectedLayout, selected_layout, selected_lines,
};
use crate::geometry::ordinates::{RootId, RootRequest};
use crate::geometry::sources::{SourceCatalog, SourcePathKind};
use crate::geometry::{
    ChartMetric, CoordinateAxes, GeometryErrorKind, Loc, OverlayOp, Point, SourceArcContext,
};

mod location;
mod walks;
pub(crate) use location::{SphericalLocationIndex, SphericalSourceLocation};
pub(crate) use walks::{
    SphericalSourceWalks, SphericalWalkField, SphericalWalkPosition, SphericalWalkVisit,
};

#[cfg(test)]
mod tests;

/// One semantic selection over borrowed external spherical cells.
///
/// The owned layout is the only retained derived data. Original rows and source
/// identities remain in their original namespaces, including multirow coverage.
pub(crate) struct SelectedSphericalSupport<'a> {
    /// External canonical construction and original source catalog.
    cells: &'a SphericalCells,
    /// Original closed operand-row membership, never derived component labels.
    rows: &'a RowSupport,
    /// Selection indices only; native ray and source storage remain external.
    layout: SelectedLayout,
    /// Original-union geometry versus an explicitly selected span scope.
    sources: SelectionSources,
}

/// Which original sources may supply geometry to this selected view.
#[derive(Clone, Copy)]
enum SelectionSources {
    /// Original closed union support includes collapsed line intervals.
    Union,
    /// Only selected native spans; the recipient remains an original row.
    Spans { recipient: Option<usize> },
}

impl SelectionSources {
    const fn recipient(self) -> Option<usize> {
        match self {
            Self::Union => None,
            Self::Spans { recipient } => recipient,
        }
    }
}

/// Numerical inverse input; native carrier scope nominates original contributors.
#[derive(Clone, Copy)]
enum NativeFieldProbe<'query> {
    /// Existing numerical/native-coordinate proposal without a retained carrier.
    Point(Point),
    /// Homogeneous direction from an actual native location before XY publication.
    Direction(&'query [crate::geometry::ExactDyadic; 3]),
    /// Original source projection with its own pre-publication angular parameter.
    Original {
        source: usize,
        foot: &'query crate::geographic::NormalArcFoot,
    },
}

/// An original line interval whose native endpoint images coincide.
///
/// The fragment's two native endpoint images coincide, but its original source
/// parameters need not. It may be attached to a selected continuation or
/// absorbed into area. It has no native span identity and must not enter a
/// span-filtered or area-boundary search as though it had one.
#[derive(Clone, Copy)]
pub(crate) struct CollapsedSphericalSource<'a> {
    binding: SphericalSourceBinding<'a>,
    node: u32,
}

impl<'a> CollapsedSphericalSource<'a> {
    /// Original catalog binding, retaining its own conditioning interval.
    pub(in crate::geometry) const fn binding(&self) -> SphericalSourceBinding<'a> {
        self.binding
    }

    /// Selected native node containing both actual input-fragment images.
    pub(crate) const fn node(&self) -> u32 {
        self.node
    }
}

impl<'a> SelectedSphericalSupport<'a> {
    /// Owner-only union factory; no arbitrary external layout/cell pairing.
    pub(super) fn union(cells: &'a SphericalCells, rows: &'a RowSupport) -> Self {
        Self {
            cells,
            rows,
            layout: selected_layout(cells, &CellSelection::overlay(rows, OverlayOp::Union)),
            sources: SelectionSources::Union,
        }
    }

    /// Derive all recipient/component layouts in one same-owner graph pass.
    pub(super) fn partition(
        cells: &'a SphericalCells,
        rows: &'a RowSupport,
        owners: &[Option<usize>],
        count: usize,
    ) -> Result<Vec<Self>> {
        if owners.len() != cells.face_count()
            || owners.iter().flatten().any(|&label| label >= count)
        {
            return Err(GeometryErrorKind::message(
                "spherical partition labels must name this owner's faces and admitted components",
            ));
        }
        Ok(cells
            .partition_layouts(owners, count)
            .into_iter()
            .map(|layout| Self {
                cells,
                rows,
                layout,
                sources: SelectionSources::Spans { recipient: None },
            })
            .collect())
    }

    /// Explicit selected native-span subset in an optional original row scope.
    pub(super) fn linework(
        cells: &'a SphericalCells,
        rows: &'a RowSupport,
        recipient: Option<usize>,
        spans: &[usize],
    ) -> Self {
        Self {
            cells,
            rows,
            layout: SelectedLayout {
                areal: ArealLayout::Empty,
                lines: selected_lines(cells, spans),
                points: Vec::new(),
            },
            sources: SelectionSources::Spans { recipient },
        }
    }

    /// Closed selected area, residual curves and isolated points.
    pub(in crate::geometry) const fn layout(&self) -> &SelectedLayout {
        &self.layout
    }

    /// Return derived indices to the same canonical owner for publication.
    /// This is not a constructor accepting an arbitrary external layout.
    #[cfg(test)]
    pub(super) fn into_layout(self) -> SelectedLayout {
        self.layout
    }

    /// Select occupied area boundaries alone, without rebuilding their graph.
    ///
    /// Residual curves/points are excluded. Full and Empty both have empty
    /// areal boundary; original catalog identities and external rays are retained.
    #[cfg(test)]
    pub(crate) fn area_boundary(mut self) -> Self {
        self.layout.lines = match std::mem::replace(&mut self.layout.areal, ArealLayout::Empty) {
            ArealLayout::Boundaries(walks) => walks.into_iter().map(|(_, walk)| walk).collect(),
            ArealLayout::Empty | ArealLayout::Full => Vec::new(),
        };
        self.layout.points.clear();
        self.sources = SelectionSources::Spans {
            recipient: self.sources.recipient(),
        };
        self
    }

    /// Native angular frame of the original source scope, not a measuring radius.
    pub(crate) fn frame(&self) -> crate::geographic::GeographicFrame {
        self.cells.sources.spherical_frame()
    }

    /// Original source catalog; component labels never retag these rows.
    pub(in crate::geometry) const fn sources(&self) -> &'a SourceCatalog {
        &self.cells.sources
    }

    /// Original input-fragment labels, including fragments collapsed to nodes.
    /// This does not imply geometric selection or attribute eligibility.
    pub(in crate::geometry) fn original_bindings(
        &self,
    ) -> impl Iterator<Item = SphericalSourceBinding<'a>> + '_ {
        self.cells.original_bindings().filter(move |binding| {
            self.sources
                .recipient()
                .is_none_or(|row| binding.row() == row)
        })
    }

    /// Original logical sites in closed selected support, before dimensional
    /// absorption. Generated cuts and noding events never supply feature sites.
    /// Ordinate resolution retains all incident original records at each site.
    pub(in crate::geometry) fn original_feature_sites(
        &self,
        axes: CoordinateAxes,
        context: &SourceArcContext<'_, '_>,
    ) -> Result<Vec<Point>> {
        self.resolve_sites(&self.original_feature_nodes(), axes, None, context)
    }

    /// An attained original-site contact with a nonincident retained edge.
    /// Original input images, not generated span endpoint records, establish
    /// incidence. This also preserves node-field precedence at zero clearance.
    pub(in crate::geometry) fn original_feature_contact(
        &self,
        axes: CoordinateAxes,
        context: &SourceArcContext<'_, '_>,
    ) -> Result<Option<Point>> {
        let original = self.original_feature_nodes();
        for span in self.spans() {
            for node in span.nodes() {
                if original.binary_search(&node).is_err() {
                    continue;
                }
                if span.eligible_sources().any(|(source, ..)| {
                    let root =
                        RootId::from_index(u32::try_from(source).expect("native root width"));
                    self.original_images(root)
                        .is_some_and(|ends| !ends.contains(&node))
                }) {
                    let point = self
                        .resolve_sites(&[node], axes, None, context)?
                        .into_iter()
                        .next()
                        .expect("one original site resolves one point");
                    return Ok(Some(point));
                }
            }
        }
        Ok(None)
    }

    fn original_feature_nodes(&self) -> Vec<u32> {
        let mut nodes = Vec::new();
        self.cells.for_each_original_vertex(|node, _| {
            if self.sources.recipient().map_or_else(
                || {
                    (0..self.sources().row_count)
                        .any(|row| self.rows.node(row, node as usize) != Loc::Exterior)
                },
                |row| self.rows.node(row, node as usize) != Loc::Exterior,
            ) {
                nodes.push(node);
            }
        });
        // The native construction owns model identity, including seam/pole
        // aliases. Sorting only de-duplicates original images, never adds one.
        nodes.sort_unstable();
        nodes.dedup();
        nodes
    }

    /// Native coordinates and the identical admitted ray for an owned node ID.
    pub(crate) fn node(&self, node: u32) -> ([f64; 2], [f64; 3]) {
        self.cells.node(node)
    }

    /// Size of this owner's canonical node namespace.
    pub(crate) fn node_count(&self) -> usize {
        self.cells.node_count()
    }

    /// Endpoints of a directed dart belonging to this owner's selected layout.
    pub(in crate::geometry) fn dart_nodes(&self, dart: u32) -> [u32; 2] {
        self.cells.dart_nodes(dart)
    }

    /// Encode a point with this same construction's admitted native codec.
    pub(crate) fn site_ray(&self, point: Point) -> Result<[f64; 3]> {
        self.cells.site_ray(point)
    }

    /// Actual endpoint images in the original root namespace of these cells.
    pub(in crate::geometry) fn original_images(&self, root: RootId) -> Option<[u32; 2]> {
        self.cells.original_images(root)
    }

    /// Original catalog row of a root owned by these external cells.
    pub(in crate::geometry) fn source_row(&self, root: RootId) -> usize {
        self.cells.source_row(root)
    }

    /// Selected boundaries followed by residual lines, using the original graph.
    /// Original contributors outside their own closed row support are excluded.
    pub(crate) fn spans(&self) -> impl Iterator<Item = SphericalSourceSpan<'a>> + '_ {
        let boundaries = match &self.layout.areal {
            ArealLayout::Boundaries(walks) => walks.as_slice(),
            ArealLayout::Full | ArealLayout::Empty => &[],
        };
        boundaries
            .iter()
            .flat_map(|(_, walk)| walk.darts().iter().copied().map(|dart| (dart, true)))
            .chain(
                self.layout
                    .lines
                    .iter()
                    .flat_map(|walk| walk.darts().iter().copied().map(|dart| (dart, false))),
            )
            .map(|(dart, constraint)| {
                #[cfg(not(test))]
                let _ = constraint;
                SphericalSourceSpan {
                    cells: self.cells,
                    dart,
                    #[cfg(test)]
                    constraint,
                    rows: Some(self.rows),
                    recipient: self.sources.recipient(),
                }
            })
    }

    /// Original Point components in this closed union, including absorbed nodes.
    ///
    /// A rounded direction can meet native linework while the original site
    /// remains distinct. Own-row closed membership supplies eligibility; native
    /// dimensional absorption does not replace the original point's position.
    /// Explicit native-span and boundary views decline these original sites.
    pub(crate) fn original_sites(&self) -> Option<Vec<(u32, Point)>> {
        if !matches!(self.sources, SelectionSources::Union) {
            return None;
        }
        if self.cells.sources.points.is_empty() {
            return Some(Vec::new());
        }
        let mut sites = Vec::new();
        for binding in self.cells.original_bindings() {
            let super::graph::SourceFragment::Point { source } = binding.source() else {
                continue;
            };
            let [node, _] = binding.input_images();
            if self.rows.node(binding.row(), node as usize) != Loc::Exterior {
                sites.push((node, self.cells.sources.admitted_point_record(source).point));
            }
        }
        Some(sites)
    }

    /// Whether this node is an actual selected isolated native point primitive.
    ///
    /// Original sites absorbed by native spans or area do not acquire native
    /// point authority. Union layouts enumerate isolated node IDs in order.
    pub(crate) fn has_native_point(&self, node: u32) -> bool {
        match self.sources {
            SelectionSources::Union => self.layout.points.binary_search(&node).is_ok(),
            SelectionSources::Spans { .. } => self.layout.points.contains(&node),
        }
    }

    /// Original line intervals with coincident native input images.
    ///
    /// Only original Union views admit these intervals. Traverse input fragments
    /// once, including those whose node is absorbed by a continuation or area.
    /// Ring fragments are attribute incidents, not geometric line contributors.
    pub(crate) fn collapsed_sources(&self) -> Vec<CollapsedSphericalSource<'a>> {
        if !matches!(self.sources, SelectionSources::Union) {
            return Vec::new();
        }
        let mut sources = Vec::new();
        for binding in self.cells.original_bindings() {
            let super::graph::SourceFragment::Edge { source, .. } = binding.source() else {
                continue;
            };
            let (_, path) = self
                .cells
                .sources
                .original_edge_path(source)
                .expect("original fragment root");
            if !matches!(path.kind, SourcePathKind::Line { .. }) {
                continue;
            }
            let [node, last] = binding.input_images();
            if node == last && self.rows.node(binding.row(), node as usize) != Loc::Exterior {
                sources.push(CollapsedSphericalSource { binding, node });
            }
        }
        sources
    }

    /// Resolve a numerical sample on a selected collapsed line interval.
    ///
    /// Coincident original arcs contribute together, including coordinate-proven
    /// halves, reversed and longitude-alias spellings. A shared rounded native
    /// node alone never adds another root. Actual retained controls preserve
    /// their source parameter; a numerical inverse remains unqualified even
    /// when it rounds to a control.
    pub(in crate::geometry) fn resolve_collapsed_sample<M: ChartMetric>(
        &self,
        original: &CollapsedSphericalSource<'a>,
        parameter: &crate::geometry::ExactRational,
        point: Point,
        origin: crate::geometry::PointEdgeSampleOrigin,
        axes: CoordinateAxes,
        context: &SourceArcContext<'_, '_, M>,
    ) -> Result<Point> {
        use crate::geometry::ExactRational;
        use crate::geometry::ordinates::SourceParameterUncertainty;
        debug_assert!(matches!(self.sources, SelectionSources::Union));
        debug_assert!(std::ptr::eq(original.binding().sources(), self.sources()));
        if !axes.has_z() && !axes.has_m() {
            return Ok(point.to_xy());
        }
        let sources = self.sources();
        let source = original.binding().root().index();
        let (_, path) = sources
            .original_edge_path(original.binding().root().index())
            .expect("an original line binding retains its path");
        let [first, last] = path.edge_points(source);
        let frame = self.frame();
        let retained_parameter = match origin {
            crate::geometry::PointEdgeSampleOrigin::Start => {
                original.binding().interval().map(|interval| interval[0])
            },
            crate::geometry::PointEdgeSampleOrigin::End => {
                original.binding().interval().map(|interval| interval[1])
            },
            crate::geometry::PointEdgeSampleOrigin::Interior => None,
        };
        let parameter =
            retained_parameter.map_or_else(|| parameter.clone(), ExactRational::from_f64);
        let original_control = match retained_parameter.map(f64::to_bits) {
            Some(bits) if bits == 0.0_f64.to_bits() => Some(first),
            Some(bits) if bits == 1.0_f64.to_bits() => Some(last),
            _ => None,
        };
        let axis_sample: Option<crate::geographic::NormalAxisSample> =
            crate::geographic::NormalArc::axis_sample(frame, [first, last], &parameter)?;
        let [low, high] = original
            .binding()
            .interval()
            .expect("a collapsed original line retains its interval");
        let named_position = retained_parameter.is_some()
            || parameter.try_cmp(&ExactRational::from_f64(low))?.is_gt()
                && parameter.try_cmp(&ExactRational::from_f64(high))?.is_lt();
        let source_site = if original_control.is_some() {
            original_control
        } else if frame.same_spherical_site(first, last)? {
            Some(first)
        } else if named_position && let Some(sample) = &axis_sample {
            let sample = sample.publish()?;
            sample.publication_angle.is_zero().then_some(sample.point)
        } else if named_position && parameter.try_cmp(&ExactRational::from_f64(0.5))?.is_eq() {
            crate::geographic::NormalArc::native_midpoint(frame, [first, last])?
                .filter(|sample| sample.publication_angle.is_zero())
                .map(|sample| sample.point)
        } else {
            None
        };
        let mut requests = Vec::new();
        let mut scratch = Vec::new();
        let mut work = crate::work::Unmetered;
        // The retained line capability establishes geometric eligibility.
        // Aggregate attribute scope includes incident cancelled records from
        // other rows too; their own selected occupancy is not a field gate.
        for binding in self.cells.node_bindings(original.node(), &mut scratch) {
            let root = binding.root();
            if let super::graph::SourceFragment::Point { source } = binding.source() {
                if let Some(control) = source_site
                    && frame
                        .same_spherical_site(control, sources.admitted_point_record(source).point)?
                {
                    requests.push(RootRequest::new_with_work(
                        root,
                        ExactRational::zero(),
                        &mut work,
                    )?);
                }
                continue;
            }
            let (_, path) = sources
                .original_edge_path(root.index())
                .expect("original edge");
            let [candidate_first, candidate_last] = path.edge_points(root.index());
            let [at_first, at_last] = match source_site {
                Some(control) => [
                    frame.same_spherical_site(control, candidate_first)?,
                    frame.same_spherical_site(control, candidate_last)?,
                ],
                None => [false; 2],
            };
            let mapped = if at_first {
                ExactRational::zero()
            } else if at_last {
                ExactRational::one()
            } else if frame.same_spherical_site(first, candidate_first)?
                && frame.same_spherical_site(last, candidate_last)?
            {
                parameter.clone()
            } else if frame.same_spherical_site(first, candidate_last)?
                && frame.same_spherical_site(last, candidate_first)?
            {
                ExactRational::one().try_subtract(&parameter)?
            } else if let Some(control) = source_site {
                match crate::geographic::NormalArc::axis_position(
                    frame,
                    [candidate_first, candidate_last],
                    control,
                )? {
                    crate::geographic::NormalAxisPosition::Parameter(parameter) => parameter,
                    crate::geographic::NormalAxisPosition::Outside
                    | crate::geographic::NormalAxisPosition::Unsupported => continue,
                }
            } else if let Some(sample) = &axis_sample
                && !frame.same_spherical_site(candidate_first, candidate_last)?
                && let Some(mapped) = sample.parameter_on([candidate_first, candidate_last])?
            {
                mapped
            } else if let Some(mapped) = crate::geographic::NormalArc::midpoint_subarc_parameter(
                frame,
                [first, last],
                &parameter,
                [candidate_first, candidate_last],
            )? {
                mapped
            } else {
                continue;
            };
            let [low, high] = binding.interval().expect("line binding interval");
            // A constant original edge contributes both vertex records, not
            // just the first endpoint encountered at their shared site.
            for mapped in [Some(mapped), (at_first && at_last).then(ExactRational::one)]
                .into_iter()
                .flatten()
            {
                if mapped.try_cmp(&ExactRational::from_f64(low))?.is_lt()
                    || mapped.try_cmp(&ExactRational::from_f64(high))?.is_gt()
                {
                    continue;
                }
                let parameter = mapped;
                requests.push(if retained_parameter.is_some() || at_first || at_last {
                    RootRequest::new_with_work(root, parameter, &mut work)?
                } else {
                    RootRequest::projected_with_work(
                        root,
                        parameter,
                        SourceParameterUncertainty::Unqualified,
                        &mut work,
                    )?
                });
            }
        }
        drop(axis_sample);
        drop(scratch);
        self.resolve_original_requests(point, axes, requests, context)
    }

    /// Resolve fields at a genuine original site represented by this native node.
    ///
    /// The caller retains the original point, rather than deriving it from the
    /// node's encoded direction. Other records at the same rounded node only
    /// contribute when original-coordinate incidence is established. Attribute
    /// scope includes cancelled incidents; recipient scope remains row-bound.
    pub(in crate::geometry) fn resolve_original_site<M: ChartMetric>(
        &self,
        node: u32,
        point: Point,
        axes: CoordinateAxes,
        context: &SourceArcContext<'_, '_, M>,
    ) -> Result<Point> {
        let mut scratch = Vec::new();
        self.resolve_original_site_bindings(
            self.cells.node_bindings(node, &mut scratch),
            point,
            axes,
            context,
        )
    }

    /// Resolve fields at a point already proven to belong to original support.
    ///
    /// Coordinate incidence, not the point's rounded native ray, nominates
    /// contributors. This admits no geometry and creates no native location.
    pub(in crate::geometry) fn resolve_original_point<M: ChartMetric>(
        &self,
        point: Point,
        axes: CoordinateAxes,
        context: &SourceArcContext<'_, '_, M>,
    ) -> Result<Point> {
        self.resolve_original_site_bindings(self.cells.original_bindings(), point, axes, context)
    }

    /// Resolve coordinate-proven original incidents within one candidate scope.
    fn resolve_original_site_bindings<'binding, M: ChartMetric>(
        &self,
        bindings: impl IntoIterator<Item = SphericalSourceBinding<'binding>>,
        point: Point,
        axes: CoordinateAxes,
        context: &SourceArcContext<'_, '_, M>,
    ) -> Result<Point> {
        use crate::geometry::ExactRational;
        use crate::geometry::ordinates::SourceParameterUncertainty;

        if !axes.has_z() && !axes.has_m() {
            return Ok(point.to_xy());
        }
        let sources = self.sources();
        let frame = self.frame();
        let mut requests = Vec::new();
        let mut work = crate::work::Unmetered;
        for binding in bindings {
            if self
                .sources
                .recipient()
                .is_some_and(|row| binding.row() != row)
            {
                continue;
            }
            let root = binding.root();
            if let super::graph::SourceFragment::Point { source } = binding.source() {
                if frame.same_spherical_site(point, sources.admitted_point_record(source).point)? {
                    requests.push(RootRequest::new_with_work(
                        root,
                        ExactRational::zero(),
                        &mut work,
                    )?);
                }
                continue;
            }
            let (_, path) = sources
                .original_edge_path(root.index())
                .expect("original edge");
            let source = path.edge_points(root.index());
            let first = frame.same_spherical_site(point, source[0])?;
            let last = frame.same_spherical_site(point, source[1])?;
            let parameters = if first || last {
                [
                    first.then(ExactRational::zero),
                    last.then(ExactRational::one),
                ]
            } else {
                let parameter =
                    match crate::geographic::NormalArc::axis_position(frame, source, point)? {
                        crate::geographic::NormalAxisPosition::Parameter(parameter) => {
                            Some(parameter)
                        },
                        crate::geographic::NormalAxisPosition::Outside
                        | crate::geographic::NormalAxisPosition::Unsupported => None,
                    };
                [parameter, None]
            };
            let [low, high] = binding.interval().expect("edge fragment interval");
            for parameter in parameters.into_iter().flatten() {
                if parameter.try_cmp(&ExactRational::from_f64(low))?.is_lt()
                    || parameter.try_cmp(&ExactRational::from_f64(high))?.is_gt()
                {
                    continue;
                }
                requests.push(if first || last {
                    RootRequest::new_with_work(root, parameter, &mut work)?
                } else {
                    RootRequest::projected_with_work(
                        root,
                        parameter,
                        SourceParameterUncertainty::Unqualified,
                        &mut work,
                    )?
                });
            }
        }
        self.resolve_original_requests(point, axes, requests, context)
    }

    /// Resolve original attributes at an actual native source primitive.
    ///
    /// The retained location supplies incidence and its exact carrier weights
    /// supply the numerical direction before XY publication. Even an inverse
    /// of zero or one remains unqualified. All original incidents on its carrier
    /// participate, including different endpoint pairs and cancelled rows within
    /// source scope.
    pub(in crate::geometry) fn resolve_source_location<M: ChartMetric>(
        &self,
        location: &SphericalSourceLocation<'a>,
        axes: CoordinateAxes,
        context: &SourceArcContext<'_, '_, M>,
    ) -> Result<Point> {
        debug_assert!(std::ptr::eq(location.sources(), self.sources()));
        let point = location.point_xy()?;
        if !axes.has_z() && !axes.has_m() {
            return Ok(point.to_xy());
        }
        if let Some(node) = location.node() {
            return Ok(self
                .resolve_sites(&[node], axes, None, context)?
                .into_iter()
                .next()
                .expect("one native location yields one point"));
        }
        let SphericalSourceLocation::SpanInterior(interior) = location else {
            unreachable!("a source location without a node is a carrier interior")
        };
        let direction = location.field_direction()?;
        self.resolve_span_field_probe(
            interior.span(),
            point,
            NativeFieldProbe::Direction(&direction),
            axes,
            context,
        )
    }

    /// Resolve numerical field inverses within an actual native carrier's scope.
    ///
    /// `span` supplies original incidence; `point` is only a numerical inverse
    /// proposal and output position. It is never re-admitted as an endpoint or
    /// used to nominate contributors. Interior requests remain unqualified.
    pub(in crate::geometry) fn resolve_span_fields<M: ChartMetric>(
        &self,
        span: SphericalSourceSpan<'a>,
        point: Point,
        axes: CoordinateAxes,
        context: &SourceArcContext<'_, '_, M>,
    ) -> Result<Point> {
        self.resolve_span_field_probe(span, point, NativeFieldProbe::Point(point), axes, context)
    }

    /// Resolve a projected original source without replacing its retained parameter.
    ///
    /// The actual selected carrier still supplies the contributor scope. Other
    /// incident originals use the foot's homogeneous direction, never its emitted
    /// XY, and every inverse remains unqualified.
    pub(in crate::geometry) fn resolve_span_projection<M: ChartMetric>(
        &self,
        span: SphericalSourceSpan<'a>,
        source: usize,
        foot: &crate::geographic::NormalArcFoot,
        axes: CoordinateAxes,
        context: &SourceArcContext<'_, '_, M>,
    ) -> Result<Point> {
        self.resolve_span_field_probe(
            span,
            foot.point,
            NativeFieldProbe::Original { source, foot },
            axes,
            context,
        )
    }

    /// Evaluate all actual carrier incidents using one unqualified inverse input.
    fn resolve_span_field_probe<M: ChartMetric>(
        &self,
        span: SphericalSourceSpan<'a>,
        point: Point,
        probe: NativeFieldProbe<'_>,
        axes: CoordinateAxes,
        context: &SourceArcContext<'_, '_, M>,
    ) -> Result<Point> {
        use crate::geometry::ExactRational;
        use crate::geometry::ordinates::SourceParameterUncertainty;
        debug_assert!(std::ptr::eq(&raw const span.cells.sources, self.sources()));
        if !axes.has_z() && !axes.has_m() {
            return Ok(point.to_xy());
        }
        let sources = self.sources();
        let frame = self.frame();
        let mut requests = Vec::new();
        let mut work = crate::work::Unmetered;
        for (binding, _) in span.attribute_bindings() {
            if self
                .sources
                .recipient()
                .is_some_and(|row| binding.row() != row)
            {
                continue;
            }
            let root = binding.root();
            let (_, path) = sources
                .original_edge_path(root.index())
                .expect("a native span contributor retains an original edge");
            let source = path.edge_points(root.index());
            let interval = binding
                .interval()
                .expect("a native span retains an edge fragment");
            let parameter = match crate::geographic::NormalArc::from_admitted(frame, &source)? {
                Some(curve) => match probe {
                    NativeFieldProbe::Point(point) => {
                        curve.project_native_unqualified(frame, source, point, interval)?
                    },
                    NativeFieldProbe::Direction(direction) => {
                        curve.project_direction_unqualified(frame, source, direction, interval)?
                    },
                    NativeFieldProbe::Original {
                        source: original,
                        foot,
                    } => {
                        if root.index() == original {
                            foot.parameter.clone()
                        } else {
                            curve.project_direction_unqualified(
                                frame,
                                source,
                                &foot.direction,
                                interval,
                            )?
                        }
                    },
                },
                None => ExactRational::from_f64(interval[0]),
            };
            requests.push(RootRequest::projected_with_work(
                root,
                parameter,
                SourceParameterUncertainty::Unqualified,
                &mut work,
            )?);
        }
        self.resolve_original_requests(point, axes, requests, context)
    }

    /// Evaluate one already-scoped original request row at its geometric position.
    fn resolve_original_requests<M: ChartMetric>(
        &self,
        point: Point,
        axes: CoordinateAxes,
        requests: Vec<RootRequest>,
        context: &SourceArcContext<'_, '_, M>,
    ) -> Result<Point> {
        use crate::geometry::ordinates::{RequestRowInput, resolve_request_rows};
        let resolved = resolve_request_rows(
            &[RequestRowInput { axes, requests }],
            self.sources(),
            context.metric_access(),
            &mut crate::work::Unmetered,
        )?;
        let [value] = resolved.as_slice() else {
            unreachable!("one sample request yields one ordinate result")
        };
        Ok(Point::new_raw_axes(
            point.x,
            point.y,
            crate::geometry::ZOrdinate(value.z_value()),
            crate::geometry::MOrdinate(value.m_value()),
        ))
    }

    /// Original contributors in this node's closed source-row support.
    /// Row identity and endpoint/inverse qualification are not reconstructed.
    pub(in crate::geometry) fn node_bindings<'b>(
        &'b self,
        node: u32,
        scratch: &'b mut Vec<u32>,
    ) -> impl Iterator<Item = SphericalSourceBinding<'b>> + 'b {
        self.cells
            .node_bindings(node, scratch)
            .filter(move |binding| {
                self.sources
                    .recipient()
                    .is_none_or(|row| binding.row() == row)
                    && self.rows.node(binding.row(), node as usize) != Loc::Exterior
            })
    }

    /// Resolve attributes with the original recipient namespace, if supplied.
    /// XY-only positions still come directly from the same admitted native sites.
    /// Selected identity owns site admission; row occupancy does not veto an
    /// incident record after source and recipient scope have been applied.
    pub(crate) fn resolve_sites<M: ChartMetric>(
        &self,
        nodes: &[u32],
        axes: CoordinateAxes,
        recipient: Option<usize>,
        context: &SourceArcContext<'_, '_, M>,
    ) -> Result<Vec<Point>> {
        self.cells.resolve_sites(
            nodes,
            axes,
            |_node, row| {
                self.sources
                    .recipient()
                    .is_none_or(|recipient| row == recipient)
                    && recipient.is_none_or(|recipient| row == recipient)
            },
            context,
        )
    }

    /// Native preparation copies selected IDs, borrowing only external rays.
    /// The query can survive this view and its owned layout being dropped.
    pub(crate) fn selected_query(&self) -> Result<gometry_spherical_sys::SelectedQuery<'a>> {
        // SAFETY: private factories derive the layout from these exact cells;
        // area_boundary only transfers its admitted boundary IDs to linework.
        // Native preparation copies IDs and borrows only external cell rays.
        unsafe { self.cells.query_layout(&self.layout, false) }
    }

    /// Occupied area only, retaining the same external ray lifetime.
    pub(crate) fn selected_area_query(&self) -> Result<gometry_spherical_sys::SelectedQuery<'a>> {
        // SAFETY: the private same-owner layout has admitted closed boundaries.
        // Omitting residual lower dimensions preserves native selection validity.
        unsafe { self.cells.query_layout(&self.layout, true) }
    }
}
