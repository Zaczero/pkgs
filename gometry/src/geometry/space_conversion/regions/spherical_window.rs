//! Native spherical source restrictions before target coordinate execution.
//!
//! Native contacts subdivide the unchanged spherical drawing. A computational
//! chart assignment must preserve its complete face, fan and host correspondence
//! and the known window intervals. Issuing side roles nominate restricted literal
//! ports independently of original record evaluation; Q's transparent codec cuts
//! are never source events.

use std::collections::BTreeMap;
use std::ops::ControlFlow;
use std::sync::Arc;

use super::sampling::SourceSiteSampler as _;
use super::source_location::SourceSampleParameter;
use super::source_view::OriginalNativeInterval;
use super::{
    ConversionPrecision, MappedAssignment, MappedRegion, PublicationCause, RefinementGoal,
    RegionAccounts, RegionReference, RegionSource,
};
use crate::crs::GeodesicMetric;
use crate::error::{ResourceError, Result};
use crate::geographic::{GeographicFrame, QuotientVertex};
use crate::geometry::embedding_completion::areal::ProofSpan;
use crate::geometry::embedding_completion::mapped::GeographicAdmission;
use crate::geometry::embedding_completion::rounding::RoundedCells;
use crate::geometry::graph::support::PolygonFaces;
use crate::geometry::graph::{
    ArealLayout, CellSelection, CellTopology, SelectedLayout, selected_layout, try_forward_dart,
};
use crate::geometry::ordinates::{RequestRowInput, RootId, RootRequest};
use crate::geometry::sources::{OriginalScope, SourceCatalog};
use crate::geometry::topology::{
    MappedAttempt, MappedEdge, MappedPort, MappedQCandidate, MappedSampleRequest,
    RetainedSphericalSource, SphericalCarrierStation,
};
use crate::geometry::{
    Bounds, CoordinateAxes, ExactRational, GeometryErrorKind, Point, SourceArcContext, XY,
    interpolate_f64, same_topological_coordinate,
};
use crate::work::Unmetered;

mod current;
mod drawing;
mod stations;
pub(super) use current::CurrentSourceDrawing;
use drawing::GuardPort;
pub(super) use drawing::WindowDrawing;

/// Native-local ray sampling behind a supplied literal input, not its chart chord.
///
/// Construction uses `MappedRegion::native_source_chart`, which establishes
/// Native sampling before refinement. These limits never denote Root fractions.
struct NativeInterval {
    span: usize,
    parameters: [super::source_location::SourceSampleParameter; 2],
    /// A fresh current-window cut owns settled bounds independently of sampling.
    /// An inherited input instead lends its exact bounds through the base drawing.
    retained: Option<super::source_view::OriginalNativeInterval>,
}

struct StagedInput {
    nodes: [u32; 2],
    native: Option<NativeInterval>,
    faces: [Option<u32>; 2],
    selected: bool,
}

/// A bounded face lacks source authority, or two retained sides disagree about it.
enum WindowAncestryIssue {
    Conflicting,
    Missing,
}

/// Source support labels admitted against one window's planar incidence.
struct WindowLabels {
    parents: Vec<Option<u32>>,
    spans: Vec<bool>,
}

impl WindowLabels {
    /// Carry directed input face ancestry and closed span support in one pass.
    /// The planar exterior has no original ancestor. Only an areal restriction
    /// requires every bounded face to have one.
    #[expect(
        clippy::indexing_slicing,
        reason = "the window diagram was built from these staged inputs and issues the face slots it labels"
    )]
    fn inherit(
        cells: &RoundedCells,
        inputs: &[StagedInput],
        require_parents: bool,
    ) -> std::result::Result<Self, WindowAncestryIssue> {
        let mut parents = vec![None; cells.face_count()];
        let mut spans = Vec::with_capacity(cells.span_count());
        for (span, contributions) in cells.span_input_rows().enumerate() {
            // IndexedTopology admission established room for both darts in u32.
            let dart = (span as u32).wrapping_mul(2);
            let mut selected = false;
            for item in contributions {
                let input = &inputs[item.input];
                selected |= input.selected;
                let mut sides = input.faces;
                if item.reversed {
                    sides.reverse();
                }
                for (dart, parent) in [dart, dart ^ 1].into_iter().zip(sides) {
                    let face = cells.left_face(dart);
                    if face != 0
                        && let Some(parent) = parent
                    {
                        let previous = &mut parents[face as usize];
                        if previous.is_some_and(|old| old != parent) {
                            return Err(WindowAncestryIssue::Conflicting);
                        }
                        *previous = Some(parent);
                    }
                }
            }
            spans.push(selected);
        }
        if require_parents && parents.iter().skip(1).any(Option::is_none) {
            return Err(WindowAncestryIssue::Missing);
        }
        Ok(Self { parents, spans })
    }
}

/// Retained native geometry after source faces and closure have been sewn.
struct Input {
    nodes: [u32; 2],
    native: Option<NativeInterval>,
}

/// One admitted source site and its original record requests.
struct Site {
    point: Point,
    requests: RequestRowInput,
    origin: SiteOrigin,
    /// Same source site across its prescribed longitude-bank coordinate ports.
    physical: usize,
}

/// Exact source-cell ancestry before the source chart is serialized.
#[derive(Clone)]
enum SiteOrigin {
    /// Existing port of the retained source drawing.
    Node(u32),
    /// Generated site with one source receipt from its owning base span.
    Span {
        span: usize,
        receipt: SpanSiteReceipt,
    },
    /// Source-free closure hosted by this original native face.
    Guard { face: u32 },
}

/// The authority retained at one generated source-window site.
#[derive(Clone)]
enum SpanSiteReceipt {
    /// Sample on the issuing image's declared parameter clock.
    Sample {
        sampling: super::SpanSampling,
        parameter: super::source_location::SourceSampleParameter,
    },
    /// Exact native contact; no numerical sampler parameter is needed here.
    Station(SphericalCarrierStation),
}

/// Borrow the initial map's ancestry until restriction actually retains a port.
#[derive(Clone, Copy)]
enum PortOrigin<'a> {
    /// Port inherited from a current source node.
    Node(u32),
    /// Sample on a current span in that span's declared clock.
    Sample {
        span: usize,
        sampling: super::SpanSampling,
        parameter: &'a super::source_location::SourceSampleParameter,
    },
}

impl PortOrigin<'_> {
    /// Own the receipt only when a port is first interned in the restriction.
    fn retain(self) -> SiteOrigin {
        match self {
            Self::Node(node) => SiteOrigin::Node(node),
            Self::Sample {
                span,
                sampling,
                parameter,
            } => SiteOrigin::Span {
                span,
                receipt: SpanSiteReceipt::Sample {
                    sampling,
                    parameter: parameter.clone(),
                },
            },
        }
    }
}

/// Physical identity and closure are needed only while the restriction is sewn.
struct StagedSite {
    site: Site,
    selected: bool,
}

/// Interned window sites before sewing assigns any native representatives.
#[derive(Default)]
struct WindowSites {
    rows: Vec<StagedSite>,
    by_xy: BTreeMap<(u64, u64), u32>,
}

/// A bounded source image retaining the sole original spherical authority.
pub(in crate::geometry::space_conversion) struct SphericalWindowSource {
    /// Immutable native sampler, independently of later selected-domain cuts.
    source: WindowDrawing,
    /// Current closed native geometry domain. Every replacement intersects this
    /// authority; the base drawing's older windows cannot restore excluded fill.
    /// Original field-input spellings retain their separate sampler authority.
    domains: Vec<Bounds>,
    cells: RoundedCells,
    sites: Vec<Site>,
    inputs: Vec<Input>,
    /// Original open-face ancestry; the new planar exterior has no parent.
    parents: Vec<Option<u32>>,
    /// Closed selected native intervals before dimensional absorption.
    spans: Vec<bool>,
    /// Closed selected native sites before dimensional absorption.
    nodes: Vec<bool>,
    /// Whether both prescribed longitude banks survive the requested windows.
    both_banks: bool,
}

impl SphericalWindowSource {
    pub(super) fn build(
        original: Arc<RetainedSphericalSource>,
        windows: &[Bounds],
        axes: CoordinateAxes,
        context: &SourceArcContext<'_, '_, GeodesicMetric>,
        precision: &ConversionPrecision,
        budget: &mut impl RegionAccounts,
    ) -> Result<Self> {
        Self::build_observed(
            original,
            windows,
            axes,
            context,
            precision,
            budget,
            |_, _, _, _| {},
        )
    }

    /// Build the restricted source, presenting its first guard-completed proof
    /// before admission can refine it. The observer cannot mutate the drawing.
    fn build_observed<A: RegionAccounts>(
        original: Arc<RetainedSphericalSource>,
        windows: &[Bounds],
        axes: CoordinateAxes,
        context: &SourceArcContext<'_, '_, GeodesicMetric>,
        precision: &ConversionPrecision,
        budget: &mut A,
        observe: impl FnOnce(
            &WindowDrawing,
            &MappedRegion<'_, '_, '_, '_, '_, WindowDrawing, A>,
            &MappedAssignment,
            usize,
        ),
    ) -> Result<Self> {
        let mut observe = Some(observe);
        let source = WindowDrawing::build_windows(original, windows)?;
        let frame = source.frame();
        let half = frame.longitude().half_period();
        let seam_banks = [-half, half];
        let mut mapped = MappedRegion::<_, _>::native_source_chart(
            &source, frame, axes, context, precision, budget,
        )?;
        // Source proof retains every native wall and every isolated host. This
        // is independent of the original selected support eventually restricted.
        let layout = SelectedLayout {
            areal: ArealLayout::Empty,
            lines: Vec::new(),
            points: mapped.image.live.clone(),
        };
        let reference = RegionReference::closed(&source, &layout, false, |dart| {
            (source.proof_roles(dart).0, true)
        })?;
        let assignment = loop {
            let mut assignment = mapped.assignment(&reference)?;
            let mut requests = Vec::new();
            for (window, &bounds) in windows.iter().enumerate() {
                requests.extend(interval_feedback(
                    &source,
                    &mapped,
                    &assignment,
                    window,
                    bounds,
                )?);
            }
            if requests.is_empty() {
                let first_guard_port = assignment.ports.len();
                append_guard_edges(&source, &mapped, &mut assignment, &reference, windows)?;
                if let Some(observe) = observe.take() {
                    observe(&source, &mapped, &assignment, first_guard_port);
                }
                match MappedQCandidate::admit(
                    frame,
                    &assignment.ports,
                    &assignment.vertices,
                    &assignment.edges,
                    GeographicAdmission::ClosedWall {
                        source: reference.cells(),
                        anchor_wall: reference
                            .anchor_wall()
                            .expect("the source retains its native chart anchor"),
                        map_reversed: false,
                    },
                    &mut Unmetered,
                )? {
                    MappedAttempt::Admitted(_) => break assignment,
                    MappedAttempt::Refine(feedback) => {
                        // Guards are fixed source-domain curves. Refinement
                        // chooses only original samplers, never guard movement.
                        let had_feedback = !feedback.is_empty();
                        requests.extend(feedback.into_iter().filter(|request| {
                            match request {
                                MappedSampleRequest::Curve { edge, .. } => {
                                    *edge < assignment.intervals.len()
                                },
                                MappedSampleRequest::Vertex(node) => source
                                    .incident_darts(*node)
                                    .any(|dart| mapped.image.span((dart / 2) as usize).is_some()),
                            }
                        }));
                        if had_feedback && requests.is_empty() {
                            return Err(precision_error(
                                "source-window closure has no refinable native carrier",
                            ));
                        }
                    },
                }
            }
            if !mapped
                .refine(requests, &assignment.intervals, RefinementGoal::Topology)?
                .geometry_changed()
            {
                return Err(precision_error(
                    "original source-window drawing has no further representable refinement",
                ));
            }
        };
        let original_selection = source.original.selected_cells();
        let selected_spans = &original_selection.spans;
        let selected_nodes = &original_selection.nodes;
        let mut sites = WindowSites::default();
        let mut origins = vec![None; mapped.image.points().len()];
        let (native_origins, _) = origins.split_at_mut(mapped.image.live.len());
        for (origin, &node) in native_origins.iter_mut().zip(&mapped.image.live) {
            *origin = Some(PortOrigin::Node(node));
        }
        for (span, image) in mapped.image.span_images().iter().enumerate() {
            if let Some(image) = image {
                for sample in &image.samples {
                    #[expect(
                        clippy::indexing_slicing,
                        reason = "each sampler port is issued by the mapped image that sized this origin column"
                    )]
                    let origin = &mut origins[sample.port];
                    origin.get_or_insert(PortOrigin::Sample {
                        span,
                        sampling: image.sampling,
                        parameter: &sample.parameter,
                    });
                }
            }
        }
        let origins = origins
            .into_iter()
            .map(|origin| origin.expect("every mapped site has native node or sampler ancestry"))
            .collect::<Vec<_>>();
        let mut inputs = Vec::new();
        for (edge, interval) in assignment.edges.iter().zip(&assignment.intervals) {
            for (window, &bounds) in windows.iter().enumerate() {
                let pair = bank_pair(
                    frame,
                    edge.ports.map(|port| {
                        #[expect(clippy::indexing_slicing, reason = "origins are aligned with the mapped ports that issued this edge")]
                        let origin = origins[port as usize];
                        window_port(&source, origin, window, assignment.port(port).point, bounds)
                    }),
                    bounds,
                );
                let parameter = interval.samples[0]
                    .parameter
                    .between(&interval.samples[1].parameter, 0.5)?;
                let midpoint = source
                    .parameter_sampler(
                        interval.span,
                        mapped
                            .image
                            .span(interval.span)
                            .expect("a source-window interval retains its declared sampler")
                            .sampling,
                        &parameter,
                    )
                    .sample_xy()?;
                let midpoint = drawing::pin_contact(
                    window_point(frame, midpoint, bounds)?,
                    source.coincident_sides(interval.span, window),
                    bounds,
                );
                if !inside(midpoint, bounds) {
                    continue;
                }
                let original = source.atlas_dart(interval.span);
                let atlas = source.original.computational_topology();
                let mut faces = [
                    source.original.semantic_face(atlas.left_face(original)),
                    source.original.semantic_face(atlas.left_face(original ^ 1)),
                ];
                let orientation = frame.orientation();
                if orientation.longitude_east() != orientation.latitude_north() {
                    faces.reverse();
                }
                let selected = source.semantic_dart(interval.span).is_some_and(|semantic| {
                    original_selection.span_selected((semantic / 2) as usize)
                });
                let on_seam = same_topological_coordinate(pair[0].x.abs(), half)
                    && same_topological_coordinate(pair[0].x, pair[1].x);
                let banks: &[f64] = if on_seam
                    && same_topological_coordinate(bounds.minx(), -half)
                    && same_topological_coordinate(bounds.maxx(), half)
                {
                    &seam_banks
                } else {
                    &[]
                };
                for bank in std::iter::once(None)
                    .take(usize::from(banks.is_empty()))
                    .chain(banks.iter().copied().map(Some))
                {
                    let pair = pair.map(|mut point| {
                        if let Some(bank) = bank {
                            point.x = bank;
                        }
                        point
                    });
                    let mut nodes = [0; 2];
                    for (node, (port, point)) in
                        nodes.iter_mut().zip(edge.ports.into_iter().zip(pair))
                    {
                        *node = sites.intern(&mapped, &origins, port as usize, point, selected)?;
                    }
                    inputs.push(StagedInput {
                        nodes,
                        native: Some(NativeInterval {
                            span: interval.span,
                            parameters: interval
                                .samples
                                .each_ref()
                                .map(|sample| sample.parameter.clone()),
                            retained: None,
                        }),
                        faces: faces.map(Some),
                        selected,
                    });
                }
            }
        }
        // Retained original points and closed tangencies can survive without
        // either neighbouring native interval entering the window.
        for (port, (candidate, &origin)) in assignment.ports.iter().zip(&origins).enumerate() {
            for (window, &bounds) in windows.iter().enumerate() {
                let point = window_port(
                    &source,
                    origin,
                    window,
                    window_point(frame, candidate.point, bounds)?,
                    bounds,
                );
                if !inside(point, bounds) {
                    continue;
                }
                let physical = candidate.node as usize;
                let selected = physical < source.node_count()
                    && {
                        #[expect(
                            clippy::indexing_slicing,
                            reason = "the initial map assigns every admitted source node a leading live row"
                        )]
                        let node = mapped.image.live[physical];
                        source.closed_site_selected(node, selected_spans, selected_nodes)
                    };
                if selected {
                    sites.intern(&mapped, &origins, port, point, true)?;
                }
            }
        }
        let guards = guard_schedules(&source, &mapped, windows)?;
        for (window, guards) in guards.iter().enumerate() {
            append_restricted_guards(
                &source,
                &mapped,
                &origins,
                window,
                guards,
                &mut sites,
                &mut inputs,
            )?;
        }
        let inputs = merge_window_inputs(inputs)?;
        let edges = inputs.iter().map(|input| input.nodes).collect::<Vec<_>>();
        let cells = match RoundedCells::from_literal(
            sites
                .rows
                .iter()
                .map(|site| XY::from(site.site.point))
                .collect(),
            &edges,
            &mut Unmetered,
        )? {
            ControlFlow::Continue(cells) => cells,
            ControlFlow::Break(_) => {
                return Err(precision_error(
                    "restricted original source ports do not preserve known incidence",
                ));
            },
        };
        let WindowLabels { parents, spans } = WindowLabels::inherit(&cells, &inputs, true)
            .map_err(|problem| match problem {
                WindowAncestryIssue::Conflicting => precision_error(
                    "restricted spherical source faces disagree on original ancestry",
                ),
                WindowAncestryIssue::Missing => {
                    precision_error("a restricted spherical source face has no original ancestor")
                },
            })?;
        let faces = parents
            .iter()
            .map(|parent| parent.is_some_and(|face| source.original.face_selected(face)))
            .collect::<Vec<_>>();
        let nodes = cells
            .graph
            .representatives
            .iter()
            .map(|&node| sites.row(node).selected)
            .collect::<Vec<_>>();
        let both_banks = windows
            .iter()
            .any(|bounds| bounds.minx() <= -half && bounds.maxx() >= -half)
            && windows
                .iter()
                .any(|bounds| bounds.minx() <= half && bounds.maxx() >= half);
        drop(origins);
        drop(mapped);
        let sites = sites.into_sites();
        let inputs = inputs
            .into_iter()
            .map(|input| Input {
                nodes: input.nodes,
                native: input.native,
            })
            .collect::<Vec<_>>();
        let mut selection = CellSelection {
            faces,
            spans,
            nodes,
        };
        if both_banks {
            suppress_absorbed_banks(&source, &cells, &sites, &inputs, None, &mut selection)?;
        }
        Ok(Self {
            source,
            domains: windows.to_vec(),
            cells,
            sites,
            inputs,
            parents,
            spans: selection.spans,
            nodes: selection.nodes,
            both_banks,
        })
    }

    pub(super) fn selected_layout(&self) -> SelectedLayout {
        selected_layout(self, &self.selection())
    }

    /// Closed selected support in this SAME restricted native drawing.
    pub(super) fn selection(&self) -> CellSelection {
        CellSelection {
            faces: self
                .parents
                .iter()
                .map(|parent| parent.is_some_and(|face| self.source.original.face_selected(face)))
                .collect(),
            spans: self.spans.clone(),
            nodes: self.nodes.clone(),
        }
    }

    /// Selected native ancestry; the newly introduced planar exterior is unselected.
    pub(super) fn face_selected(&self, face: u32) -> bool {
        self.original_face(face)
            .is_some_and(|face| self.source.original.face_selected(face))
    }

    /// Original global source face, independently of the restricted publication root.
    #[expect(
        clippy::indexing_slicing,
        reason = "the window diagram issues a parent slot for every computational face"
    )]
    pub(super) fn original_face(&self, face: u32) -> Option<u32> {
        self.parents[face as usize]
    }

    /// Input contribution retained by the sewn window, not a native span ID.
    #[expect(
        clippy::indexing_slicing,
        reason = "span contributions keep their admitted input ordinals through sewing"
    )]
    fn input(&self, index: usize) -> &Input {
        &self.inputs[index]
    }

    /// Original native span for this retained curved carrier, excluding guards.
    pub(super) fn source_span_cell(&self, span: usize) -> Option<usize> {
        self.cells.span_inputs(span).iter().find_map(|item| {
            self.input(item.input)
                .native
                .as_ref()
                .and_then(|native| self.source.semantic_dart(native.span))
                .map(|semantic| (semantic / 2) as usize)
        })
    }

    /// Native node identity survives only for actual original construction sites.
    pub(super) fn source_node_cell(&self, node: u32) -> Option<u32> {
        match &self.site(node).origin {
            SiteOrigin::Node(original) => self.source.semantic_node(*original),
            SiteOrigin::Span { .. } | SiteOrigin::Guard { .. } => None,
        }
    }

    /// Opposite source seam boundaries after the held common-bank qualification.
    ///
    /// Current guard schedules align both banks by physical source sites. Native
    /// carriers and their original uses remain inputs of the sewn span.
    pub(super) fn common_bank_seam_pairs(&self) -> Result<Vec<[u32; 2]>> {
        let half = self.source.frame().longitude().half_period();
        let mut sides = BTreeMap::<[usize; 2], [Option<u32>; 2]>::new();
        for span in 0..self.span_count() {
            let nodes = self.span_nodes(span);
            let sites = nodes.map(|node| self.site(node));
            let x = sites[0].point.x;
            if !same_topological_coordinate(x.abs(), half)
                || !same_topological_coordinate(sites[1].point.x, x)
            {
                continue;
            }
            let dart = try_forward_dart(span)?;
            let exterior = if self.left_face(dart) == 0
                && self.face_selected(self.left_face(dart ^ 1))
            {
                dart
            } else if self.left_face(dart ^ 1) == 0 && self.face_selected(self.left_face(dart)) {
                dart ^ 1
            } else {
                continue;
            };
            let mut physical = sites.map(|site| site.physical);
            physical.sort_unstable();
            let [west, east] = sides.entry(physical).or_default();
            let bank = if x > 0.0 { east } else { west };
            let previous = bank.replace(exterior);
            debug_assert!(
                previous.is_none(),
                "one boundary span per physical interval and bank"
            );
        }
        Ok(sides
            .into_values()
            .filter_map(|pair| match pair {
                [Some(west), Some(east)] => Some([west, east]),
                _ => None,
            })
            .collect())
    }

    /// Source-declared physical pole fibers, never equal mapped XY observations.
    ///
    /// A common physical bank may identify longitude ports at a pole. Every
    /// input site keeps its original sampler/field ancestry in the sewn source.
    /// Only whole pole spans collapse; a nonpolar full-turn guard never does.
    pub(super) fn common_bank_pole_fibers(&self) -> (Vec<[u32; 2]>, Vec<u32>) {
        let frame = self.source.frame();
        let mut first = BTreeMap::new();
        let mut nodes = Vec::new();
        let mut collapsed = Vec::new();
        for node in 0..self.node_count() {
            let site = self.site(node as u32);
            if !matches!(
                frame.quotient_vertex(site.point.x, site.point.y),
                QuotientVertex::ChartPole(_)
            ) {
                continue;
            }
            match first.entry(site.physical) {
                std::collections::btree_map::Entry::Vacant(entry) => {
                    entry.insert(node as u32);
                },
                std::collections::btree_map::Entry::Occupied(entry) => {
                    nodes.push([*entry.get(), node as u32]);
                },
            }
        }
        for span in 0..self.span_count() {
            let sites = self.span_nodes(span).map(|node| self.site(node));
            if sites[0].physical == sites[1].physical
                && matches!(
                    frame.quotient_vertex(sites[0].point.x, sites[0].point.y),
                    QuotientVertex::ChartPole(_)
                )
            {
                collapsed.push((span as u32).wrapping_mul(2));
            }
        }
        (nodes, collapsed)
    }

    /// Literal point of a pre-sewing input site, not its chosen sewn representative.
    #[expect(
        clippy::indexing_slicing,
        reason = "input carriers retain node IDs in this window's staged site census"
    )]
    fn input_point(&self, node: u32) -> Point {
        self.sites[node as usize].point
    }

    /// Original or generated retained site behind a sewn window node.
    fn site(&self, node: u32) -> &Site {
        sewn_site(&self.cells, &self.sites, node as usize)
    }
}

/// Resolve a native node to its pre-sewing site row.
#[expect(
    clippy::indexing_slicing,
    reason = "sewing issues a representative in the staged site bank for every native window node"
)]
fn sewn_site<'site>(cells: &RoundedCells, sites: &'site [Site], node: usize) -> &'site Site {
    &sites[cells.graph.representatives[node] as usize]
}

fn inside(point: Point, bounds: Bounds) -> bool {
    point.x >= bounds.minx()
        && point.x <= bounds.maxx()
        && point.y >= bounds.miny()
        && point.y <= bounds.maxy()
}

/// Combine repeated window ownership before importing known literal incidence.
///
/// Adjacent windows contribute opposite sides of one closure. Repeated native
/// contributions must name the identical carrier and endpoint recipes; original
/// independent uses remain owned by that carrier, not duplicated by the windows.
fn merge_window_inputs(inputs: Vec<StagedInput>) -> Result<Vec<StagedInput>> {
    let mut indices = BTreeMap::new();
    let mut merged = Vec::<StagedInput>::new();
    for mut input in inputs {
        if input.nodes[0] > input.nodes[1] {
            input.nodes.reverse();
            input.faces.reverse();
            if let Some(native) = &mut input.native {
                native.parameters.reverse();
                native.retained = native.retained.take().map(OriginalNativeInterval::reverse);
            }
        }
        let index = *indices.entry(input.nodes).or_insert(merged.len());
        if index == merged.len() {
            merged.push(input);
            continue;
        }
        #[expect(
            clippy::indexing_slicing,
            reason = "the existing node pair's index was issued when its merged input was appended"
        )]
        let previous = &mut merged[index];
        for (previous, parent) in previous.faces.iter_mut().zip(input.faces) {
            if let Some(parent) = parent {
                if previous.is_some_and(|old| old != parent) {
                    return Err(precision_error(
                        "shared source-window sides disagree on original face ancestry",
                    ));
                }
                *previous = Some(parent);
            }
        }
        previous.selected |= input.selected;
        match (&previous.native, input.native) {
            (Some(first), Some(last))
                if first.span != last.span || first.parameters != last.parameters =>
            {
                return Err(precision_error(
                    "shared source-window sides have different native sampler recipes",
                ));
            },
            (None, native) => previous.native = native,
            _ => {},
        }
    }
    Ok(merged)
}

fn window_point(frame: GeographicFrame, point: Point, bounds: Bounds) -> Result<Point> {
    crate::crs::SourceCoordinateSheet::Geographic(frame)
        .point_near(point, bounds.minx().midpoint(bounds.maxx()))
}

/// A fixed source seam changes only the spelling of an endpoint bank.
fn bank_pair(frame: GeographicFrame, mut points: [Point; 2], bounds: Bounds) -> [Point; 2] {
    let half = frame.longitude().half_period();
    if (points[0].x - points[1].x).abs() > half {
        if same_topological_coordinate(points[0].x.abs(), half) {
            points[0].x = half.copysign(points[1].x);
        }
        if same_topological_coordinate(points[1].x.abs(), half) {
            points[1].x = half.copysign(points[0].x);
        }
    }
    if points
        .iter()
        .all(|point| same_topological_coordinate(point.x.abs(), half))
        && (points[0].x < bounds.minx() || points[0].x > bounds.maxx())
    {
        for point in &mut points {
            point.x = -point.x;
        }
    }
    points
}

fn interval_feedback<Accounts: RegionAccounts>(
    source: &WindowDrawing,
    mapped: &MappedRegion<'_, '_, '_, '_, '_, WindowDrawing, Accounts>,
    assignment: &MappedAssignment,
    window: usize,
    bounds: Bounds,
) -> Result<Vec<MappedSampleRequest>> {
    let limits =
        [bounds.minx(), bounds.miny(), bounds.maxx(), bounds.maxy()].map(ExactRational::from_f64);
    let mut requests = Vec::new();
    for (edge, (input, interval)) in assignment
        .edges
        .iter()
        .zip(&assignment.intervals)
        .enumerate()
    {
        let coincident = source.coincident_sides(interval.span, window);
        let pair = bank_pair(
            source.frame(),
            input.ports.map(|port| {
                let physical = mapped.image.field_row(port as usize);
                let sides = coincident
                    | mapped
                        .image
                        .live
                        .get(physical)
                        .map_or(0, |&node| source.contact_sides(node, window));
                drawing::pin_contact(assignment.port(port).point, sides, bounds)
            }),
            bounds,
        );
        let parameter = interval.samples[0]
            .parameter
            .between(&interval.samples[1].parameter, 0.5)?;
        let source_middle = source
            .parameter_sampler(
                interval.span,
                mapped
                    .image
                    .span(interval.span)
                    .expect("a source-window interval retains its declared sampler")
                    .sampling,
                &parameter,
            )
            .sample_xy()?;
        let exact = pair.map(super::window::exact_point);
        let clipped = super::window::clip([&exact[0], &exact[1]], &limits)?;
        let whole = clipped
            .as_ref()
            .is_some_and(|[from, to]| from.is_zero() && to.is_one());
        let enters = clipped.as_ref().is_some_and(|[from, to]| from != to);
        let middle = drawing::pin_contact(
            window_point(source.frame(), source_middle, bounds)?,
            coincident,
            bounds,
        );
        let expected = inside(middle, bounds);
        if expected && !whole || !expected && enters {
            requests.push(MappedSampleRequest::Curve {
                edge,
                near: *mapped.image.point(interval.samples[0].port),
            });
        }
    }
    Ok(requests)
}

/// Existing source ports along each window side, in west/south/east/north order.
type GuardSchedule = [Vec<(usize, Point)>; 4];

fn guard_ports<Accounts: RegionAccounts>(
    source: &WindowDrawing,
    mapped: &MappedRegion<'_, '_, '_, '_, '_, WindowDrawing, Accounts>,
    bounds: Bounds,
    window: usize,
) -> Result<GuardSchedule> {
    let mut sides: GuardSchedule = source.guard_sides(window).each_ref().map(|ports| {
        ports
            .iter()
            .map(|GuardPort { node, point }| (mapped.node(*node), *point))
            .collect()
    });
    let contacts = sides.each_ref().map(|ports| {
        ports
            .iter()
            .map(|&(port, _)| mapped.image.field_row(port))
            .collect::<std::collections::BTreeSet<_>>()
    });
    let coordinates = [bounds.minx(), bounds.miny(), bounds.maxx(), bounds.maxy()];
    for (span, image) in mapped.image.span_images().iter().enumerate() {
        let Some(image) = image else {
            continue;
        };
        let mask = source.coincident_sides(span, window);
        for (side, ((ports, contacts), coordinate)) in
            sides.iter_mut().zip(&contacts).zip(coordinates).enumerate()
        {
            if mask & (1 << side) == 0 {
                continue;
            }
            let axis = GuardAxis::for_side(side);
            for sample in &image.samples {
                if sample.parameter.event().is_some()
                    && contacts.contains(&mapped.image.field_row(sample.port))
                {
                    // The native contact already supplied this endpoint's
                    // complete corner/bank port. Re-snapping its original XY
                    // on one axis would split that known joint incidence.
                    continue;
                }
                let mut point =
                    window_point(source.frame(), *mapped.image.point(sample.port), bounds)?;
                axis.set_fixed(&mut point, coordinate);
                if inside(point, bounds) {
                    ports.push((sample.port, point));
                }
            }
        }
    }
    for (side, ports) in sides.iter_mut().enumerate() {
        let axis = GuardAxis::for_side(side);
        ports.sort_unstable_by(|a, b| axis.along(a.1).total_cmp(&axis.along(b.1)));
        ports.dedup_by(|a, b| {
            mapped.image.field_row(a.0) == mapped.image.field_row(b.0)
                && crate::geometry::same_point(a.1, b.1)
        });
    }
    Ok(sides)
}

/// Align shared guard intervals before either proof or literal source closure.
///
/// The axis index joins only source-declared straight sides. A sorted along-axis
/// schedule propagates their existing sites across adjacent/periodic windows;
/// it neither intersects native curves nor creates a new native parameter.
fn guard_schedules<Accounts: RegionAccounts>(
    source: &WindowDrawing,
    mapped: &MappedRegion<'_, '_, '_, '_, '_, WindowDrawing, Accounts>,
    windows: &[Bounds],
) -> Result<Vec<GuardSchedule>> {
    let mut schedules = windows
        .iter()
        .enumerate()
        .map(|(window, &bounds)| guard_ports(source, mapped, bounds, window))
        .collect::<Result<Vec<_>>>()?;
    let mut axes = BTreeMap::<(GuardAxis, u64), Vec<(usize, Point)>>::new();
    for (sides, bounds) in schedules.iter().zip(windows) {
        let coordinates = [bounds.minx(), bounds.miny(), bounds.maxx(), bounds.maxy()];
        for (side, (ports, coordinate)) in sides.iter().zip(coordinates).enumerate() {
            let axis = GuardAxis::for_side(side);
            axes.entry((axis, axis.key(source.frame(), coordinate)?))
                .or_default()
                .extend_from_slice(ports);
        }
    }
    for (&(axis, _), ports) in &mut axes {
        let along = |point: Point| axis.along(point);
        ports.sort_unstable_by(|a, b| along(a.1).total_cmp(&along(b.1)));
        ports.dedup_by(|a, b| {
            same_topological_coordinate(along(a.1), along(b.1))
                && mapped.image.field_row(a.0) == mapped.image.field_row(b.0)
        });
    }
    for (sides, bounds) in schedules.iter_mut().zip(windows) {
        let coordinates = [bounds.minx(), bounds.miny(), bounds.maxx(), bounds.maxy()];
        for (side, (schedule, coordinate)) in sides.iter_mut().zip(coordinates).enumerate() {
            let axis = GuardAxis::for_side(side);
            #[expect(
                clippy::indexing_slicing,
                reason = "the first schedule pass inserted every side's axis and canonical coordinate"
            )]
            let ports = &axes[&(axis, axis.key(source.frame(), coordinate)?)];
            let along = |point: Point| axis.along(point);
            let (lower, upper) = axis.along_limits(*bounds);
            let first = ports.partition_point(|port| along(port.1) < lower);
            let last = ports.partition_point(|port| along(port.1) <= upper);
            #[expect(
                clippy::indexing_slicing,
                reason = "both partition points are from this sorted axis row and bounds are ordered"
            )]
            let visible = &ports[first..last];
            schedule.clear();
            schedule.extend(visible.iter().map(|&(port, mut point)| {
                axis.set_fixed(&mut point, coordinate);
                (port, point)
            }));
        }
    }
    Ok(schedules)
}

/// The fixed source coordinate of a guard; meridians share periodic copies.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum GuardAxis {
    Longitude,
    Latitude,
}

impl GuardAxis {
    const fn for_side(side: usize) -> Self {
        if side & 1 == 0 {
            Self::Longitude
        } else {
            Self::Latitude
        }
    }

    const fn set_fixed(self, point: &mut Point, value: f64) {
        match self {
            Self::Longitude => point.x = value,
            Self::Latitude => point.y = value,
        }
    }

    const fn along(self, point: Point) -> f64 {
        match self {
            Self::Longitude => point.y,
            Self::Latitude => point.x,
        }
    }

    const fn along_limits(self, bounds: Bounds) -> (f64, f64) {
        match self {
            Self::Longitude => (bounds.miny(), bounds.maxy()),
            Self::Latitude => (bounds.minx(), bounds.maxx()),
        }
    }

    /// Canonical physical meridian, or the literal parallel.
    fn key(self, frame: GeographicFrame, coordinate: f64) -> Result<u64> {
        let value = match self {
            Self::Longitude => frame
                .longitude()
                .canonicalize(coordinate)
                .map_err(|error| GeometryErrorKind::message(error.to_string()))?
                .get(),
            Self::Latitude => coordinate,
        };
        Ok(if value == 0.0 { 0 } else { value.to_bits() })
    }
}

/// Identity of one source-free proof guard, retaining its physical endpoints.
///
/// A meridian has one physical curve across its periodic longitude spellings.
/// Parallel guards keep their literal longitude interval: equal physical ends
/// must not turn a declared lap into an endpoint alias.
#[derive(PartialEq, Eq, Hash)]
struct GuardCurve {
    physical: [usize; 2],
    coordinates: [u64; 4],
}

impl GuardCurve {
    fn new(
        frame: GeographicFrame,
        mut physical: [usize; 2],
        mut points: [Point; 2],
    ) -> Result<Self> {
        physical.sort_unstable();
        if same_topological_coordinate(points[0].x, points[1].x) {
            let longitude = f64::from_bits(GuardAxis::Longitude.key(frame, points[0].x)?);
            for point in &mut points {
                point.x = longitude;
            }
        }
        if points[0]
            .x
            .total_cmp(&points[1].x)
            .then_with(|| points[0].y.total_cmp(&points[1].y))
            .is_gt()
        {
            points.reverse();
        }
        let bits = |value: f64| if value == 0.0 { 0 } else { value.to_bits() };
        Ok(Self {
            physical,
            coordinates: [
                bits(points[0].x),
                bits(points[0].y),
                bits(points[1].x),
                bits(points[1].y),
            ],
        })
    }
}

/// Close one proof with the whole rectangle set's current guard schedule.
///
/// Adjacent windows share a closure curve; periodic seam banks can spell that
/// same meridian differently. Emit each source-free proof curve once without
/// coalescing native occurrences or the final restriction's literal bank uses.
fn append_guard_edges<Accounts: RegionAccounts>(
    source: &WindowDrawing,
    mapped: &MappedRegion<'_, '_, '_, '_, '_, WindowDrawing, Accounts>,
    assignment: &mut MappedAssignment,
    reference: &RegionReference,
    windows: &[Bounds],
) -> Result<()> {
    // Native refinement may subdivide a coincident side. Reusing the initial
    // guard chord would bridge its new nodes and repeatedly fail incidence.
    let mut emitted = crate::collections::try_hash_set()?;
    let mut pending = Vec::new();
    let schedules = guard_schedules(source, mapped, windows)?;
    for (window, sides) in schedules.iter().enumerate() {
        let mut coincident = BTreeMap::<[u32; 2], u8>::new();
        for (edge, interval) in assignment.edges.iter().zip(&assignment.intervals) {
            let mut nodes = edge.ports.map(|port| assignment.port(port).node);
            nodes.sort_unstable();
            *coincident.entry(nodes).or_default() |= source.coincident_sides(interval.span, window);
        }
        for (side, ports) in sides.iter().enumerate() {
            for pair in ports.array_windows::<2>() {
                let physical = pair.map(|(port, _)| mapped.image.field_row(port));
                let points = pair.map(|(_, point)| point);
                let [first, last] = physical.map(u32::try_from);
                let mut endpoints = [
                    first.map_err(|_| ResourceError::SizeOverflow)?,
                    last.map_err(|_| ResourceError::SizeOverflow)?,
                ];
                endpoints.sort_unstable();
                if coincident
                    .get(&endpoints)
                    .is_some_and(|mask| mask & (1 << side) != 0)
                    || !emitted.insert(GuardCurve::new(source.frame(), physical, points)?)
                {
                    continue;
                }
                let midpoint = Point::new_raw_xy(
                    points[0].x.midpoint(points[1].x),
                    points[0].y.midpoint(points[1].y),
                );
                pending.push((*pair, midpoint));
            }
        }
    }
    let faces = source
        .original
        .computational_face_germs(pending.iter().map(|&(_, point)| point))?;
    for ((pair, _), face) in pending.into_iter().zip(faces) {
        let mut ports = [0; 2];
        for (output, (port, point)) in ports.iter_mut().zip(pair) {
            *output =
                u32::try_from(assignment.ports.len()).map_err(|_| ResourceError::SizeOverflow)?;
            let original = *mapped.image.point(port);
            assignment.ports.push(MappedPort {
                // Native contact roles can pin a literal window spelling whose
                // angular quotient differs from the source record's nomination.
                // Sew the proof to the existing image; literal bank ports remain
                // separate in the restricted drawing below.
                point: if source.frame().quotient_vertex(point.x, point.y)
                    == source.frame().quotient_vertex(original.x, original.y)
                {
                    point
                } else {
                    original
                },
                node: u32::try_from(mapped.image.field_row(port))
                    .map_err(|_| ResourceError::SizeOverflow)?,
            });
        }
        assignment.edges.push(MappedEdge {
            ports,
            role: ProofSpan::Omitted,
            source_faces: [reference.cells().canonical_face(face); 2],
        });
    }
    Ok(())
}

/// Nominate restricted geometry on its issuing physical side without changing
/// the original node or sampler ancestry used for record evaluation.
fn window_port(
    source: &WindowDrawing,
    origin: PortOrigin<'_>,
    window: usize,
    point: Point,
    bounds: Bounds,
) -> Point {
    let sides = match origin {
        PortOrigin::Node(node) => source.contact_sides(node, window),
        PortOrigin::Sample { span, .. } => source.coincident_sides(span, window),
    };
    drawing::pin_contact(point, sides, bounds)
}

impl WindowSites {
    /// Read an original or generated row before native representative remapping.
    #[expect(
        clippy::indexing_slicing,
        reason = "staged site IDs are issued in the order of these rows"
    )]
    fn row(&self, node: u32) -> &StagedSite {
        &self.rows[node as usize]
    }

    /// Settle a literal site without allowing unrelated original support to alias.
    fn intern<Accounts: RegionAccounts>(
        &mut self,
        mapped: &MappedRegion<'_, '_, '_, '_, '_, WindowDrawing, Accounts>,
        origins: &[PortOrigin<'_>],
        port: usize,
        point: Point,
        selected: bool,
    ) -> Result<u32> {
        let key = (
            if point.x == 0.0 { 0 } else { point.x.to_bits() },
            if point.y == 0.0 { 0 } else { point.y.to_bits() },
        );
        let physical = mapped.image.field_row(port);
        if let Some(&node) = self.by_xy.get(&key) {
            #[expect(
                clippy::indexing_slicing,
                reason = "each key stores the ordinal assigned when that exact row was inserted"
            )]
            let site = &mut self.rows[node as usize];
            if site.site.physical != physical {
                return Err(precision_error(
                    "distinct original source sites have the same restricted chart witness",
                ));
            }
            site.selected |= selected;
            return Ok(node);
        }
        let node = u32::try_from(self.rows.len()).map_err(|_| ResourceError::SizeOverflow)?;
        let requests = mapped.image.request_row(physical);
        self.by_xy.insert(key, node);
        #[expect(
            clippy::indexing_slicing,
            reason = "mapped port IDs index the equally sized origin bank"
        )]
        let origin = origins[port].retain();
        self.rows.push(StagedSite {
            site: Site {
                point,
                requests: RequestRowInput {
                    axes: requests.axes,
                    requests: requests.requests.clone(),
                },
                origin,
                physical,
            },
            selected,
        });
        Ok(node)
    }

    /// Drop the construction index and retain the original site bank for sewing.
    fn into_sites(self) -> Vec<Site> {
        let Self { rows, by_xy } = self;
        drop(by_xy);
        rows.into_iter().map(|row| row.site).collect()
    }
}

fn append_restricted_guards<Accounts: RegionAccounts>(
    source: &WindowDrawing,
    mapped: &MappedRegion<'_, '_, '_, '_, '_, WindowDrawing, Accounts>,
    origins: &[PortOrigin<'_>],
    window: usize,
    sides: &GuardSchedule,
    sites: &mut WindowSites,
    inputs: &mut Vec<StagedInput>,
) -> Result<()> {
    let mut coincident = BTreeMap::<[usize; 2], u8>::new();
    for input in inputs.iter() {
        if let Some(native) = &input.native {
            let mut nodes = input.nodes.map(|node| sites.row(node).site.physical);
            nodes.sort_unstable();
            *coincident.entry(nodes).or_default() |= source.coincident_sides(native.span, window);
        }
    }
    let mut pending = Vec::new();
    for (side, ports) in sides.iter().enumerate() {
        if side & 1 != 0
            && let (Some(&(_, first)), Some(&(_, last))) = (ports.first(), ports.last())
            && same_topological_coordinate(first.y.abs(), source.frame().pole())
        {
            // A pole is one site in the closed proof, but each incident leg
            // brings its own longitude to the opened chart. Split the literal
            // guard at ALL these ports, not just the contact's nominal one.
            for &(port, point) in ports {
                sites.intern(mapped, origins, port, point, false)?;
            }
            let mut nodes = Vec::new();
            for (node, row) in sites.rows.iter().enumerate() {
                let point = row.site.point;
                if same_topological_coordinate(point.y, first.y)
                    && (first.x..=last.x).contains(&point.x)
                {
                    nodes.push(u32::try_from(node).map_err(|_| ResourceError::SizeOverflow)?);
                }
            }
            nodes.sort_unstable_by(|&a, &b| {
                sites
                    .row(a)
                    .site
                    .point
                    .x
                    .total_cmp(&sites.row(b).site.point.x)
            });
            // All midpoints on this wall are the same spherical point; none
            // can identify an incident sector. Every bounded face must have a
            // nonpolar side, whose directed ancestry WindowLabels verifies.
            inputs.extend(nodes.array_windows::<2>().map(|&nodes| StagedInput {
                nodes,
                native: None,
                faces: [None; 2],
                selected: false,
            }));
            continue;
        }
        for pair in ports.array_windows::<2>() {
            let mut nodes = [0; 2];
            for (output, &(port, point)) in nodes.iter_mut().zip(pair) {
                *output = sites.intern(mapped, origins, port, point, false)?;
            }
            if side == 0 || side == 3 {
                nodes.reverse();
            }
            let mut key = nodes.map(|node| sites.row(node).site.physical);
            key.sort_unstable();
            if coincident
                .get(&key)
                .is_some_and(|mask| mask & (1 << side) != 0)
            {
                continue;
            }
            let [a, b] = nodes.map(|node| sites.row(node).site.point);
            pending.push((
                nodes,
                Point::new_raw_xy(a.x.midpoint(b.x), a.y.midpoint(b.y)),
            ));
        }
    }
    let faces = source
        .original
        .face_germs_at_points(pending.iter().map(|&(_, point)| point))?;
    for ((nodes, _), face) in pending.into_iter().zip(faces) {
        inputs.push(StagedInput {
            nodes,
            native: None,
            faces: [Some(face), None],
            selected: false,
        });
    }
    Ok(())
}

/// Opening a cut takes surviving area closure on its actual bank. Original
/// residual seam curves, and areal boundaries made residual by restriction,
/// instead retain one component's earliest original spelling.
fn suppress_absorbed_banks(
    source: &WindowDrawing,
    cells: &RoundedCells,
    sites: &[Site],
    inputs: &[Input],
    scope: Option<OriginalScope>,
    selection: &mut CellSelection,
) -> Result<()> {
    let half = source.frame().longitude().half_period();
    let is_seam = |point: Point| same_topological_coordinate(point.x.abs(), half);
    #[expect(
        clippy::indexing_slicing,
        reason = "each retained input names its two original staged sites"
    )]
    let staged_site = |node: u32| &sites[node as usize];
    #[expect(
        clippy::indexing_slicing,
        reason = "sewn span contributions point back to their issuing input bank"
    )]
    let input_at = |index: usize| &inputs[index];
    let key = |input: &Input| {
        input.native.as_ref()?;
        let [a, b] = input.nodes;
        let a = staged_site(a);
        if !is_seam(a.point) {
            return None;
        }
        let b = staged_site(b);
        is_seam(b.point).then(|| {
            let mut physical = [a.physical, b.physical];
            physical.sort_unstable();
            physical
        })
    };
    let mut areal = std::collections::BTreeSet::new();
    for span in 0..cells.span_count() {
        if selection.has_incident_area(cells, span) {
            for item in cells.span_inputs(span) {
                if let Some(key) = key(input_at(item.input)) {
                    areal.insert(key);
                }
            }
        }
    }
    let mut residual_roots = None;
    let mut selected_roots = None;
    let seam_root = |cache: &mut Option<Vec<Option<usize>>>, residual_only, span| -> Result<_> {
        if cache.is_none() {
            *cache = Some(
                source
                    .original
                    .scope_seam_component_roots(residual_only, scope)?,
            );
        }
        let roots = cache.as_ref().expect("prepared seam component roots");
        #[expect(
            clippy::indexing_slicing,
            reason = "the semantic span is issued by the original topology that computed these component roots"
        )]
        let root = roots[span];
        Ok(root)
    };
    for span in 0..cells.span_count() {
        if !selection.span_selected(span) || selection.has_incident_area(cells, span) {
            continue;
        }
        for item in cells.span_inputs(span) {
            let input = input_at(item.input);
            let Some(key) = key(input) else {
                continue;
            };
            if areal.contains(&key) {
                selection.set_span(span, false);
                break;
            }
            let native = input
                .native
                .as_ref()
                .expect("a native seam input has its carrier");
            let Some(semantic) = source.semantic_dart(native.span) else {
                continue;
            };
            let original = (semantic / 2) as usize;
            let root = match seam_root(&mut residual_roots, true, original)? {
                Some(root) => Some(root),
                None => seam_root(&mut selected_roots, false, original)?,
            };
            // Coordinate-free background has no original edge spelling. Its
            // western native bank cannot borrow a finite sibling's record.
            let positive = root.is_some_and(|root| {
                let (_, path) = source
                    .original
                    .sources()
                    .original_edge_path(root)
                    .expect("a seam contributor names an original edge");
                path.edge_endpoint(root, false).x >= 0.0
            });
            let [first, _] = input.nodes;
            if (staged_site(first).point.x >= 0.0) != positive {
                selection.set_span(span, false);
                break;
            }
        }
    }
    let mut covered = std::collections::BTreeSet::new();
    let mut local = vec![false; cells.node_count()];
    for span in 0..cells.span_count() {
        if selection.covers_span(cells, span) {
            for node in cells.span_nodes(span) {
                let node = node as usize;
                #[expect(
                    clippy::indexing_slicing,
                    reason = "span endpoints name native window nodes in the sized local column"
                )]
                {
                    local[node] = true;
                }
                covered.insert(sewn_site(cells, sites, node).physical);
            }
        }
    }
    let mut isolated = BTreeMap::<usize, usize>::new();
    for (node, local) in local.into_iter().enumerate() {
        let site = sewn_site(cells, sites, node);
        if local || !selection.node_selected(node) {
            continue;
        }
        if covered.contains(&site.physical) {
            selection.set_node(node, false);
            continue;
        }
        if !is_seam(site.point) {
            continue;
        }
        if let Some(previous) = isolated.get_mut(&site.physical) {
            let positive = super::first_source_longitude(
                source.source_catalog(),
                &site.requests.requests,
                scope,
            )
            .is_some_and(|longitude| longitude > 0.0);
            if (site.point.x > 0.0) == positive {
                selection.set_node(*previous, false);
                *previous = node;
            } else {
                selection.set_node(node, false);
            }
        } else {
            isolated.insert(site.physical, node);
        }
    }
    Ok(())
}

impl RegionSource for SphericalWindowSource {
    fn geometry_selection(&self) -> Result<CellSelection> {
        Ok(self.selection())
    }
    fn native_point_is_unselected(&self, point: Point) -> Result<Option<bool>> {
        if self.domains.is_empty() {
            // GeometryEmpty deliberately retains original polygon field data.
            return Ok(Some(true));
        }
        let frame = self.source.frame();
        let seam = frame.longitude().half_period();
        let pole = frame.pole();
        if self.domains.iter().any(|domain| {
            !(domain.minx() >= -seam
                && domain.minx() <= domain.maxx()
                && domain.maxx() <= seam
                && domain.miny() >= -pole
                && domain.miny() <= domain.maxy()
                && domain.maxy() <= pole)
        }) {
            // Lifted windows need their own complete alias relation. A rounded
            // nearest lift cannot grant selected-domain exclusion.
            return Ok(None);
        }
        let point = frame
            .canonical_computed_point(point)
            .map_err(|error| GeometryErrorKind::message(error.to_string()))?;
        let site = frame.quotient_vertex(point.x, point.y);
        if !self.domains.iter().any(|domain| {
            domain.miny() <= point.y
                && point.y <= domain.maxy()
                && match site {
                    // The closed pole is one physical site on every native
                    // longitude bank, including a window's collapsed top side.
                    QuotientVertex::ChartPole(_) => true,
                    QuotientVertex::Seam(_) => domain.minx() <= -seam || domain.maxx() >= seam,
                    QuotientVertex::Ordinary(..) => {
                        domain.minx() <= point.x && point.x <= domain.maxx()
                    },
                }
        }) {
            return Ok(Some(true));
        }
        // The declared domain is cumulative current selection, not the base
        // drawing's older windows. Original absence is used only inside it.
        self.source
            .original
            .unoccupied_face_at(point)
            .map(|face| Some(face.is_some()))
    }
    fn native_circle_inputs(
        &self,
        span: usize,
        circle: &super::source_view::SourceCircle,
    ) -> Result<bool> {
        for item in self.cells.span_inputs(span) {
            let input = self.input(item.input);
            let points = input.nodes.map(|node| {
                let point = self.input_point(node);
                [
                    ExactRational::from_f64(point.x),
                    ExactRational::from_f64(point.y),
                ]
            });
            if !circle.ordinary_limits(self.source_catalog(), &points)? {
                return Ok(false);
            }
            if let Some(native) = &input.native
                && !self.source.native_circle_inputs(native.span, circle)?
            {
                return Ok(false);
            }
            // The owner declares this SAME ordinary circle over the whole
            // native input, so its retained subinterval inherits the locus.
            // An enclosing spherical cap can cross a seam or pole that the
            // declared circle never reaches; it cannot revoke that law.
            // Native inputs retain the original ray clock. Their longitude
            // lift uses this SAME ordinary meridian as its branch anchor;
            // source-free inputs use the declared literal straight guard.
        }
        Ok(true)
    }
    fn native_grid_curve(
        &self,
        dart: u32,
    ) -> Result<Option<super::source_placement::grid::SourceGridCurve>> {
        if !self.is_axis_guard(dart) {
            return Ok(None);
        }
        let nodes = self.span_nodes((dart / 2) as usize);
        let mut points = [
            self.source_exact_site(nodes[0])?,
            self.source_exact_site(nodes[1])?,
        ];
        if dart & 1 != 0 {
            points.reverse();
        }
        Ok(Some(
            super::source_placement::grid::SourceGridCurve::Literal(points),
        ))
    }
    fn native_span_coordinate_cover(&self, dart: u32) -> Result<Option<Bounds>> {
        if !self.is_axis_guard(dart) {
            let limits = [
                super::source_location::SourceSampleParameter::endpoint(
                    false,
                    ExactRational::zero(),
                ),
                super::source_location::SourceSampleParameter::endpoint(true, ExactRational::one()),
            ];
            return self.source_interval_coordinate_cover(
                dart,
                super::SpanSampling::Native,
                limits.each_ref(),
            );
        }
        let [first, last] = self
            .span_nodes((dart / 2) as usize)
            .map(|node| self.site(node).point);
        Ok(Some(Bounds::new_raw(
            first.x.min(last.x),
            first.y.min(last.y),
            first.x.max(last.x),
            first.y.max(last.y),
        )))
    }
    fn source_exact_interval_coordinate_cover(
        &self,
        dart: u32,
        sampling: super::SpanSampling,
        parameters: [&ExactRational; 2],
    ) -> Result<Option<Bounds>> {
        if matches!(sampling, super::SpanSampling::Original(_)) {
            return Ok(None);
        }
        if !self.is_axis_guard(dart) {
            let item = self.cells.first_span_input((dart / 2) as usize);
            let input = self.input(item.input);
            let Some(native) = &input.native else {
                return Ok(None);
            };
            let mut fractions = [parameters[0].round()?, parameters[1].round()?];
            if item.reversed ^ (dart & 1 != 0) {
                fractions = fractions.map(|fraction| 1.0 - fraction);
            }
            let [a, b] = input.nodes.map(|node| self.input_point(node));
            let anchor = [
                ExactRational::from_f64(a.x.midpoint(b.x)),
                ExactRational::zero(),
            ];
            let Some(covers) = self.source.native_interval_cover(
                native.span,
                native
                    .parameters
                    .each_ref()
                    .map(SourceSampleParameter::parameter),
                fractions,
            )?
            else {
                return Ok(None);
            };
            let mut result = None;
            for cover in covers {
                super::source_placement::include_periodic_cover(
                    self.source.frame(),
                    &anchor,
                    &mut result,
                    cover,
                )?;
            }
            // The native evaluator can reach either local endpoint after
            // rounding a numerical parameter there. Event positioning is
            // still included independently by the caller.
            for (fraction, point) in [(0.0, a), (1.0, b)] {
                if fractions[0].min(fractions[1]) <= fraction
                    && fraction <= fractions[0].max(fractions[1])
                {
                    let bounds = Bounds::new_raw(point.x, point.y, point.x, point.y);
                    if let Some(result) = &mut result {
                        result.include_bounds(bounds);
                    } else {
                        result = Some(bounds);
                    }
                }
            }
            return Ok(result);
        }
        let Some(hull) = self.native_span_coordinate_cover(dart)? else {
            return Ok(None);
        };
        let Some(cover) =
            super::intervals::straight_interval_cover(self, dart, sampling, parameters, None)?
        else {
            return Ok(None);
        };
        // The ordinary affine owner covers endpoint and interpolation rounding.
        // The actual literal guard additionally stays in its closed native hull,
        // including at a represented pole.
        Ok(Some(Bounds::new_raw(
            cover.minx().max(hull.minx()),
            cover.miny().max(hull.miny()),
            cover.maxx().min(hull.maxx()),
            cover.maxy().min(hull.maxy()),
        )))
    }

    fn source_interval_coordinate_cover(
        &self,
        dart: u32,
        sampling: super::SpanSampling,
        limits: [&super::source_location::SourceSampleParameter; 2],
    ) -> Result<Option<Bounds>> {
        if matches!(sampling, super::SpanSampling::Original(_)) {
            return super::source_placement::coordinate_cover(self, dart, sampling, limits);
        }
        let cover = self.source_exact_interval_coordinate_cover(
            dart,
            sampling,
            limits.map(SourceSampleParameter::parameter),
        )?;
        if cover.is_none() {
            return Ok(None);
        }
        super::source_placement::endpoint_cover(self, dart, sampling, limits, cover)
    }
    fn polygon_faces(&self) -> Option<PolygonFaces<'_>> {
        Some(
            self.source
                .original
                .conversion_polygon_support()
                .faces()
                .project(self.parents.as_slice()),
        )
    }
    fn visit_node_native_parameters<Visitor: FnMut(usize, ExactRational) -> Result<()>>(
        &self,
        node: u32,
        mut visit: Visitor,
    ) -> Result<super::source_location::OriginalSampleProjection> {
        match &self.site(node).origin {
            SiteOrigin::Node(old) => self.source.visit_node_native_parameters(*old, visit),
            SiteOrigin::Span {
                span,
                receipt:
                    SpanSiteReceipt::Sample {
                        sampling: super::SpanSampling::Native,
                        parameter,
                    },
            } => {
                let mut exact = true;
                let state = self.source.visit_original_native_intervals(
                    try_forward_dart(*span)?,
                    |interval| {
                        let source = self.source.original.as_ref();
                        let Some(station) = interval.spherical_sample_station(source, parameter)?
                        else {
                            exact = false;
                            return Ok(());
                        };
                        let probe = match parameter.event() {
                            Some(end) => {
                                let [first, last] = interval.directed();
                                if end { last.clone() } else { first.clone() }
                            },
                            None => interval.at(parameter.parameter())?,
                        };
                        if source.station_against(&station, &probe)?.is_eq() {
                            visit(interval.span(), probe)?;
                        } else {
                            exact = false;
                        }
                        Ok(())
                    },
                )?;
                Ok(if exact {
                    state
                } else {
                    super::source_location::OriginalSampleProjection::Unresolved
                })
            },
            // This visitor cannot express an algebraic source receipt or an original-root clock.
            SiteOrigin::Span { .. } => {
                Ok(super::source_location::OriginalSampleProjection::Unresolved)
            },
            SiteOrigin::Guard { .. } => {
                Ok(super::source_location::OriginalSampleProjection::Complete)
            },
        }
    }
    fn visit_spherical_node_stations<Visitor: FnMut(SphericalCarrierStation) -> Result<()>>(
        &self,
        node: u32,
        original: &RetainedSphericalSource,
        mut visit: Visitor,
    ) -> Result<super::source_location::OriginalSampleProjection> {
        use super::source_location::OriginalSampleProjection;
        match &self.site(node).origin {
            SiteOrigin::Node(old) => self
                .source
                .visit_spherical_node_stations(*old, original, visit),
            SiteOrigin::Span {
                receipt: SpanSiteReceipt::Station(station),
                ..
            } => {
                visit(station.clone())?;
                Ok(OriginalSampleProjection::Complete)
            },
            SiteOrigin::Span {
                span,
                receipt:
                    SpanSiteReceipt::Sample {
                        sampling: super::SpanSampling::Native,
                        parameter,
                    },
            } => {
                let mut exact = true;
                let state = self.source.visit_original_native_intervals(
                    try_forward_dart(*span)?,
                    |interval| {
                        if let Some(station) =
                            interval.spherical_sample_station(original, parameter)?
                        {
                            visit(station)?;
                        } else {
                            exact = false;
                        }
                        Ok(())
                    },
                )?;
                Ok(if exact {
                    state
                } else {
                    OriginalSampleProjection::Unresolved
                })
            },
            SiteOrigin::Span { .. } => Ok(OriginalSampleProjection::Unresolved),
            SiteOrigin::Guard { .. } => Ok(OriginalSampleProjection::Complete),
        }
    }
    fn original_native_rays(&self, span: usize) -> Option<[[f64; 3]; 2]> {
        self.source.original_native_rays(span)
    }
    fn visit_original_native_intervals<
        Visitor: FnMut(super::source_view::OriginalNativeInterval) -> Result<()>,
    >(
        &self,
        dart: u32,
        mut visit: Visitor,
    ) -> Result<super::source_location::OriginalSampleProjection> {
        let mut complete = true;
        for item in self.cells.span_inputs((dart / 2) as usize) {
            let Some(native) = &self.input(item.input).native else {
                continue;
            };
            if let Some(interval) = &native.retained {
                let interval = interval.clone();
                visit(if item.reversed ^ (dart & 1 != 0) {
                    interval.reverse()
                } else {
                    interval
                })?;
                continue;
            }
            let mut limits = native.parameters.each_ref();
            if item.reversed ^ (dart & 1 != 0) {
                limits.reverse();
            }
            let old = try_forward_dart(native.span)?;
            let mut settled = true;
            complete &= matches!(
                self.source
                    .visit_original_native_intervals(old, |interval| {
                        if let Some(interval) =
                            interval.restrict_spherical_samples(&self.source.original, limits)?
                        {
                            visit(interval)?;
                        } else {
                            settled = false;
                        }
                        Ok(())
                    })?,
                super::source_location::OriginalSampleProjection::Complete,
            ) && settled;
        }
        Ok(if complete {
            super::source_location::OriginalSampleProjection::Complete
        } else {
            super::source_location::OriginalSampleProjection::Unresolved
        })
    }

    fn original_native_face(&self, face: u32) -> Option<u32> {
        self.original_face(face)
            .and_then(|parent| self.source.original.original_native_face(parent))
    }

    fn visit_node_original_carriers<Visitor: FnMut(usize) -> Result<()>>(
        &self,
        node: u32,
        visit: Visitor,
    ) -> Result<()> {
        match &self.site(node).origin {
            SiteOrigin::Node(original) => {
                self.source.visit_node_original_carriers(*original, visit)
            },
            SiteOrigin::Span { span, .. } => self
                .source
                .visit_original_carriers(try_forward_dart(*span)?, visit),
            SiteOrigin::Guard { .. } => Ok(()),
        }
    }

    fn original_geometry(
        &self,
        address: &super::source_location::OriginalGeometryLocation,
    ) -> Result<[ExactRational; 2]> {
        self.source.original_geometry(address)
    }

    fn visit_original_carriers<Visitor: FnMut(usize) -> Result<()>>(
        &self,
        dart: u32,
        mut visit: Visitor,
    ) -> Result<()> {
        for item in self.cells.span_inputs((dart / 2) as usize) {
            if let Some(native) = &self.input(item.input).native {
                self.source
                    .visit_original_carriers((native.span as u32).wrapping_mul(2), &mut visit)?;
            }
        }
        Ok(())
    }

    fn row_selection(&self, row: usize) -> Result<CellSelection> {
        self.scoped_cells(OriginalScope::Feature(row))
    }
    fn polygon_selection(&self, polygon: usize) -> Result<CellSelection> {
        self.scoped_cells(OriginalScope::Polygon(polygon))
    }
    fn source_catalog(&self) -> &SourceCatalog {
        self.source.source_catalog()
    }
    fn restricts_original_support(&self) -> bool {
        true
    }
    fn current_drawing_envelopes(&self) -> Result<Option<Vec<crate::geometry::SourceEnvelope>>> {
        super::source_view::component_envelopes(self, |face| self.face_selected(face)).map(Some)
    }
    fn source_site(&self, node: u32) -> Result<Point> {
        Ok(self.site(node).point)
    }
    fn sample_native(&self, dart: u32, parameter: f64) -> Result<Point> {
        let item = self.cells.first_span_input((dart / 2) as usize);
        let input = self.input(item.input);
        let parameter = if item.reversed ^ (dart & 1 != 0) {
            1.0 - parameter
        } else {
            parameter
        };
        let [a, b] = input.nodes.map(|node| self.input_point(node));
        if parameter == 0.0 {
            return Ok(a);
        }
        #[expect(
            clippy::float_cmp,
            reason = "only the exact end of the sampler clock owns the endpoint"
        )]
        if parameter == 1.0 {
            return Ok(b);
        }
        let point = if let Some(native) = &input.native {
            self.source.sample_native_interval(
                native.span,
                native
                    .parameters
                    .each_ref()
                    .map(SourceSampleParameter::parameter),
                parameter,
            )?
        } else {
            // A literal source guard owns its closed coordinate hull, including
            // a represented pole. Interpolation roundoff cannot leave that hull.
            Point::new_raw_xy(
                interpolate_f64(a.x, b.x, parameter).clamp(a.x.min(b.x), a.x.max(b.x)),
                interpolate_f64(a.y, b.y, parameter).clamp(a.y.min(b.y), a.y.max(b.y)),
            )
        };
        let longitude = self
            .source
            .frame()
            .longitude()
            .nearest_longitude_alias(a.x.midpoint(b.x), point.x)
            .map_err(|error| GeometryErrorKind::message(error.to_string()))?;
        Ok(Point::new_raw_xy(longitude, point.y))
    }
    fn project_native(&self, dart: u32, point: Point) -> Result<f64> {
        let item = self.cells.first_span_input((dart / 2) as usize);
        let input = self.input(item.input);
        let parameter = if let Some(native) = &input.native {
            let parameter = self
                .source
                .project_native(try_forward_dart(native.span)?, point)?;
            let fraction = ExactRational::from_f64(parameter)
                .try_subtract(native.parameters[0].parameter())?
                .try_quotient(
                    &native.parameters[1]
                        .parameter()
                        .try_subtract(native.parameters[0].parameter())?,
                )?;
            if fraction.try_cmp(&ExactRational::zero())?.is_lt() {
                0.0
            } else if fraction.try_cmp(&ExactRational::one())?.is_gt() {
                1.0
            } else {
                fraction.round()?
            }
        } else {
            let [a, b] = input.nodes.map(|node| self.input_point(node));
            let vertical = same_topological_coordinate(a.x, b.x);
            let axis = |point: Point| if vertical { point.y } else { point.x };
            ((axis(point) - axis(a)) / (axis(b) - axis(a))).clamp(0.0, 1.0)
        };
        Ok(if item.reversed ^ (dart & 1 != 0) {
            1.0 - parameter
        } else {
            parameter
        })
    }
    fn source_intervals(&self, dart: u32) -> Result<Vec<(RootId, [f64; 2])>> {
        let mut roots = Vec::new();
        for item in self.cells.span_inputs((dart / 2) as usize) {
            if let Some(native) = &self.input(item.input).native {
                roots.extend(self.source.source_intervals(
                    try_forward_dart(native.span)? ^ u32::from(item.reversed) ^ (dart & 1),
                )?);
            }
        }
        Ok(super::coalesced_intervals(roots))
    }
    fn request_nodes(&self, nodes: &[u32], axes: CoordinateAxes) -> Result<Vec<RequestRowInput>> {
        Ok(nodes
            .iter()
            .map(|&node| RequestRowInput {
                axes,
                requests: self.site(node).requests.requests.clone(),
            })
            .collect())
    }
    fn original_endpoints(&self, node: u32, root: RootId) -> Result<[bool; 2]> {
        match &self.site(node).origin {
            SiteOrigin::Node(old) => self.source.original_endpoints(*old, root),
            SiteOrigin::Span { .. } | SiteOrigin::Guard { .. } => Ok([false; 2]),
        }
    }
    fn is_cut_bank(&self, node: u32) -> bool {
        self.publication_bank(node).is_some()
    }
    fn is_proof_carrier_port(&self, node: u32) -> bool {
        matches!(self.site(node).origin, SiteOrigin::Node(old) if self.source.is_transparent_carrier_port(old))
    }
    fn publication_bank(&self, node: u32) -> Option<bool> {
        let point = self.site(node).point;
        (self.both_banks
            && same_topological_coordinate(
                point.x.abs(),
                self.source.frame().longitude().half_period(),
            ))
        .then_some(point.x.is_sign_positive())
    }
    fn native_publication_causes(
        &self,
        node: u32,
        roots: &[RootRequest],
    ) -> Result<Vec<PublicationCause>> {
        let mut causes = match &self.site(node).origin {
            SiteOrigin::Node(old) => self.source.native_publication_causes(*old, roots)?,
            SiteOrigin::Span { .. } | SiteOrigin::Guard { .. } => Vec::new(),
        };
        if self.publication_bank(node).is_some() {
            causes.extend(
                roots
                    .iter()
                    .map(|request| PublicationCause::MeridianCut(request.root())),
            );
        }
        Ok(causes)
    }
    fn is_axis_guard(&self, dart: u32) -> bool {
        self.cells
            .span_inputs((dart / 2) as usize)
            .iter()
            .all(|item| self.input(item.input).native.is_none())
    }
}

impl SphericalWindowSource {
    /// Carry one original scope through the existing source-window ancestry.
    fn scoped_cells(&self, scope: OriginalScope) -> Result<CellSelection> {
        if self.domains.is_empty() {
            return Ok(CellSelection {
                faces: vec![false; self.face_count()],
                spans: vec![false; self.span_count()],
                nodes: vec![false; self.node_count()],
            });
        }
        let source = self.source.scoped_selection(scope)?;
        // Restricted face ancestry is already in the original semantic
        // quotient. The intermediate drawing's node/span masks are useful,
        // but its face mask is indexed by computational atlas face.
        let original = self.source.original.conversion_scope_support(Some(scope));
        let faces = self
            .parents
            .iter()
            .map(|parent| parent.is_some_and(|face| original.face(face)))
            .collect();
        let spans = (0..self.span_count())
            .map(|span| {
                self.cells.span_inputs(span).iter().any(|item| {
                    self.input(item.input)
                        .native
                        .as_ref()
                        .is_some_and(|native| source.span_selected(native.span))
                })
            })
            .collect();
        let nodes = (0..self.node_count())
            .map(|node| match &self.site(node as u32).origin {
                SiteOrigin::Node(node) => source.node_selected(*node as usize),
                SiteOrigin::Span { span, .. } => source.span_selected(*span),
                SiteOrigin::Guard { face } => original.face(*face),
            })
            .collect();
        let mut selection = CellSelection {
            faces,
            spans,
            nodes,
        };
        if self.both_banks {
            suppress_absorbed_banks(
                &self.source,
                &self.cells,
                &self.sites,
                &self.inputs,
                Some(scope),
                &mut selection,
            )?;
        }
        Ok(selection)
    }
}

impl CellTopology for SphericalWindowSource {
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

fn precision_error(detail: &'static str) -> crate::error::Error {
    GeometryErrorKind::UnrepresentableOutput {
        operation: "to_space",
        detail: format!(": {detail}").into(),
    }
    .into()
}

#[cfg(test)]
mod tests;
