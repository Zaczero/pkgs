//! Closed-cell selection and dimensionally absorbed output walks.
//!
//! Model kernels own canonical incidence and face sewing. This traversal joins
//! selected faces, traces their boundaries, splits point pinches and assembles
//! residual lines and isolated points without choosing coordinates or attributes.

use super::DartIncidence;
use crate::collections::directed_components::DirectedComponents;
use crate::error::{ResourceError, Result};
use crate::work::{Unmetered, Work};

mod boundary_stack;
mod rows;
use boundary_stack::BoundaryStack;
pub(in crate::geometry) use rows::{SourceCell, restricted_row_layouts, selected_row_layouts};

/// Paired-dart incidence of an admitted model-space arrangement.
///
/// Dart `2*span` follows `span_nodes(span)` and has its face on the left;
/// its twin is obtained with XOR one. Successors follow that same left face.
/// At least one face covers the domain, including an edge-free arrangement.
pub(in crate::geometry) trait CellTopology {
    /// Size of the canonical site namespace.
    fn node_count(&self) -> usize;
    /// Number of nondegenerate paired spans.
    fn span_count(&self) -> usize;
    /// Size of the complete sewn face namespace.
    fn face_count(&self) -> usize;
    /// Forward endpoint order, shared by the paired dart namespace.
    fn span_nodes(&self, span: usize) -> [u32; 2];
    /// One endpoint node of an admitted forward span; `end` selects the last.
    fn span_endpoint(&self, span: usize, end: bool) -> u32 {
        let [first, last] = self.span_nodes(span);
        if end { last } else { first }
    }
    /// Departure and arrival sites of an admitted dart, in traversal order.
    fn dart_nodes(&self, dart: u32) -> [u32; 2] {
        directed_nodes(|span| self.span_nodes(span), dart)
    }
    /// One endpoint in the dart's direction of travel; `end` selects arrival.
    fn dart_endpoint(&self, dart: u32, end: bool) -> u32 {
        self.span_endpoint((dart / 2) as usize, end ^ (dart & 1 != 0))
    }
    /// Sewn faces on the left and right of the admitted forward span.
    fn span_faces(&self, span: usize) -> [u32; 2] {
        span_darts(span).map(|dart| self.left_face(dart))
    }
    /// Sewn face on the left of this departure.
    fn left_face(&self, dart: u32) -> u32;
    /// Next departure along the same left-face boundary walk.
    fn successor(&self, dart: u32) -> u32;
    /// All outgoing departures at this canonical site.
    fn incident_darts(&self, node: u32) -> impl Iterator<Item = u32> + '_;
    /// Nodes with no incident span, paired with their containing model face.
    fn isolated_hosts(&self) -> impl Iterator<Item = (u32, u32)> + '_;
}

/// Encode one forward dart only if both directions fit the paired namespace.
pub(in crate::geometry) const fn try_forward_dart(span: usize) -> Result<u32, ResourceError> {
    if span > (u32::MAX / 2) as usize {
        return Err(ResourceError::SizeOverflow);
    }
    Ok((span as u32).wrapping_mul(2))
}

/// Forward departure of a span whose paired dart namespace was already admitted.
pub(in crate::geometry) fn forward_dart(span: usize) -> u32 {
    try_forward_dart(span).expect("admitted paired dart domain")
}

/// Forward and reverse darts of a span in the admitted paired namespace.
fn span_darts(span: usize) -> [u32; 2] {
    let forward = forward_dart(span);
    [forward, forward ^ 1]
}

/// Orient native or sparse-local span endpoints in the dart's travel order.
pub(in crate::geometry) fn directed_nodes(
    span_nodes: impl FnOnce(usize) -> [u32; 2],
    dart: u32,
) -> [u32; 2] {
    let [first, second] = span_nodes((dart / 2) as usize);
    if dart & 1 == 0 {
        [first, second]
    } else {
        [second, first]
    }
}

/// Owned and borrowed source pointers preserve one incidence delegation contract.
macro_rules! topology_pointer {
    ($source:ident, $pointer:ty) => {
        impl<$source: CellTopology> CellTopology for $pointer {
            fn node_count(&self) -> usize {
                std::ops::Deref::deref(self).node_count()
            }
            fn span_count(&self) -> usize {
                std::ops::Deref::deref(self).span_count()
            }
            fn face_count(&self) -> usize {
                std::ops::Deref::deref(self).face_count()
            }
            fn span_nodes(&self, span: usize) -> [u32; 2] {
                std::ops::Deref::deref(self).span_nodes(span)
            }
            fn dart_nodes(&self, dart: u32) -> [u32; 2] {
                std::ops::Deref::deref(self).dart_nodes(dart)
            }
            fn span_endpoint(&self, span: usize, end: bool) -> u32 {
                std::ops::Deref::deref(self).span_endpoint(span, end)
            }
            fn dart_endpoint(&self, dart: u32, end: bool) -> u32 {
                std::ops::Deref::deref(self).dart_endpoint(dart, end)
            }
            fn span_faces(&self, span: usize) -> [u32; 2] {
                std::ops::Deref::deref(self).span_faces(span)
            }
            fn left_face(&self, dart: u32) -> u32 {
                std::ops::Deref::deref(self).left_face(dart)
            }
            fn successor(&self, dart: u32) -> u32 {
                std::ops::Deref::deref(self).successor(dart)
            }
            fn incident_darts(&self, node: u32) -> impl Iterator<Item = u32> + '_ {
                std::ops::Deref::deref(self).incident_darts(node)
            }
            fn isolated_hosts(&self) -> impl Iterator<Item = (u32, u32)> + '_ {
                std::ops::Deref::deref(self).isolated_hosts()
            }
        }
    };
}

topology_pointer!(C, std::sync::Arc<C>);
topology_pointer!(C, &C);

/// Selected relatively open cells; the traversal takes their downward closure.
pub(in crate::geometry) struct CellSelection<F = bool> {
    /// Selected relatively open two-dimensional cells.
    pub(in crate::geometry) faces: Vec<F>,
    /// Selected relatively open one-dimensional cells.
    pub(in crate::geometry) spans: Vec<bool>,
    /// Selected zero-dimensional cells before higher-dimensional absorption.
    pub(in crate::geometry) nodes: Vec<bool>,
}

impl CellSelection {
    /// Include the native boundary of selected faces and spans. Existing
    /// explicit lower-dimensional support remains selected.
    #[expect(
        clippy::indexing_slicing,
        reason = "the selection columns share the topology that issues all incidence IDs"
    )]
    pub(in crate::geometry) fn close_downward<C: CellTopology + ?Sized>(
        &mut self,
        topology: &C,
    ) -> Result<()> {
        let Self {
            faces,
            spans,
            nodes,
        } = self;
        for (span, selected) in spans.iter_mut().enumerate() {
            let dart = try_forward_dart(span)?;
            *selected |= faces[topology.left_face(dart) as usize]
                || faces[topology.left_face(dart ^ 1) as usize];
            if *selected {
                for node in topology.span_nodes(span) {
                    nodes[node as usize] = true;
                }
            }
        }
        for (node, face) in topology.isolated_hosts() {
            nodes[node as usize] |= faces[face as usize];
        }
        Ok(())
    }

    /// Selected open face in the native topology that supplied the columns.
    #[expect(
        clippy::indexing_slicing,
        reason = "an admitted face addresses its own selection column"
    )]
    pub(in crate::geometry) fn face_selected(&self, face: usize) -> bool {
        self.faces[face]
    }

    /// Whether either face incident to this span is selected.
    pub(in crate::geometry) fn has_incident_area<C: CellTopology + ?Sized>(
        &self,
        topology: &C,
        span: usize,
    ) -> bool {
        let dart = forward_dart(span);
        self.face_selected(topology.left_face(dart) as usize)
            || self.face_selected(topology.left_face(dart ^ 1) as usize)
    }

    /// Whether this span belongs to the closure of the selected geometry.
    pub(in crate::geometry) fn covers_span<C: CellTopology + ?Sized>(
        &self,
        topology: &C,
        span: usize,
    ) -> bool {
        self.span_selected(span) || self.has_incident_area(topology, span)
    }

    /// Stored open-span selection, without consulting its incident faces.
    #[expect(
        clippy::indexing_slicing,
        reason = "an admitted span addresses its own selection column"
    )]
    pub(in crate::geometry) fn span_selected(&self, span: usize) -> bool {
        self.spans[span]
    }

    /// Stored node selection, without consulting its adjacent support.
    #[expect(
        clippy::indexing_slicing,
        reason = "an admitted node addresses its own selection column"
    )]
    pub(in crate::geometry) fn node_selected(&self, node: usize) -> bool {
        self.nodes[node]
    }

    /// Record the selection of an admitted open span.
    #[expect(
        clippy::indexing_slicing,
        reason = "the span is issued by the topology whose column this writes"
    )]
    pub(in crate::geometry) fn set_span(&mut self, span: usize, selected: bool) {
        self.spans[span] = selected;
    }

    /// Record the selection of an admitted node.
    #[expect(
        clippy::indexing_slicing,
        reason = "the node is issued by the topology whose column this writes"
    )]
    pub(in crate::geometry) fn set_node(&mut self, node: usize, selected: bool) {
        self.nodes[node] = selected;
    }

    /// Keep either support contribution to this admitted node.
    #[expect(
        clippy::indexing_slicing,
        reason = "the node is issued by the topology whose column this writes"
    )]
    pub(in crate::geometry) fn union_node(&mut self, node: usize, selected: bool) {
        self.nodes[node] |= selected;
    }
}

/// Selected face identity; different occupied labels retain their interface.
pub(in crate::geometry) trait FaceLabel: Copy + Eq {
    /// Whether the face participates; equality additionally controls merging.
    fn is_selected(self) -> bool;
}

impl FaceLabel for bool {
    fn is_selected(self) -> bool {
        self
    }
}

impl FaceLabel for Option<usize> {
    fn is_selected(self) -> bool {
        self.is_some()
    }
}

/// Selected areal support before a model kernel chooses ring representations.
pub(in crate::geometry) enum ArealLayout {
    /// No selected open face survives.
    Empty,
    /// The complete model domain, with no boundary cycle.
    Full,
    /// Closed cycles grouped by edge-connected selected-face component.
    Boundaries(Vec<(usize, CellWalk)>),
}

/// A nonempty directed walk in the canonical paired-dart namespace.
///
/// Darts retain curve identity even when distinct branches have equal endpoint
/// nodes. Coordinates and node sequences are derived by the model owner.
pub(in crate::geometry) struct CellWalk {
    darts: Vec<u32>,
}

impl CellWalk {
    /// Bind a nonempty checked directed route to this topology's dart namespace.
    pub(in crate::geometry) fn from_darts(darts: Vec<u32>) -> Self {
        debug_assert!(!darts.is_empty());
        Self { darts }
    }

    /// Directed canonical edges in traversal order.
    pub(in crate::geometry) fn darts(&self) -> &[u32] {
        &self.darts
    }

    /// Visit the first departure site and then each successive arrival site.
    pub(in crate::geometry) fn nodes<'a>(
        &'a self,
        topology: &'a impl CellTopology,
    ) -> impl Iterator<Item = u32> + 'a {
        self.darts
            .first()
            .map(|&dart| topology.dart_endpoint(dart, false))
            .into_iter()
            .chain(
                self.darts
                    .iter()
                    .map(move |&dart| topology.dart_endpoint(dart, true)),
            )
    }
}

/// Natural output dimensions, with no absorbed lines or isolated points.
pub(in crate::geometry) struct SelectedLayout {
    /// Face components and their closed directed boundary cycles.
    pub(in crate::geometry) areal: ArealLayout,
    /// Maximal residual chains, split at branch and endpoint sites.
    pub(in crate::geometry) lines: Vec<CellWalk>,
    /// Selected sites outside all selected faces and spans.
    pub(in crate::geometry) points: Vec<u32>,
}

impl SelectedLayout {
    /// Carry a layout through subdivision with unchanged faces and original-site IDs.
    ///
    /// `expand` appends the nonempty directed replacement of each original dart.
    /// New sites lie inside those carriers; original point IDs stay unchanged.
    /// Cuts, identifications and restrictions require their own selection.
    pub(in crate::geometry) fn subdivided(
        self,
        mut expand: impl FnMut(u32, &mut Vec<u32>),
    ) -> Self {
        let mut subdivide = |walk: CellWalk| {
            let mut darts = Vec::with_capacity(walk.darts.len());
            for dart in walk.darts {
                expand(dart, &mut darts);
            }
            debug_assert!(!darts.is_empty(), "subdivision preserves a nonempty walk");
            CellWalk { darts }
        };
        Self {
            areal: match self.areal {
                ArealLayout::Empty => ArealLayout::Empty,
                ArealLayout::Full => ArealLayout::Full,
                ArealLayout::Boundaries(walks) => ArealLayout::Boundaries(
                    walks
                        .into_iter()
                        .map(|(face, walk)| (face, subdivide(walk)))
                        .collect(),
                ),
            },
            lines: self.lines.into_iter().map(subdivide).collect(),
            points: self.points,
        }
    }
}

/// Build output walks from one canonical graph and its selection.
///
/// Boolean faces merge into ordinary occupied components. Distinct occupied
/// labels retain both sides of their interface, allowing one partition traversal
/// to produce many recipients without a separate graph scan for each.
pub(in crate::geometry) fn selected_layout<F: FaceLabel>(
    topology: &impl CellTopology,
    selection: &CellSelection<F>,
) -> SelectedLayout {
    selected_layout_with_work(topology, selection, &mut Unmetered).expect("unmetered layout")
}

/// Bound scratch and actual traversals in the same native layout owner.
pub(in crate::geometry) fn selected_layout_with_work<F: FaceLabel>(
    topology: &impl CellTopology,
    selection: &CellSelection<F>,
    work: &mut impl Work,
) -> Result<SelectedLayout> {
    Ok(selected_layout_impl(topology, selection.into(), false, work)?.0)
}

/// Build selected boundary walks and retain the connected-face roots for both
/// selected and unselected cells from the same incidence pass.
///
/// The returned column is indexed by original face ID. Equal entries identify
/// edge-connected faces with equal selection labels.
pub(in crate::geometry) fn selected_layout_with_components<F: FaceLabel>(
    topology: &impl CellTopology,
    selection: &CellSelection<F>,
) -> (SelectedLayout, Vec<usize>) {
    selected_layout_with_components_and_work(topology, selection, &mut Unmetered)
        .expect("unmetered layout")
}

/// Bound the selected layout while retaining original face-component roots.
pub(in crate::geometry) fn selected_layout_with_components_and_work<F: FaceLabel>(
    topology: &impl CellTopology,
    selection: &CellSelection<F>,
    work: &mut impl Work,
) -> Result<(SelectedLayout, Vec<usize>)> {
    selected_layout_impl(topology, selection.into(), true, work)
}

/// Source labels with optional explicitly selected open lines and points.
#[derive(Clone, Copy)]
struct LayoutInput<'a, F> {
    faces: &'a [F],
    lower: Option<LowerCells<'a>>,
}

impl<F: FaceLabel> LayoutInput<'_, F> {
    /// Read the label, not just occupancy: distinct occupied labels keep their interface.
    #[expect(
        clippy::indexing_slicing,
        reason = "face labels share the incidence topology's face ordinals"
    )]
    const fn label(&self, face: usize) -> F {
        self.faces[face]
    }
}

/// The lower-dimensional selections share the issuing topology's ordinals.
#[derive(Clone, Copy)]
struct LowerCells<'a> {
    spans: &'a [bool],
    nodes: &'a [bool],
}

impl LowerCells<'_> {
    #[expect(
        clippy::indexing_slicing,
        reason = "the selection belongs to the topology supplying the span ordinal"
    )]
    const fn selects_span(self, span: usize) -> bool {
        self.spans[span]
    }
}

impl<'a, F> From<&'a CellSelection<F>> for LayoutInput<'a, F> {
    fn from(selection: &'a CellSelection<F>) -> Self {
        Self {
            faces: &selection.faces,
            lower: Some(LowerCells {
                spans: &selection.spans,
                nodes: &selection.nodes,
            }),
        }
    }
}

/// Mutually exclusive areal boundary sides or residual line support for one span.
#[derive(Clone, Copy)]
struct SpanSupport(u8);

impl SpanSupport {
    const EMPTY: Self = Self(0);
    const LINE: Self = Self(0b100);

    const fn boundary(left: bool, right: bool) -> Self {
        Self(left as u8 | ((right as u8) << 1))
    }

    const fn sides(self) -> [bool; 2] {
        [self.0 & 1 != 0, self.0 & 2 != 0]
    }

    const fn selects_line(self) -> bool {
        self.0 == Self::LINE.0
    }

    /// Read one side of a span by the admitted paired topology's dart ordinal.
    #[expect(
        clippy::indexing_slicing,
        reason = "boundary darts are issued by the topology that sized the span column"
    )]
    const fn selects_dart(rows: &[Self], dart: u32) -> bool {
        rows[(dart / 2) as usize].0 & (1 << (dart & 1)) != 0
    }
}

#[expect(
    clippy::panic_in_result_fn,
    reason = "the admitted rotation and paired face labels give a permutation of selected boundary departures; keep the closure and termination checks"
)]
fn selected_layout_impl<F: FaceLabel>(
    topology: &impl CellTopology,
    selection: LayoutInput<'_, F>,
    include_unselected_components: bool,
    work: &mut impl Work,
) -> Result<(SelectedLayout, Vec<usize>)> {
    debug_assert_eq!(selection.faces.len(), topology.face_count());
    if let Some(lower) = selection.lower {
        debug_assert_eq!(lower.spans.len(), topology.span_count());
        debug_assert_eq!(lower.nodes.len(), topology.node_count());
    }
    let endpoint = |dart| topology.dart_endpoint(dart, false);
    work.charge_product_into_error(topology.face_count(), 1)?;
    work.charge_product_into_error(topology.span_count(), 2)?;
    let mut face_components = DirectedComponents::new(topology.face_count());
    let mut support = vec![SpanSupport::EMPTY; topology.span_count()];
    let points = {
        let mut covered = if selection.lower.is_some() {
            work.charge_product_into_error(topology.node_count(), 2)?;
            Some(vec![false; topology.node_count()])
        } else {
            None
        };
        for (span, support) in support.iter_mut().enumerate() {
            work.charge_into_error(1)?;
            let [left, right] = topology.span_faces(span).map(|face| face as usize);
            let [left_label, right_label] = [left, right].map(|face| selection.label(face));
            if left_label == right_label
                && (include_unselected_components || left_label.is_selected())
            {
                face_components.join_into_with_work(left, right, work)?;
            }
            let [left_selected, right_selected] =
                [left_label, right_label].map(FaceLabel::is_selected);
            let has_area = left_selected || right_selected;
            let has_line = !has_area
                && selection
                    .lower
                    .is_some_and(|lower| lower.selects_span(span));
            if has_area && left_label != right_label {
                *support = SpanSupport::boundary(left_selected, right_selected);
            } else if has_line {
                *support = SpanSupport::LINE;
            }
            if (has_area || has_line)
                && let Some(covered) = &mut covered
            {
                for node in topology.span_nodes(span) {
                    #[expect(
                        clippy::indexing_slicing,
                        reason = "accepted span endpoints belong to the original node coverage column"
                    )]
                    let present = &mut covered[node as usize];
                    *present = true;
                }
            }
        }
        if let (Some(mut covered), Some(lower)) = (covered, selection.lower) {
            for (node, face) in topology.isolated_hosts() {
                work.charge_into_error(1)?;
                #[expect(
                    clippy::indexing_slicing,
                    reason = "isolated hosts identify nodes in the same lower-support census"
                )]
                let present = &mut covered[node as usize];
                *present |= selection.label(face as usize).is_selected();
            }
            lower
                .nodes
                .iter()
                .zip(covered)
                .enumerate()
                .filter_map(|(node, (&selected, covered))| {
                    (selected && !covered).then_some(node as u32)
                })
                .collect()
        } else {
            Vec::new()
        }
    };
    let walks = {
        let mut walks = Vec::new();
        let darts = support.len().strict_mul(2);
        work.charge_product_into_error(darts, 2)?;
        work.charge_product_into_error(topology.node_count(), 1)?;
        let mut visited = vec![false; darts];
        let mut stack = BoundaryStack::new(topology.node_count());
        for (start, selected) in support
            .iter()
            .copied()
            .flat_map(SpanSupport::sides)
            .enumerate()
        {
            if !selected {
                continue;
            }
            #[expect(
                clippy::indexing_slicing,
                reason = "selected departure sides and visit slots are issued by the same span census"
            )]
            let already_visited = visited[start];
            if already_visited {
                continue;
            }
            let start = u32::try_from(start).expect("admitted dart domain");
            let component = face_components
                .representative_with_work(topology.left_face(start) as usize, work)?;
            let mut dart = start;
            loop {
                work.charge_into_error(1)?;
                #[expect(
                    clippy::indexing_slicing,
                    reason = "all visited departures are issued by the same topology that sized this column"
                )]
                let visited_dart = &mut visited[dart as usize];
                assert!(!*visited_dart, "a selected boundary closes at its seed");
                *visited_dart = true;
                if let Some(cycle) = stack.visit(dart, &endpoint, work).map_err(Into::into)? {
                    walks.push((component, cycle));
                }
                let mut next = topology.successor(dart);
                let mut crossed = 0_usize;
                while !SpanSupport::selects_dart(&support, next) {
                    work.charge_into_error(1)?;
                    debug_assert!(
                        {
                            let left = selection.label(topology.left_face(next) as usize);
                            left.is_selected()
                                && left == selection.label(topology.left_face(next ^ 1) as usize)
                        },
                        "boundary continuation crosses a selected internal interface",
                    );
                    next = topology.successor(next ^ 1);
                    crossed = crossed.wrapping_add(1);
                    assert!(crossed <= darts, "selected boundary fan closes");
                }
                dart = next;
                if dart == start {
                    let cycle = stack.close(start, &endpoint, work).map_err(Into::into)?;
                    walks.push((component, cycle));
                    break;
                }
            }
        }
        walks
    };
    let components = if include_unselected_components {
        face_components.into_representatives_with_work(work)?
    } else {
        drop(face_components);
        Vec::new()
    };
    work.charge_product_into_error(selection.faces.len(), 1)?;
    let areal = if walks.is_empty() {
        if selection
            .faces
            .iter()
            .all(|&selected| selected.is_selected())
        {
            ArealLayout::Full
        } else {
            ArealLayout::Empty
        }
    } else {
        ArealLayout::Boundaries(walks)
    };
    let lines = if selection.lower.is_some() {
        trace_lines(
            topology.node_count(),
            topology.span_count(),
            |span| topology.span_nodes(span),
            |node| topology.incident_darts(node),
            |span| {
                #[expect(
                    clippy::indexing_slicing,
                    reason = "the tracer enumerates the same admitted spans that supplied this support"
                )]
                let support = support[span];
                support.selects_line()
            },
            work,
        )?
    } else {
        Vec::new()
    };
    Ok((
        SelectedLayout {
            areal,
            lines,
            points,
        },
        components,
    ))
}

/// Trace only selected face boundaries, without staging line or point support.
pub(in crate::geometry) fn selected_areal_layout<F: FaceLabel>(
    topology: &impl CellTopology,
    faces: &[F],
) -> SelectedLayout {
    let selection = LayoutInput { faces, lower: None };
    selected_layout_impl(topology, selection, false, &mut Unmetered)
        .expect("unmetered areal layout")
        .0
}

/// Derive all labelled areal recipients in one shared boundary sweep.
/// Labels refer to the supplied recipient namespace, independently of original
/// source records. Each component retains its shell-before-hole walk order.
pub(in crate::geometry) fn partition_layouts(
    topology: &impl CellTopology,
    owners: &[Option<usize>],
    count: usize,
) -> Vec<SelectedLayout> {
    selected_areal_layout(topology, owners)
        .areal
        .by_recipient(owners, count)
}

impl ArealLayout {
    /// Group an already traced labelled partition by its admitted recipient IDs.
    /// `owners` is the same face column used to trace these boundary walks.
    pub(in crate::geometry) fn by_recipient(
        self,
        owners: &[Option<usize>],
        count: usize,
    ) -> Vec<SelectedLayout> {
        #[expect(
            clippy::indexing_slicing,
            reason = "each traced component refers to its issuing face and an admitted recipient row"
        )]
        const fn recipient<'row>(
            rows: &'row mut [SelectedLayout],
            owners: &[Option<usize>],
            component: usize,
        ) -> &'row mut ArealLayout {
            let row = owners[component].expect("selected component has a recipient");
            &mut rows[row].areal
        }

        let mut rows = std::iter::repeat_with(|| SelectedLayout {
            areal: Self::Empty,
            lines: Vec::new(),
            points: Vec::new(),
        })
        .take(count)
        .collect::<Vec<_>>();
        match self {
            Self::Empty => {},
            Self::Full => {
                *recipient(&mut rows, owners, 0) = Self::Full;
            },
            Self::Boundaries(walks) => {
                for (component, walk) in walks {
                    let areal = recipient(&mut rows, owners, component);
                    if matches!(areal, Self::Empty) {
                        *areal = Self::Boundaries(Vec::new());
                    }
                    let Self::Boundaries(walks) = areal else {
                        unreachable!("bounded components do not share a Full recipient")
                    };
                    walks.push((component, walk));
                }
            },
        }
        rows
    }
}

/// Trace a sparse subset's residual chains using only its endpoint incidence.
///
/// The admitted span IDs occur once. Returned darts belong to that same graph,
/// including closed curve branches; no coordinate evaluation or noding occurs.
#[expect(
    clippy::indexing_slicing,
    reason = "local spans are issued in the shared order of the endpoint and source-span columns"
)]
pub(in crate::geometry) fn selected_lines(
    topology: &impl CellTopology,
    spans: &[usize],
) -> Vec<CellWalk> {
    match spans {
        [] => return Vec::new(),
        [span] => {
            let forward = forward_dart(*span);
            return vec![CellWalk {
                darts: vec![forward],
            }];
        },
        [_, _, ..] => {},
    }
    let mut edges = spans
        .iter()
        .map(|&span| topology.span_nodes(span))
        .collect::<Vec<_>>();
    let node_count = {
        let mut nodes = edges.iter().flatten().copied().collect::<Vec<_>>();
        nodes.sort_unstable();
        nodes.dedup();
        let local = |node| {
            u32::try_from(nodes.binary_search(&node).expect("line endpoint"))
                .expect("admitted node domain")
        };
        for edge in &mut edges {
            *edge = edge.map(local);
        }
        nodes.len()
    };
    let incidence = DartIncidence::from_spans(node_count, &edges, |edge| *edge)
        .expect("a selected subset fits the admitted topology's dart domain");
    let mut lines = trace_lines(
        node_count,
        edges.len(),
        |span| edges[span],
        |node| incidence.outgoing(node).iter().copied(),
        |_| true,
        &mut Unmetered,
    )
    .expect("unmetered residual walks");
    for line in &mut lines {
        for dart in &mut line.darts {
            let span = spans[(*dart / 2) as usize];
            let forward = forward_dart(span);
            *dart = forward | (*dart & 1);
        }
    }
    lines
}

fn trace_lines<I: Iterator<Item = u32>>(
    node_count: usize,
    span_count: usize,
    span_nodes: impl Fn(usize) -> [u32; 2],
    incident: impl Fn(u32) -> I,
    selected: impl Fn(usize) -> bool,
    work: &mut impl Work,
) -> Result<Vec<CellWalk>> {
    #[expect(
        clippy::indexing_slicing,
        reason = "both start ordinals and walked darts address spans in this same trace"
    )]
    const fn used_span(used: &[bool], span: usize) -> bool {
        used[span]
    }

    let endpoints = |dart| directed_nodes(&span_nodes, dart);
    work.charge_product_into_error(node_count, 1)?;
    work.charge_product_into_error(span_count, 4)?;
    let mut degree = vec![0_u32; node_count];
    for span in 0..span_count {
        if selected(span) {
            for node in span_nodes(span) {
                #[expect(
                    clippy::indexing_slicing,
                    reason = "each residual span endpoint belongs to this incidence's node domain"
                )]
                let count = &mut degree[node as usize];
                *count = count.wrapping_add(1);
            }
        }
    }
    #[expect(
        clippy::indexing_slicing,
        reason = "the incidence issues node IDs in the aligned degree census"
    )]
    let degree_at = |node: u32| degree[node as usize];
    let mut used = vec![false; span_count];
    let mut lines = Vec::new();
    for closed in [false, true] {
        for span in 0..span_count {
            if !selected(span) || used_span(&used, span) {
                continue;
            }
            let [mut dart, reverse] = span_darts(span);
            if !closed {
                let [first, second] = span_nodes(span);
                if degree_at(first) == 2 {
                    if degree_at(second) == 2 {
                        continue;
                    }
                    dart = reverse;
                }
            }
            let mut darts = Vec::new();
            loop {
                work.charge_into_error(1)?;
                #[expect(
                    clippy::indexing_slicing,
                    reason = "darts are issued in this trace's canonical paired-span namespace"
                )]
                let visited = &mut used[(dart / 2) as usize];
                *visited = true;
                let [_, target] = endpoints(dart);
                darts.push(dart);
                if degree_at(target) != 2 {
                    break;
                }
                let mut next = None;
                for candidate in incident(target) {
                    work.charge_into_error(1)?;
                    let span = (candidate / 2) as usize;
                    if selected(span) && !used_span(&used, span) {
                        next = Some(candidate);
                        break;
                    }
                }
                let Some(next) = next else { break };
                dart = next;
            }
            lines.push(CellWalk { darts });
        }
    }
    Ok(lines)
}

#[cfg(test)]
mod tests {
    use super::{ResourceError, span_darts, try_forward_dart};

    #[test]
    fn both_directions_fit_the_admitted_span_domain() {
        let final_span = (u32::MAX / 2) as usize;
        assert_eq!(span_darts(0), [0, 1]);
        assert_eq!(span_darts(final_span), [u32::MAX ^ 1, u32::MAX]);
        for span in [final_span.wrapping_add(1), usize::MAX] {
            assert!(matches!(
                try_forward_dart(span),
                Err(ResourceError::SizeOverflow)
            ));
        }
    }
}
