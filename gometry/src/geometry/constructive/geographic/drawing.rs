//! Source-labelled native comparisons and their actual encoded coordinates.
//!
//! Physical incidence retains input ordinals. Curve publication uses each
//! directed span's own encoded endpoints; point supports select one actual native
//! spelling independently of curve traversal.

use crate::geometry::Point;
use crate::geometry::graph::CellTopology;
use crate::geometry::overlay::DerivedPlanarDrawing;
use crate::geometry::topology::{DerivedChartTopology, DerivedSphericalDrawing};

/// Native incidence and the user-authored input labels needed by constructive operations.
///
/// The site and span queries project only proxy incidence and endpoint/direction
/// facts. Provider-specific clocks and donor data stay with the original drawing.
pub(super) trait InputDrawing {
    /// Caller-owned interval labels, never a new original source catalogue.
    type InputLabel;
    /// Complete sewn native cell namespace.
    fn native_cells(&self) -> &impl CellTopology;
    /// Label behind one immutable input-proxy ordinal.
    fn input_label(&self, input: u32) -> &Self::InputLabel;
    /// Contributing proxy ordinals and genuine proxy-endpoint flags.
    fn site_input_endpoints(&self, node: u32) -> impl Iterator<Item = (u32, [bool; 2])>;
    /// Input ordinals and traversal reversal on one canonical forward span.
    fn span_input_directions(&self, span: usize) -> impl Iterator<Item = (u32, bool)>;
    /// Actual encoded points of one directed departure, including its own bank/gauge.
    fn encoded_dart_points(&self, dart: u32) -> [Point; 2];
    /// Actual encoded image of a node returned by `isolated_hosts`.
    fn encoded_isolated_point(&self, node: u32) -> Point;
    /// A point support needs one actual native spelling, not a curve-wide representative.
    fn point_image(&self, node: u32) -> Point {
        let cells = self.native_cells();
        let dart = cells.incident_darts(node).next();
        dart.map_or_else(
            || self.encoded_isolated_point(node),
            |dart| self.encoded_dart_points(dart)[0],
        )
    }
    /// Actual world direction when the native model supplies a spherical inverse.
    fn world_ray(&self, _node: u32) -> Option<[f64; 3]> {
        None
    }
}

impl<B> InputDrawing for DerivedPlanarDrawing<B> {
    type InputLabel = B;

    fn native_cells(&self) -> &impl CellTopology {
        Self::cells(self)
    }
    fn input_label(&self, input: u32) -> &B {
        Self::binding(self, input)
    }
    fn site_input_endpoints(&self, node: u32) -> impl Iterator<Item = (u32, [bool; 2])> {
        Self::site_uses(self, node)
            .iter()
            .map(|use_| (use_.input, use_.endpoints))
    }
    fn span_input_directions(&self, span: usize) -> impl Iterator<Item = (u32, bool)> {
        Self::span_uses(self, span)
            .iter()
            .map(|use_| (use_.input, use_.reversed))
    }
    fn encoded_dart_points(&self, dart: u32) -> [Point; 2] {
        let nodes = Self::cells(self).dart_nodes(dart);
        nodes.map(|node| Self::point(self, node).point())
    }
    fn encoded_isolated_point(&self, node: u32) -> Point {
        Self::point(self, node).point()
    }
}

impl<B> InputDrawing for DerivedSphericalDrawing<B> {
    type InputLabel = B;

    fn native_cells(&self) -> &impl CellTopology {
        self
    }
    fn input_label(&self, input: u32) -> &B {
        Self::binding(self, input)
    }
    fn site_input_endpoints(&self, node: u32) -> impl Iterator<Item = (u32, [bool; 2])> {
        Self::site_uses(self, node)
            .iter()
            .map(|use_| (use_.input, use_.endpoints))
    }
    fn span_input_directions(&self, span: usize) -> impl Iterator<Item = (u32, bool)> {
        Self::span_uses(self, span)
    }
    fn encoded_dart_points(&self, dart: u32) -> [Point; 2] {
        let nodes = self.dart_nodes(dart);
        nodes.map(|node| Self::point(self, node))
    }
    fn encoded_isolated_point(&self, node: u32) -> Point {
        Self::point(self, node)
    }
    fn world_ray(&self, node: u32) -> Option<[f64; 3]> {
        Some(self.ray(node))
    }
}

impl<B> InputDrawing for DerivedChartTopology<B> {
    type InputLabel = B;

    fn native_cells(&self) -> &impl CellTopology {
        self
    }
    fn input_label(&self, input: u32) -> &B {
        Self::binding(self, input)
    }
    fn site_input_endpoints(&self, node: u32) -> impl Iterator<Item = (u32, [bool; 2])> {
        Self::site_uses(self, node)
            .iter()
            .map(|use_| (use_.input, use_.endpoints))
    }
    fn span_input_directions(&self, span: usize) -> impl Iterator<Item = (u32, bool)> {
        Self::span_uses(self, span)
    }
    fn encoded_dart_points(&self, dart: u32) -> [Point; 2] {
        Self::dart_points(self, dart)
    }
    fn encoded_isolated_point(&self, node: u32) -> Point {
        Self::isolated_point(self, node)
    }
}

/// Admit one directed areal boundary per primitive after native contraction.
///
/// Encoding can leave a retraced excursion with no area transition. Its input
/// bindings remain in the drawing, but it is not part of the areal cycle.
/// Nonzero spans must have unit multiplicity and form one directed simple cycle;
/// crossings, pinches, disconnected cycles and erased area still need refinement.
/// Orientation remains the caller's winding or area policy.
///
/// The producer has already admitted the continuous primitive. `label` maps its
/// proxy bindings into `0..ring_count`; original area and proof-only inputs do
/// not contribute. This query preserves all drawing and field correspondence.
pub(super) fn simple_cycles<D: InputDrawing>(
    drawing: &D,
    ring_count: usize,
    label: impl Fn(&D::InputLabel) -> Option<usize>,
) -> Vec<bool> {
    let cells = drawing.native_cells();
    let mut invalid = vec![false; ring_count];
    let mut edges = Vec::new();
    let mut uses = Vec::new();
    for span in 0..cells.span_count() {
        let dart = (span as u32).wrapping_mul(2);
        if cells.left_face(dart) == cells.left_face(dart ^ 1) {
            continue;
        }
        uses.clear();
        uses.extend(
            drawing
                .span_input_directions(span)
                .filter_map(|(input, reversed)| {
                    label(drawing.input_label(input)).map(|ring| (ring, reversed))
                }),
        );
        uses.sort_unstable_by_key(|&(ring, _)| ring);
        for group in uses.chunk_by(|first, last| first.0 == last.0) {
            let [first, ..] = group else {
                continue;
            };
            let ring = first.0;
            let delta = group.iter().fold(0_i64, |sum, &(_, reversed)| {
                sum.wrapping_add(if reversed { -1 } else { 1 })
            });
            if delta == 0 {
                continue;
            }
            if delta != 1 && delta != -1 {
                *invalid
                    .get_mut(ring)
                    .expect("input labels name admitted rings") = true;
                continue;
            }
            let mut nodes = cells.span_nodes(span);
            if delta < 0 {
                nodes.reverse();
            }
            edges.push((ring, nodes[0], nodes[1]));
        }
    }

    // Summarize each labelled span once, rather than rescanning its complete
    // ancestry for every incident node and primitive. This operation-local view
    // retains only net boundary direction; it never replaces source provenance.
    edges.sort_unstable_by_key(|&(ring, start, _)| (ring, start));
    let mut valid = vec![false; ring_count];
    let mut incoming = Vec::new();
    for group in edges.chunk_by(|first, last| first.0 == last.0) {
        let [first, ..] = group else {
            continue;
        };
        let (ring, start, _) = *first;
        if *invalid
            .get(ring)
            .expect("net boundary edges name admitted rings")
            || group
                .array_windows::<2>()
                .any(|[first, last]| first.1 == last.1)
        {
            continue;
        }
        incoming.clear();
        incoming.extend(group.iter().map(|&(_, _, end)| end));
        incoming.sort_unstable();
        if !group
            .iter()
            .map(|&(_, start, _)| start)
            .eq(incoming.iter().copied())
        {
            continue;
        }
        // Unique incoming and outgoing sites make a permutation of cycles.
        // Traversal must return only after visiting this primitive's whole
        // boundary, excluding separate cycles joined by a cancelled excursion.
        let mut site = start;
        let closes = (0..group.len()).position(|_| {
            let index = group
                .binary_search_by_key(&site, |&(_, start, _)| start)
                .expect("matched incoming and outgoing native boundary sites");
            site = group
                .get(index)
                .expect("the same group supplied the index")
                .2;
            site == start
        }) == Some(group.len().wrapping_sub(1));
        *valid
            .get_mut(ring)
            .expect("net boundary edges name admitted rings") = closes;
    }
    valid
}
