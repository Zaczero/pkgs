//! Local source sampling for rejected cell correspondence in native target units.
//!
//! Source hosts identify parent walls. Candidate chords choose a nearby sampling
//! parameter only; they do not classify selected support or replace the source
//! reference. Exterior repairs use the actual enclosing source wall component.

use std::collections::{BTreeMap, BTreeSet};

use rstar::{AABB, PointDistance, RTreeObject};

use super::MappedSampleRequest;
use crate::error::Result;
use crate::geometry::embedding_completion::areal::{CellArealSignature, ProofSpan, VertexHost};
use crate::geometry::graph::{CellTopology, forward_dart};
use crate::geometry::{BulkRTree, GeometryErrorKind, Point};
use crate::work::Work;

/// Model-native point plus an affine-normalized numerical search hint.
pub(in crate::geometry) struct HintPoint {
    pub(in crate::geometry) point: Point,
    pub(in crate::geometry) normalized: [f64; 2],
}

/// Coordinate-port access beside one existing target cell owner.
///
/// Source faces follow native left/right. Normalized coordinates must share one
/// bounded affine frame; they are nearest-sampling hints, never metric results.
pub(in crate::geometry) trait FeedbackView {
    type Cells: CellTopology;
    fn cells(&self) -> &Self::Cells;
    fn role(&self, span: usize) -> ProofSpan;
    fn source_faces(&self, span: usize) -> [u32; 2];
    fn input(&self, span: usize) -> usize;
    fn span_ports(&self, span: usize) -> [u32; 2];
    fn node_ports(&self, node: usize) -> impl Iterator<Item = u32>;
    fn point<W: Work>(&self, port: u32, work: &mut W) -> Result<HintPoint>;
}

#[derive(Clone, Copy, Eq, Ord, PartialEq, PartialOrd)]
enum RepairWall {
    /// Parent wall of a known bounded source face; exclude its child holes.
    Parent(u32),
    /// A wall enclosing a vertex that should instead be in source Exterior.
    Component(u32),
}

struct BoundaryHint {
    ends: [[f64; 2]; 2],
    input: usize,
}

impl RTreeObject for BoundaryHint {
    type Envelope = AABB<[f64; 2]>;
    fn envelope(&self) -> Self::Envelope {
        AABB::from_bounds(
            [
                self.ends[0][0].min(self.ends[1][0]),
                self.ends[0][1].min(self.ends[1][1]),
            ],
            [
                self.ends[0][0].max(self.ends[1][0]),
                self.ends[0][1].max(self.ends[1][1]),
            ],
        )
    }
}

impl PointDistance for BoundaryHint {
    fn distance_2(&self, point: &[f64; 2]) -> f64 {
        let [a, b] = self.ends;
        let [dx, dy] = [b[0] - a[0], b[1] - a[1]];
        let denominator = dx * dx + dy * dy;
        let parameter = if denominator > 0.0 {
            (((point[0] - a[0]) * dx + (point[1] - a[1]) * dy) / denominator).clamp(0.0, 1.0)
        } else {
            0.0
        };
        let x = a[0] + parameter * dx - point[0];
        let y = a[1] + parameter * dy - point[1];
        x * x + y * y
    }
}

/// Resolve the value carried by an existing stable ID in a sorted feedback table.
#[expect(
    clippy::indexing_slicing,
    reason = "a successful binary search names a record in this same immutable table"
)]
fn stable_feedback_value<T: Copy>(pairs: &[(u32, T)], stable: u32) -> Option<T> {
    pairs
        .binary_search_by_key(&stable, |&(key, _)| key)
        .ok()
        .map(|index| pairs[index].1)
}

/// Name only source curves implicated by face, host or rotation disagreement.
pub(in crate::geometry) fn source_feedback(
    view: &impl FeedbackView,
    reference: &CellArealSignature,
    candidate: &CellArealSignature,
    vertices: &[Option<u32>],
    work: &mut impl Work,
) -> Result<Vec<MappedSampleRequest>> {
    let cells = view.cells();
    let mut stable_nodes = vertices
        .iter()
        .enumerate()
        .filter_map(|(node, &stable)| stable.map(|stable| (stable, node)))
        .collect::<Vec<_>>();
    stable_nodes.sort_unstable();
    let component_count = candidate.wall_component_extent();
    let mut hosts = vec![None; component_count];
    for &(stable, node) in &stable_nodes {
        if let Some(component) = candidate.wall_component(node) {
            let host = reference.signature.vertex_host(stable).ok_or_else(|| {
                GeometryErrorKind::message("mapped wall vertex has no source host")
            })?;
            #[expect(
                clippy::indexing_slicing,
                reason = "the candidate wall component is within its own component extent"
            )]
            let slot = &mut hosts[component as usize];
            if slot.is_some_and(|previous| previous != host) {
                return Err(GeometryErrorKind::message(
                    "one mapped wall component mixes source host namespaces",
                ));
            }
            *slot = Some(host);
        }
    }
    let mut curve_components = None;
    let mut requests = Vec::new();
    let mut queries = Vec::new();
    for stable in reference
        .signature
        .mismatched_vertices(&candidate.signature)
    {
        work.charge_into_error(1)?;
        let node = stable_feedback_value(&stable_nodes, stable).ok_or_else(|| {
            GeometryErrorKind::message(
                "a stable source query vertex disappeared from the candidate",
            )
        })?;
        let expected = reference
            .signature
            .vertex_host(stable)
            .ok_or_else(|| GeometryErrorKind::message("source vertex has no expected open host"))?
            .face();
        let actual = candidate
            .signature
            .vertex_host(stable)
            .and_then(VertexHost::face);
        let expected_germ = expected.map(|face| reference.parent_faces.key(face));
        let actual_germ = actual.map(|face| candidate.parent_faces.key(face));
        if expected_germ != actual_germ
            && let Some(face) = expected
        {
            if reference.parent_faces.key(face).is_some() {
                queries.push((RepairWall::Parent(face), node));
            } else if let Some(Some(dart)) = actual_germ {
                if curve_components.is_none() {
                    let mut curves = Vec::new();
                    for span in 0..cells.span_count() {
                        work.charge_into_error(1)?;
                        if let ProofSpan::Wall(dart) = view.role(span) {
                            let component = candidate
                                .wall_component(cells.span_endpoint(span, false) as usize)
                                .expect("a retained wall has a component");
                            curves.push((dart / 2, component));
                        }
                    }
                    curves.sort_unstable();
                    curves.dedup();
                    curve_components = Some(curves);
                }
                let curves = curve_components.as_ref().expect("prepared exterior repair");
                let component = stable_feedback_value(curves, dart / 2).ok_or_else(|| {
                    GeometryErrorKind::message(
                        "an enclosing source component lost its directed boundary",
                    )
                })?;
                queries.push((RepairWall::Component(component), node));
            }
        }
        if !reference
            .signature
            .rotation_matches(&candidate.signature, stable)
        {
            requests.push(MappedSampleRequest::Vertex(stable));
        }
    }
    queries.sort_unstable();
    queries.dedup();
    let wanted = queries
        .iter()
        .map(|&(wall, _)| wall)
        .collect::<BTreeSet<_>>();
    let mut groups = BTreeMap::<RepairWall, Vec<BoundaryHint>>::new();
    if !wanted.is_empty() {
        for span in 0..cells.span_count() {
            if !matches!(view.role(span), ProofSpan::Wall(_)) {
                continue;
            }
            work.charge_into_error(1)?;
            let component = candidate
                .wall_component(cells.span_endpoint(span, false) as usize)
                .expect("a retained wall has a component");
            #[expect(
                clippy::indexing_slicing,
                reason = "retained boundary roles use the same wall component extent as the host roster"
            )]
            let host =
                hosts[component as usize].expect("source wall components retain stable vertices");
            let [left, right] = view.source_faces(span);
            let keys = [
                Some(RepairWall::Component(component)),
                (host != VertexHost::OpenFace(left)).then_some(RepairWall::Parent(left)),
                (left != right && host != VertexHost::OpenFace(right))
                    .then_some(RepairWall::Parent(right)),
            ];
            if !keys.iter().flatten().any(|key| wanted.contains(key)) {
                continue;
            }
            let [a, b] = view.span_ports(span);
            let ends = [
                view.point(a, work)?.normalized,
                view.point(b, work)?.normalized,
            ];
            for key in keys
                .into_iter()
                .flatten()
                .filter(|key| wanted.contains(key))
            {
                groups.entry(key).or_default().push(BoundaryHint {
                    ends,
                    input: view.input(span),
                });
            }
        }
    }
    let indexes = groups
        .into_iter()
        .map(|(key, hints)| (key, BulkRTree::<BoundaryHint>::bulk_load_with_params(hints)))
        .collect::<BTreeMap<_, _>>();
    for (wall, node) in queries {
        let index = indexes.get(&wall).ok_or_else(|| {
            GeometryErrorKind::message("source host repair has no implicated wall boundary")
        })?;
        for port in view.node_ports(node) {
            work.charge_into_error(1)?;
            let point = view.point(port, work)?;
            let nearest = index
                .nearest_neighbor(point.normalized)
                .expect("an implicated source wall has a boundary");
            requests.push(MappedSampleRequest::Curve {
                edge: nearest.input,
                near: point.point,
            });
        }
    }
    if requests.is_empty() {
        for span in 0..cells.span_count() {
            if matches!(view.role(span), ProofSpan::Omitted) {
                continue;
            }
            let dart = forward_dart(span);
            let actual = [dart, dart ^ 1]
                .map(|dart| candidate.parent_for_native_face(cells.left_face(dart)));
            let expected = view
                .source_faces(span)
                .map(|face| reference.parent_faces.key(face));
            if actual != expected {
                let [a, b] = view.span_ports(span);
                let [a, b] = [view.point(a, work)?.point, view.point(b, work)?.point];
                requests.push(MappedSampleRequest::Curve {
                    edge: view.input(span),
                    near: Point::new_raw_xy(a.x.midpoint(b.x), a.y.midpoint(b.y)),
                });
            }
        }
    }
    Ok(requests)
}
