//! Planar chord admission in literal coordinates or an exact proof frame.
//!
//! The caller supplies a source-established reference and actual map orientation.
//! Cartesian coordinates are never passed through an angular chart or source
//! router. Source-derived faces, hosts and fans qualify the supplied assignment.
//! Regional admission additionally checks the finite selected-image background
//! before returning publication keys rooted at the actual target exterior.
//! Rational admission does not grant literal publication or continuum admission.
//! Curve-only admission checks the same complete known incidence without an
//! areal signature, target exterior or two-dimensional map orientation.

use std::ops::ControlFlow;

use super::feedback::{FeedbackView, HintPoint, source_feedback};
use super::{ChordFraction, MappedAttempt, MappedEdge, MappedPort, MappedSampleRequest};
use crate::error::Result;
#[cfg(test)]
use crate::geometry::Point;
use crate::geometry::embedding_completion::admission::KnownIncidenceProblem;
use crate::geometry::embedding_completion::areal::{
    ArealSignature, CellArealReference, CellArealSignature, FaceParent, FaceParents, ProofSpan,
};
use crate::geometry::embedding_completion::rounding::{
    KnownPlanarCells, PlanarInputCells, RoundedCells,
};
#[cfg(test)]
use crate::geometry::graph::CellTopology as _;
use crate::geometry::graph::forward_dart;
use crate::geometry::segments::projection::project_rational_segment;
use crate::geometry::topology::ExactChartPoint;
use crate::geometry::{ExactRational, GeometryErrorKind, XY};
use crate::work::Work;

struct PlaneFeedback<'a, C> {
    cells: &'a C,
    roles: &'a [ProofSpan],
    source_faces: &'a [[u32; 2]],
    scale: f64,
}

/// Publication rooting derived from the same admitted literal candidate cells.
pub(in crate::geometry) struct PlanePublication {
    /// Canonical coarsened source face corresponding to target native infinity.
    #[cfg(test)]
    pub(in crate::geometry) exterior_source_face: u32,
    /// Parent-wall ownership in the admitted target-rooted face directory.
    parent_faces: FaceParents,
}

impl PlanePublication {
    /// Find the first enclosing wall accepted by the recipient's cycle lookup.
    /// `face` names a canonical coarsened source face; this publication owns
    /// both parent columns rooted in the admitted target exterior.
    pub(in crate::geometry) fn enclosing_cycle<T>(
        &self,
        mut face: u32,
        mut lookup: impl FnMut(u32) -> Option<T>,
    ) -> Result<T> {
        loop {
            let FaceParent::Wall { key, host } = self.parent_faces.parent(face) else {
                return Err(GeometryErrorKind::message(
                    "selected regional source reaches the admitted target exterior",
                ));
            };
            if let Some(cycle) = lookup(key) {
                return Ok(cycle);
            }
            face = host.ok_or_else(|| {
                GeometryErrorKind::message(
                    "selected regional source has no admitted enclosing cycle",
                )
            })?;
        }
    }
}

#[derive(Clone, Copy)]
enum PlaneReference<'a> {
    KnownExterior,
    /// The caller has admitted a continuous finite regular image of compact
    /// selected support. Labels are source occupancy, not candidate winding.
    Regional {
        selected_faces: &'a [bool],
    },
}

impl<C: PlanarInputCells> FeedbackView for PlaneFeedback<'_, C> {
    type Cells = C;
    fn cells(&self) -> &Self::Cells {
        self.cells
    }
    fn role(&self, span: usize) -> ProofSpan {
        #[expect(
            clippy::indexing_slicing,
            reason = "feedback uses roles in its admitted native span census"
        )]
        let role = self.roles[span];
        role
    }
    fn source_faces(&self, span: usize) -> [u32; 2] {
        #[expect(
            clippy::indexing_slicing,
            reason = "feedback uses source face pairs aligned with its admitted spans"
        )]
        let faces = self.source_faces[span];
        faces
    }
    fn input(&self, span: usize) -> usize {
        self.cells
            .input_uses(span)
            .first()
            .expect("a candidate span has an input chord")
            .input
    }
    fn span_ports(&self, span: usize) -> [u32; 2] {
        self.cells.span_nodes(span)
    }
    fn node_ports(&self, node: usize) -> impl Iterator<Item = u32> {
        std::iter::once(u32::try_from(node).expect("admitted literal node"))
    }
    fn point<W: Work>(&self, port: u32, work: &mut W) -> Result<HintPoint> {
        work.charge_into_error(1)?;
        let point = self.cells.node_observation(port).point();
        Ok(HintPoint {
            point,
            normalized: [point.x / self.scale, point.y / self.scale],
        })
    }
}

/// Admit a literal Cartesian assignment against a known source outside.
///
/// `reverse_native` normalizes the target coordinate handedness to the source
/// reference. This is a caller-established map fact, never a choice made from
/// candidate area sign. Success preserves exactly the supplied coordinates.
pub(in crate::geometry) fn admit_plane(
    ports: &[MappedPort],
    vertices: &[Option<u32>],
    edges: &[MappedEdge],
    reference: &CellArealSignature,
    reverse_native: bool,
    work: &mut impl Work,
) -> Result<MappedAttempt<()>> {
    Ok(
        match admit_plane_image(
            ports,
            vertices,
            edges,
            reference,
            reverse_native,
            PlaneReference::KnownExterior,
            work,
        )? {
            MappedAttempt::Admitted(_) => MappedAttempt::Admitted(()),
            MappedAttempt::Refine(requests) => MappedAttempt::Refine(requests),
        },
    )
}

/// Admit every supplied curve chord and isolated point in literal coordinates.
///
/// Physical vertex identities and edge endpoints are caller-established.
/// Success preserves the complete assignment's incidence only; it supplies no
/// curve/domain/field proof, areal fan/host signature or exterior/orientation.
/// The caller must establish complete nonareal source support independently.
pub(in crate::geometry) fn admit_curve_plane(
    ports: &[MappedPort],
    vertices: &[Option<u32>],
    edges: &[MappedEdge],
    work: &mut impl Work,
) -> Result<MappedAttempt<()>> {
    let sites = literal_sites(ports, vertices.len())?;
    let endpoints = edge_endpoints(ports, edges)?;
    Ok(match RoundedCells::from_literal(sites, &endpoints, work)? {
        ControlFlow::Continue(_) => MappedAttempt::Admitted(()),
        ControlFlow::Break(problem) => {
            MappedAttempt::Refine(incidence_requests(problem, ports, vertices, edges))
        },
    })
}

/// Admit complete rational curve incidence without absolute coordinate rounding.
///
/// The positive affine proof frame preserves supplied rational incidence and
/// physical identities. Refinement locations return through the existing exact
/// chord fractions; proof-frame hints never replace source or target coordinates.
/// All source, domain, field and nonareal-support duties remain with the caller.
pub(in crate::geometry) fn admit_curve_plane_rational(
    ports: &[MappedPort<[ExactRational; 2]>],
    vertices: &[Option<u32>],
    edges: &[MappedEdge],
    work: &mut impl Work,
) -> Result<MappedAttempt<(), ChordFraction>> {
    let normalized = normalized_sites(rational_sites(ports, vertices.len())?, work)?;
    let endpoints = edge_endpoints(ports, edges)?;
    Ok(
        match KnownPlanarCells::from_exact(&normalized, &endpoints, work)? {
            ControlFlow::Continue(_) => MappedAttempt::Admitted(()),
            ControlFlow::Break(problem) => {
                let hints = normalized_port_hints(ports, &normalized);
                MappedAttempt::Refine(fractional_requests(
                    incidence_requests(problem, &hints, vertices, edges),
                    &normalized,
                    &endpoints,
                    |point| [point.x.clone(), point.y.clone()],
                )?)
            },
        },
    )
}

/// Admit a regional image without declaring the source's old outside infinite.
///
/// The source reference supplies its stable face germ or undivided surface.
/// `reverse_native` is the
/// independently admitted actual-map orientation. The caller must also establish
/// a continuous finite regular image of compact selected support; this operation
/// then requires actual target infinity to correspond to an unselected source
/// face. Labels must include every original recipient, not only one output ring.
/// Source-face correspondence precedes publication rerooting on the same cells.
pub(in crate::geometry) fn admit_regional_plane(
    ports: &[MappedPort],
    vertices: &[Option<u32>],
    edges: &[MappedEdge],
    reference: &CellArealSignature,
    selected_faces: &[bool],
    reverse_native: bool,
    work: &mut impl Work,
) -> Result<MappedAttempt<PlanePublication>> {
    admit_plane_image(
        ports,
        vertices,
        edges,
        reference,
        reverse_native,
        PlaneReference::Regional { selected_faces },
        work,
    )
}

fn admit_plane_image(
    ports: &[MappedPort],
    vertices: &[Option<u32>],
    edges: &[MappedEdge],
    reference: &CellArealSignature,
    reverse_native: bool,
    rooting: PlaneReference<'_>,
    work: &mut impl Work,
) -> Result<MappedAttempt<PlanePublication>> {
    require_reference(reference, rooting)?;
    let sites = literal_sites(ports, vertices.len())?;
    let scale = sites
        .iter()
        .map(|point| point.x.abs().max(point.y.abs()))
        .fold(0.0_f64, f64::max);
    let scale = if scale > 0.0 { scale } else { 1.0 };
    let endpoints = edge_endpoints(ports, edges)?;
    let cells = match RoundedCells::from_literal(sites, &endpoints, work)? {
        ControlFlow::Continue(cells) => cells,
        ControlFlow::Break(problem) => {
            return Ok(MappedAttempt::Refine(incidence_requests(
                problem, ports, vertices, edges,
            )));
        },
    };
    admit_faces(
        &cells,
        vertices,
        edges,
        reference,
        reverse_native,
        scale,
        rooting,
        work,
    )
}

/// Resolve all physical node coordinates, retaining isolated points and aliases.
fn literal_sites(ports: &[MappedPort], nodes: usize) -> Result<Vec<XY>> {
    let mut sites = vec![None; nodes];
    for port in ports {
        let slot = sites.get_mut(port.node as usize).ok_or_else(|| {
            GeometryErrorKind::message("Cartesian port references an unknown physical node")
        })?;
        let point = XY::new(port.point.x, port.point.y);
        if slot.is_some_and(|previous| previous != point) {
            return Err(GeometryErrorKind::message(
                "one Cartesian physical node has different literal coordinate ports",
            ));
        }
        *slot = Some(point);
    }
    sites
        .into_iter()
        .map(|point| {
            point.ok_or_else(|| {
                GeometryErrorKind::message("a Cartesian physical node has no coordinate port")
            })
        })
        .collect()
}

/// Check a known-exterior rational planar image without absolute binary64 XY.
///
/// Positions use an orientation-preserving target frame, such as
/// `(tile_x, -tile_y)`. A positive exact affine normalization is used only by
/// the existing known-incidence/fan/face checker. Original tile positions remain
/// with the caller for clipping and output; rounded proof hints never replace
/// them or supply a native working-resolution allowance.
///
/// Success qualifies this chord assignment, not coordinate-operation domain,
/// continuum correspondence or literal output. Returned fractions are geometric
/// hints on the supplied chords and must be transported to their named original
/// samplers before this proposal is replaced.
///
/// Undivided/regional source support requires the regional planar-image admission
/// owner; this entry cannot infer or fabricate its source exterior.
pub(in crate::geometry) fn admit_plane_rational_known_exterior(
    ports: &[MappedPort<[ExactRational; 2]>],
    vertices: &[Option<u32>],
    edges: &[MappedEdge],
    reference: &CellArealSignature,
    reverse_native: bool,
    work: &mut impl Work,
) -> Result<MappedAttempt<(), ChordFraction>> {
    Ok(
        match admit_rational_plane_image(
            ports,
            vertices,
            edges,
            reference,
            reverse_native,
            PlaneReference::KnownExterior,
            work,
        )? {
            MappedAttempt::Admitted(_) => MappedAttempt::Admitted(()),
            MappedAttempt::Refine(requests) => MappedAttempt::Refine(requests),
        },
    )
}

/// Admit regional rational chords and root publication at actual target infinity.
///
/// The source-face, complete-occupancy and independently admitted finite regular
/// image requirements are the same as [`admit_regional_plane`]. The proof-only
/// coordinate frame and feedback obey [`admit_plane_rational_known_exterior`]; the returned
/// publication describes the supplied incidence, never rounded proof hints.
pub(in crate::geometry) fn admit_regional_plane_rational(
    ports: &[MappedPort<[ExactRational; 2]>],
    vertices: &[Option<u32>],
    edges: &[MappedEdge],
    reference: &CellArealSignature,
    selected_faces: &[bool],
    reverse_native: bool,
    work: &mut impl Work,
) -> Result<MappedAttempt<PlanePublication, ChordFraction>> {
    admit_rational_plane_image(
        ports,
        vertices,
        edges,
        reference,
        reverse_native,
        PlaneReference::Regional { selected_faces },
        work,
    )
}

fn admit_rational_plane_image(
    ports: &[MappedPort<[ExactRational; 2]>],
    vertices: &[Option<u32>],
    edges: &[MappedEdge],
    reference: &CellArealSignature,
    reverse_native: bool,
    rooting: PlaneReference<'_>,
    work: &mut impl Work,
) -> Result<MappedAttempt<PlanePublication, ChordFraction>> {
    require_reference(reference, rooting)?;
    let normalized = normalized_sites(rational_sites(ports, vertices.len())?, work)?;
    let endpoints = edge_endpoints(ports, edges)?;
    let cells = match KnownPlanarCells::from_exact(&normalized, &endpoints, work)? {
        ControlFlow::Continue(cells) => cells,
        ControlFlow::Break(problem) => {
            let hints = normalized_port_hints(ports, &normalized);
            return Ok(MappedAttempt::Refine(fractional_requests(
                incidence_requests(problem, &hints, vertices, edges),
                &normalized,
                &endpoints,
                |point| [point.x.clone(), point.y.clone()],
            )?));
        },
    };
    match admit_faces(
        &cells,
        vertices,
        edges,
        reference,
        reverse_native,
        1.0,
        rooting,
        work,
    )? {
        MappedAttempt::Admitted(publication) => Ok(MappedAttempt::Admitted(publication)),
        MappedAttempt::Refine(requests) => Ok(MappedAttempt::Refine(fractional_requests(
            requests,
            &normalized,
            &endpoints,
            |point| {
                [
                    ExactRational::from_f64(point.x),
                    ExactRational::from_f64(point.y),
                ]
            },
        )?)),
    }
}

/// Resolve the same physical node table without narrowing rational coordinates.
fn rational_sites(
    ports: &[MappedPort<[ExactRational; 2]>],
    nodes: usize,
) -> Result<Vec<[ExactRational; 2]>> {
    let mut sites = vec![None::<[ExactRational; 2]>; nodes];
    for port in ports {
        let slot = sites.get_mut(port.node as usize).ok_or_else(|| {
            GeometryErrorKind::message("Cartesian port references an unknown physical node")
        })?;
        if let Some(previous) = slot {
            for (previous, actual) in previous.iter().zip(&port.point) {
                if !previous.try_cmp(actual)?.is_eq() {
                    return Err(GeometryErrorKind::message(
                        "one Cartesian physical node has different rational coordinate ports",
                    ));
                }
            }
        } else {
            *slot = Some(port.point.clone());
        }
    }
    sites
        .into_iter()
        .map(|point| {
            point.ok_or_else(|| {
                GeometryErrorKind::message("a Cartesian physical node has no coordinate port")
            })
        })
        .collect()
}

/// Both coordinate representations retain the same source-reference authority.
fn require_reference(reference: &CellArealSignature, rooting: PlaneReference<'_>) -> Result<()> {
    if matches!(rooting, PlaneReference::KnownExterior)
        && reference.signature.exterior_face().is_none()
    {
        return Err(GeometryErrorKind::message(
            "a Cartesian image requires a source-established exterior face",
        ));
    }
    if let PlaneReference::Regional { selected_faces } = rooting
        && (!matches!(
            reference.reference,
            CellArealReference::SourceFaceGerm { .. } | CellArealReference::UndividedSurface
        ) || selected_faces.len() != reference.parent_faces.len())
    {
        return Err(GeometryErrorKind::message(
            "a regional Cartesian image requires a source face reference and complete source occupancy",
        ));
    }
    Ok(())
}

/// Put the proof geometry in a finite hint frame without changing incidence.
pub(in crate::geometry) fn normalized_sites(
    sites: Vec<[ExactRational; 2]>,
    work: &mut impl Work,
) -> Result<Vec<ExactChartPoint>> {
    let Some(first) = sites.first() else {
        return Ok(Vec::new());
    };
    let mut minimum = first.clone();
    let mut maximum = first.clone();
    for point in &sites {
        work.charge_into_error(1)?;
        for ((value, minimum), maximum) in point.iter().zip(&mut minimum).zip(&mut maximum) {
            if value.try_cmp(minimum)?.is_lt() {
                *minimum = value.clone();
            }
            if value.try_cmp(maximum)?.is_gt() {
                *maximum = value.clone();
            }
        }
    }
    let mut span = maximum[0].try_subtract(&minimum[0])?;
    let height = maximum[1].try_subtract(&minimum[1])?;
    if height.try_cmp(&span)?.is_gt() {
        span = height;
    }
    if span.is_zero() {
        span = ExactRational::one();
    }
    sites
        .into_iter()
        .map(|point| {
            work.charge_into_error(1)?;
            Ok(ExactChartPoint {
                x: point[0].try_subtract(&minimum[0])?.try_quotient(&span)?,
                y: point[1].try_subtract(&minimum[1])?.try_quotient(&span)?,
            })
        })
        .collect()
}

/// Recover supplied physical endpoints independently of coordinate storage.
fn edge_endpoints<P>(ports: &[MappedPort<P>], edges: &[MappedEdge]) -> Result<Vec<[u32; 2]>> {
    edges
        .iter()
        .map(|edge| {
            let [a, b] = edge.ports.map(|port| {
                ports.get(port as usize).ok_or_else(|| {
                    GeometryErrorKind::message(
                        "Cartesian chord references an unknown coordinate port",
                    )
                })
            });
            Ok([a?.node, b?.node])
        })
        .collect()
}

/// Resolve the normalized proof position of an admitted physical node.
#[expect(
    clippy::indexing_slicing,
    reason = "normalization retains the already-admitted physical node namespace"
)]
const fn proof_site(sites: &[ExactChartPoint], node: u32) -> &ExactChartPoint {
    &sites[node as usize]
}

/// Retire proof-frame locations into geometric chord seeds before its loan ends.
fn fractional_requests<P>(
    requests: Vec<MappedSampleRequest<P>>,
    sites: &[ExactChartPoint],
    endpoints: &[[u32; 2]],
    mut location: impl FnMut(P) -> [ExactRational; 2],
) -> Result<Vec<MappedSampleRequest<ChordFraction>>> {
    requests
        .into_iter()
        .map(|request| match request {
            MappedSampleRequest::Curve { edge, near } => {
                #[expect(
                    clippy::indexing_slicing,
                    reason = "feedback names an input chord in this endpoint table"
                )]
                let nodes = endpoints[edge];
                let ends = nodes.map(|node| {
                    let point = proof_site(sites, node);
                    [point.x.clone(), point.y.clone()]
                });
                let parameter = project_rational_segment(&ends, &location(near))?;
                Ok(MappedSampleRequest::Curve {
                    edge,
                    near: ChordFraction { parameter },
                })
            },
            MappedSampleRequest::Vertex(vertex) => Ok(MappedSampleRequest::Vertex(vertex)),
        })
        .collect()
}

/// Lend normalized physical sites in the original candidate-port order.
fn normalized_port_hints<'site>(
    ports: &[MappedPort<[ExactRational; 2]>],
    normalized: &'site [ExactChartPoint],
) -> Vec<MappedPort<&'site ExactChartPoint>> {
    ports
        .iter()
        .map(|port| MappedPort {
            point: proof_site(normalized, port.node),
            node: port.node,
        })
        .collect()
}

/// Coordinate at an admitted port of a supplied chord.
#[expect(
    clippy::indexing_slicing,
    reason = "endpoint admission already resolved each chord's coordinate ports"
)]
const fn port_position<P>(ports: &[MappedPort<P>], port: u32) -> &P {
    &ports[port as usize].point
}

/// Name the same caller chords for either coordinate representation.
fn incidence_requests<P: Clone>(
    problem: KnownIncidenceProblem,
    ports: &[MappedPort<P>],
    vertices: &[Option<u32>],
    edges: &[MappedEdge],
) -> Vec<MappedSampleRequest<P>> {
    let mut requests = Vec::new();
    match problem {
        KnownIncidenceProblem::Edges(pair) => {
            for edge in pair {
                for port in MappedEdge::at(edges, edge).ports {
                    for edge in pair {
                        requests.push(MappedSampleRequest::Curve {
                            edge,
                            near: port_position(ports, port).clone(),
                        });
                    }
                }
            }
        },
        KnownIncidenceProblem::Point { vertex, edge } => {
            let point = ports
                .iter()
                .find(|port| port.node == vertex)
                .expect("a supplied physical node has a port")
                .point
                .clone();
            requests.push(MappedSampleRequest::Curve { edge, near: point });
        },
        KnownIncidenceProblem::Identity => {
            for (edge, record) in edges.iter().enumerate() {
                let [first, _] = record.ports;
                requests.push(MappedSampleRequest::Curve {
                    edge,
                    near: port_position(ports, first).clone(),
                });
            }
            // An isolated source vertex has no incident chord to nominate.
            // These are genuine stable source IDs, not physical image-port IDs.
            requests.extend(
                vertices
                    .iter()
                    .flatten()
                    .copied()
                    .map(MappedSampleRequest::Vertex),
            );
        },
    }
    requests
}

/// Recover stable source identity in the native representative order.
#[expect(
    clippy::indexing_slicing,
    reason = "native input-node ordinals name this caller's stable vertices"
)]
fn stable_vertices<C: PlanarInputCells>(cells: &C, vertices: &[Option<u32>]) -> Vec<Option<u32>> {
    cells
        .input_node_ordinals()
        .iter()
        .map(|&input| vertices[input as usize])
        .collect()
}

/// Compare the existing source-labelled fan, face and host signature once.
fn admit_faces<C: PlanarInputCells>(
    cells: &C,
    vertices: &[Option<u32>],
    edges: &[MappedEdge],
    reference: &CellArealSignature,
    reverse_native: bool,
    scale: f64,
    rooting: PlaneReference<'_>,
    work: &mut impl Work,
) -> Result<MappedAttempt<PlanePublication>> {
    let stable = stable_vertices(cells, vertices);
    let mut roles = Vec::with_capacity(cells.span_count());
    let mut source_faces = Vec::with_capacity(cells.span_count());
    for span in 0..cells.span_count() {
        let source = cells
            .input_uses(span)
            .first()
            .expect("a candidate span has an input chord");
        let input = MappedEdge::at(edges, source.input);
        roles.push(input.role.oriented(source.reversed));
        source_faces.push(input.source_faces_in(source.reversed ^ reverse_native));
    }
    let candidate = match rooting {
        PlaneReference::KnownExterior => ArealSignature::from_cells_with_exterior(
            cells,
            &roles,
            &stable,
            0,
            reverse_native,
            work,
        )?,
        PlaneReference::Regional { .. } => match reference.reference {
            CellArealReference::SourceFaceGerm { stable_dart, .. } => {
                ArealSignature::from_cells_with_face_germ(
                    cells,
                    &roles,
                    &stable,
                    stable_dart,
                    reverse_native,
                    work,
                )?
            },
            CellArealReference::UndividedSurface => ArealSignature::from_cells_without_walls(
                cells,
                &roles,
                &stable,
                reverse_native,
                work,
            )?,
            CellArealReference::ClosedWallComponent | CellArealReference::ExteriorFace => {
                unreachable!("regional source rooting was admitted")
            },
        },
    };
    let mut mismatch = !reference.signature.matches(&candidate.signature);
    for (span, expected) in source_faces.iter().enumerate() {
        let dart = forward_dart(span);
        let actual = [dart, dart ^ 1].map(|dart| candidate.canonical_face(cells.left_face(dart)));
        mismatch |= actual != *expected;
    }
    let exterior_source_face = candidate.canonical_face(0);
    if !mismatch && let PlaneReference::Regional { selected_faces } = rooting {
        #[expect(
            clippy::indexing_slicing,
            reason = "the qualified reference labels share the selected original face census"
        )]
        let selected_exterior = selected_faces[exterior_source_face as usize];
        mismatch = selected_exterior;
    }
    if mismatch {
        let view = PlaneFeedback {
            cells,
            roles: &roles,
            source_faces: &source_faces,
            scale,
        };
        Ok(MappedAttempt::Refine(source_feedback(
            &view, reference, &candidate, &stable, work,
        )?))
    } else {
        let publication = match rooting {
            PlaneReference::KnownExterior => candidate,
            PlaneReference::Regional { .. } => {
                // Re-root the admitted candidate's existing component/face
                // incidence. No coordinates, contacts or source labels change.
                ArealSignature::from_cells_with_exterior(
                    cells,
                    &roles,
                    &stable,
                    0,
                    reverse_native,
                    work,
                )?
            },
        };
        Ok(MappedAttempt::Admitted(PlanePublication {
            #[cfg(test)]
            exterior_source_face,
            parent_faces: publication.parent_faces,
        }))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::work::Unmetered;

    #[rstest::rstest]
    #[case::chain_and_isolated(
        &[[0.0,0.0],[1.0,1.0],[2.0,0.0],[3.0,2.0]],
        &[[0,1],[1,2]], true
    )]
    #[case::crossed_nonincident(
        &[[0.0,0.0],[2.0,2.0],[0.0,2.0],[2.0,0.0]],
        &[[0,1],[2,3]], false
    )]
    #[case::point_on_unrelated_edge(
        &[[0.0,0.0],[2.0,0.0],[1.0,0.0]],
        &[[0,1]], false
    )]
    #[case::collapsed_distinct_identities(
        &[[0.0,0.0],[0.0,0.0],[2.0,0.0]],
        &[[0,2]], false
    )]
    #[case::collapsed_isolated_identities(
        &[[0.0,0.0],[0.0,0.0]], &[], false
    )]
    fn curve_admission_preserves_full_known_incidence(
        #[case] points: &[[f64; 2]],
        #[case] endpoints: &[[u32; 2]],
        #[case] admitted: bool,
        #[values(false, true)] rational: bool,
    ) {
        let ports = points
            .iter()
            .enumerate()
            .map(|(node, point)| MappedPort {
                point: Point::new_raw_xy(point[0], point[1]),
                node: u32::try_from(node).unwrap(),
            })
            .collect::<Vec<_>>();
        let vertices = (0..points.len())
            .map(|node| Some(u32::try_from(node).unwrap()))
            .collect::<Vec<_>>();
        let edges = endpoints
            .iter()
            .enumerate()
            .map(|(edge, &ports)| MappedEdge {
                ports,
                // Even a chord omitted from the areal signature is part of this
                // complete assignment's incidence, including the crossing control.
                role: if edge == 1 {
                    ProofSpan::Omitted
                } else {
                    ProofSpan::Line(u32::try_from(edge).unwrap().wrapping_mul(2))
                },
                source_faces: [0, 0],
            })
            .collect::<Vec<_>>();
        if rational {
            // The same incidence survives a translation beyond binary64 range
            // and a subnormal scale; no absolute coordinate is rounded first.
            let tiny = ExactRational::from_f64(f64::from_bits(1));
            let huge = ExactRational::one().try_quotient(&tiny).unwrap();
            let rational_ports = ports
                .iter()
                .map(|port| MappedPort {
                    point: [
                        huge.try_add(&ExactRational::from_f64(port.point.x))
                            .unwrap(),
                        tiny.try_product(&ExactRational::from_f64(port.point.y))
                            .unwrap(),
                    ],
                    node: port.node,
                })
                .collect::<Vec<_>>();
            match admit_curve_plane_rational(&rational_ports, &vertices, &edges, &mut Unmetered)
                .unwrap()
            {
                MappedAttempt::Admitted(()) => assert!(admitted),
                MappedAttempt::Refine(requests) => {
                    assert!(!admitted);
                    assert!(!requests.is_empty());
                    for request in requests {
                        if let MappedSampleRequest::Curve { edge, near } = request {
                            assert!(edge < edges.len());
                            assert!(
                                near.parameter
                                    .try_cmp(&ExactRational::zero())
                                    .unwrap()
                                    .is_ge()
                            );
                            assert!(
                                near.parameter
                                    .try_cmp(&ExactRational::one())
                                    .unwrap()
                                    .is_le()
                            );
                        }
                    }
                },
            }
        } else {
            match admit_curve_plane(&ports, &vertices, &edges, &mut Unmetered).unwrap() {
                MappedAttempt::Admitted(()) => assert!(admitted),
                MappedAttempt::Refine(requests) => {
                    assert!(!admitted);
                    assert!(!requests.is_empty());
                },
            }
        }
    }

    #[test]
    fn planar_face_admission_rejects_a_degree_two_contour_flip() {
        let source = vec![XY::new(0.0, 0.0), XY::new(10.0, 9.99), XY::new(20.0, 20.0)];
        let endpoints = [[0, 1], [1, 2], [2, 0]];
        let ControlFlow::Continue(cells) =
            RoundedCells::from_literal(source.clone(), &endpoints, &mut Unmetered).unwrap()
        else {
            panic!("the source triangle has known proper incidence");
        };
        let vertices = [Some(0), Some(1), Some(2)];
        let mut roles = Vec::with_capacity(cells.span_count());
        for span in 0..cells.span_count() {
            let source = cells.first_span_input(span);
            let dart = u32::try_from(source.input.wrapping_mul(2)).unwrap();
            roles.push(ProofSpan::Wall(dart).oriented(source.reversed));
        }
        let stable = stable_vertices(&cells, &vertices);
        let reference = ArealSignature::from_cells_with_exterior(
            &cells,
            &roles,
            &stable,
            0,
            false,
            &mut Unmetered,
        )
        .unwrap();
        let mut source_faces = [[0; 2]; 3];
        for span in 0..cells.span_count() {
            let source = cells.first_span_input(span);
            let dart = u32::try_from(span.wrapping_mul(2)).unwrap();
            let mut faces =
                [dart, dart ^ 1].map(|dart| reference.canonical_face(cells.left_face(dart)));
            if source.reversed {
                faces.reverse();
            }
            source_faces[source.input] = faces;
        }
        let edges = endpoints
            .into_iter()
            .enumerate()
            .map(|(edge, ports)| MappedEdge {
                ports,
                role: ProofSpan::Wall(u32::try_from(edge.wrapping_mul(2)).unwrap()),
                source_faces: source_faces[edge],
            })
            .collect::<Vec<_>>();
        let mut ports = source
            .into_iter()
            .enumerate()
            .map(|(node, point)| MappedPort {
                point: point.point(),
                node: u32::try_from(node).unwrap(),
            })
            .collect::<Vec<_>>();
        assert!(matches!(
            admit_plane(&ports, &vertices, &edges, &reference, false, &mut Unmetered).unwrap(),
            MappedAttempt::Admitted(()),
        ));
        let regional = ArealSignature::from_cells_with_face_germ(
            &cells,
            &roles,
            &stable,
            0,
            false,
            &mut Unmetered,
        )
        .unwrap();
        let mut selected = vec![false; regional.parent_faces.len()];
        selected[regional.canonical_face(1) as usize] = true;
        assert!(matches!(
            admit_regional_plane(
                &ports,
                &vertices,
                &edges,
                &regional,
                &selected,
                false,
                &mut Unmetered,
            )
            .unwrap(),
            MappedAttempt::Admitted(_),
        ));
        ports[1].point.y = 10.01;
        let MappedAttempt::Refine(requests) =
            admit_plane(&ports, &vertices, &edges, &reference, false, &mut Unmetered).unwrap()
        else {
            panic!("unique degree-two fan order cannot qualify a reversed source side");
        };
        assert!(!requests.is_empty());
        assert!(matches!(
            admit_regional_plane(
                &ports,
                &vertices,
                &edges,
                &regional,
                &selected,
                false,
                &mut Unmetered,
            )
            .unwrap(),
            MappedAttempt::Refine(_),
        ));

        // Preserve the same triangle in a proof frame whose nearest binary64
        // Y hints are ALL zero. Absolute target X also exceeds binary64 range.
        // Exact incidence and source-side comparison must still distinguish
        // the valid positive face from its degree-two contour flip.
        let tiny = ExactRational::from_f64(f64::from_bits(1));
        let huge = ExactRational::one().try_quotient(&tiny).unwrap();
        for (middle_y, admitted) in [(9.99, true), (10.01, false)] {
            ports[1].point.y = middle_y;
            let rational = ports
                .iter()
                .map(|port| MappedPort {
                    point: [
                        ExactRational::from_f64(port.point.x)
                            .try_product(&huge)
                            .unwrap(),
                        ExactRational::from_f64(port.point.y)
                            .try_product(&tiny)
                            .unwrap(),
                    ],
                    node: port.node,
                })
                .collect::<Vec<_>>();
            assert!(rational.iter().any(|port| port.point[0].round().is_err()));
            let normalized = normalized_sites(
                rational.iter().map(|port| port.point.clone()).collect(),
                &mut Unmetered,
            )
            .unwrap();
            assert!(
                normalized
                    .iter()
                    .all(|point| point.y.round().unwrap() == 0.0)
            );
            let attempt = admit_plane_rational_known_exterior(
                &rational,
                &vertices,
                &edges,
                &reference,
                false,
                &mut Unmetered,
            )
            .unwrap();
            match attempt {
                MappedAttempt::Admitted(()) => assert!(admitted),
                MappedAttempt::Refine(requests) => {
                    assert!(!admitted);
                    assert!(!requests.is_empty());
                    for request in requests {
                        if let MappedSampleRequest::Curve { near, .. } = request {
                            assert!(
                                !near
                                    .parameter
                                    .try_cmp(&ExactRational::zero())
                                    .unwrap()
                                    .is_lt()
                            );
                            assert!(
                                !near
                                    .parameter
                                    .try_cmp(&ExactRational::one())
                                    .unwrap()
                                    .is_gt()
                            );
                        }
                    }
                },
            }
            assert_eq!(
                matches!(
                    admit_regional_plane_rational(
                        &rational,
                        &vertices,
                        &edges,
                        &regional,
                        &selected,
                        false,
                        &mut Unmetered,
                    )
                    .unwrap(),
                    MappedAttempt::Admitted(_),
                ),
                admitted,
                "rational regional admission preserves the same source side",
            );
        }
    }

    #[test]
    fn regional_annulus_can_exchange_its_unselected_hole_and_outside() {
        use crate::geometry::ExpansionBudget;
        use crate::geometry::overlay::{ExactSourceInventory, FrozenPlanarComplex};

        let shape = crate::io::parse_wkt(
            "POLYGON((-4 -4,4 -4,4 4,-4 4,-4 -4),\
              (-1 -1,-1 1,1 1,1 -1,-1 -1))",
        )
        .unwrap();
        let source = FrozenPlanarComplex::build(
            ExactSourceInventory::from_shapes(&[shape]).unwrap(),
            "to_space",
            &mut ExpansionBudget::new("to_space", "regional annulus control"),
        )
        .unwrap();
        let roles = (0..source.span_count())
            .map(|span| ProofSpan::Wall((span as u32).wrapping_mul(2)))
            .collect::<Vec<_>>();
        let stable = (0..source.node_count())
            .map(|node| Some(node as u32))
            .collect::<Vec<_>>();
        let regional = ArealSignature::from_cells_with_face_germ(
            &source,
            &roles,
            &stable,
            0,
            false,
            &mut Unmetered,
        )
        .unwrap();
        let known = ArealSignature::from_cells_with_exterior(
            &source,
            &roles,
            &stable,
            0,
            false,
            &mut Unmetered,
        )
        .unwrap();
        let mut selected = vec![false; regional.parent_faces.len()];
        for face in 0..source.face_count() {
            selected[regional.canonical_face(face as u32) as usize] |=
                source.face_selected(face as u32);
        }
        let hole = (1..source.face_count())
            .find(|&face| !source.face_selected(face as u32))
            .expect("the source annulus has one bounded unselected hole");
        let edges = (0..source.span_count())
            .map(|span| {
                let dart = (span as u32).wrapping_mul(2);
                MappedEdge {
                    ports: source.span_nodes(span),
                    role: roles[span],
                    source_faces: [dart, dart ^ 1]
                        .map(|dart| regional.canonical_face(source.left_face(dart))),
                }
            })
            .collect::<Vec<_>>();
        // Complex reciprocal is regular and orientation preserving away from
        // zero. The source annulus excludes zero; its two boundary cycles swap.
        let ports = (0..source.node_count())
            .map(|node| {
                let point = source.node(node as u32);
                let squared = point.x * point.x + point.y * point.y;
                MappedPort {
                    point: Point::new_raw_xy(point.x / squared, -point.y / squared),
                    node: node as u32,
                }
            })
            .collect::<Vec<_>>();
        let MappedAttempt::Admitted(publication) = admit_regional_plane(
            &ports,
            &stable,
            &edges,
            &regional,
            &selected,
            false,
            &mut Unmetered,
        )
        .unwrap() else {
            panic!("the finite regular annulus preserves source faces");
        };
        assert_eq!(
            publication.exterior_source_face,
            regional.canonical_face(hole as u32)
        );
        let occupied = selected.iter().position(|&selected| selected).unwrap();
        assert_ne!(
            publication.parent_faces.key(occupied as u32),
            known.parent_faces.key(occupied as u32)
        );
        assert!(matches!(
            admit_plane(&ports, &stable, &edges, &known, false, &mut Unmetered).unwrap(),
            MappedAttempt::Refine(_),
        ));
        let tiny = ExactRational::from_f64(f64::from_bits(1));
        let huge = ExactRational::one().try_quotient(&tiny).unwrap();
        let rational = ports
            .iter()
            .map(|port| MappedPort {
                point: [
                    ExactRational::from_f64(port.point.x)
                        .try_product(&huge)
                        .unwrap(),
                    ExactRational::from_f64(port.point.y)
                        .try_product(&tiny)
                        .unwrap(),
                ],
                node: port.node,
            })
            .collect::<Vec<_>>();
        let MappedAttempt::Admitted(rational_publication) = admit_regional_plane_rational(
            &rational,
            &stable,
            &edges,
            &regional,
            &selected,
            false,
            &mut Unmetered,
        )
        .unwrap() else {
            panic!("the rational annulus preserves its exchanged hole and outside");
        };
        assert_eq!(
            rational_publication.exterior_source_face,
            regional.canonical_face(hole as u32),
        );
        assert!(
            rational_publication
                .parent_faces
                .keys()
                .eq(publication.parent_faces.keys())
        );
        assert!(
            rational_publication
                .parent_faces
                .hosts()
                .eq(publication.parent_faces.hosts())
        );
        // A correct chord arrangement alone cannot justify selecting infinity.
        let mut occupied_exterior = selected;
        occupied_exterior[regional.canonical_face(hole as u32) as usize] = true;
        assert!(matches!(
            admit_regional_plane_rational(
                &rational,
                &stable,
                &edges,
                &regional,
                &occupied_exterior,
                false,
                &mut Unmetered,
            )
            .unwrap(),
            MappedAttempt::Refine(_),
        ));
    }
}
