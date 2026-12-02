//! Source-preserving retessellation and literal spherical mesh publication.
//!
//! Triangle halfedges supply selected faces. Original semantic boundary sides
//! supply coarsened background faces, and the exact atlas fan sews point-touching
//! components. This is a temporary view of the existing mesh, not another noder.

use super::super::region::positive_spherical_triangle;
use super::{EMPTY, FaceId, FaceSide, HalfedgeId, Mesh, SeededSphericalRegion};
use crate::error::{ResourceError, Result};
use crate::geometry::embedding_completion::areal::{ArealSignature, ProofSpan};
use crate::geometry::embedding_completion::mapped::{
    GeographicAdmission, MappedAttempt, MappedEdge, MappedPort,
};
use crate::geometry::graph::CellTopology;
use crate::geometry::numerics::product::ExactSign;
use crate::geometry::topology::admit_spherical;
use crate::geometry::{GeometryErrorKind, Point};
use crate::work::Unmetered;

/// The unselected side and semantic departure of one selected mesh boundary.
#[derive(Clone, Copy)]
struct BoundarySide {
    face: u32,
    dart: u32,
}

/// Complete outside transition of a boundary span's reverse dart.
struct Outside {
    face: u32,
    successor: u32,
}

/// Paired-dart adapter over live mesh halfedges and their source-bound background.
struct MeshCells<'mesh> {
    mesh: &'mesh Mesh,
    /// Canonical proof span's forward live mesh halfedge.
    spans: Vec<HalfedgeId>,
    /// Live mesh halfedge to directed proof span; inactive slots have no dart.
    slot_darts: Vec<Option<u32>>,
    /// Allocated mesh face to its dense live proof face.
    triangle_faces: Vec<Option<u32>>,
    /// Reverse boundary darts, which have no selected mesh halfedge.
    outside: Vec<Option<Outside>>,
    /// Complete outgoing incidence, including both sides of source boundaries.
    departures: Vec<Vec<u32>>,
    /// Live triangles plus source-coarsened unselected background faces.
    faces: usize,
}

/// Drawability in the mesh's allocated face namespace, including inactive slots.
struct DrawableFaces(Vec<bool>);

impl DrawableFaces {
    #[expect(
        clippy::indexing_slicing,
        reason = "active triangle handles come from the mesh that sized this mask"
    )]
    fn contains(&self, face: FaceId) -> bool {
        self.0[face.index()]
    }

    #[expect(
        clippy::indexing_slicing,
        reason = "a current triangle handle indexes this same mesh face mask"
    )]
    fn set(&mut self, face: FaceId, drawable: bool) {
        self.0[face.index()] = drawable;
    }
}

/// Literal site shared by the native mesh and its aligned publication records.
#[expect(
    clippy::indexing_slicing,
    reason = "the mesh issues vertex indices in the aligned literal site roster"
)]
const fn mesh_site(records: &[Point], site: usize) -> Point {
    records[site]
}

impl SeededSphericalRegion<'_> {
    /// Whether this admitted halfedge retains an original boundary carrier.
    #[expect(
        clippy::indexing_slicing,
        reason = "original carrier slots align with this mesh's halfedges"
    )]
    fn is_original_wall(&self, edge: HalfedgeId) -> bool {
        self.boundary[edge.index()].is_some()
    }

    /// Replace rounded, collapsed seed diagonals without relocating atlas sites.
    ///
    /// Exact seed triangles can lose their positive side after angular rounding;
    /// distinct retained locations can become collinear in the written geometry.
    /// A free diagonal may then pass through another retained port. Flip only
    /// when both replacement triangles are positive in the exact source and in
    /// both literal angular/native-ray interpretations. The exact signs establish
    /// a convex quadrilateral, so its selected union and four outer sides stay
    /// unchanged. Every accepted flip removes at least one undrawable triangle.
    pub(super) fn retriangulate_rounded_seed(&mut self) -> Result<()> {
        let frame = self.frame();
        let mut drawable = DrawableFaces(vec![false; self.mesh.triangle_count()]);
        let mut pending = std::collections::VecDeque::new();
        for face in self.mesh.face_ids().filter(|face| self.mesh.alive(*face)) {
            let positive = positive_spherical_triangle(
                frame,
                self.mesh
                    .triangle(face)
                    .map(|site| mesh_site(&self.vertices, site)),
            )?;
            drawable.set(face, positive);
            if !positive {
                pending.push_back(face);
            }
        }
        while let Some(face) = pending.pop_front() {
            if drawable.contains(face) {
                continue;
            }
            for side in FaceSide::ALL {
                let edge = HalfedgeId::in_face(face, side);
                let twin = self.mesh.twin(edge);
                if twin == EMPTY || self.is_original_wall(edge) {
                    continue;
                }
                let twin = HalfedgeId::from_index(twin);
                if self.is_original_wall(twin) {
                    continue;
                }
                let [a, b, c] = [
                    self.mesh.edge_start(edge),
                    self.mesh.edge_end(edge),
                    self.mesh.edge_apex(edge),
                ];
                let d = self.mesh.edge_apex(twin);
                let replacement = [[a, d, c], [b, c, d]];
                let mut admitted = true;
                for triangle in replacement {
                    let exact = self
                        .source
                        .original
                        .mesh_orientation(triangle.map(|site| self.original_port(site)))?;
                    if exact != ExactSign::Positive
                        || !positive_spherical_triangle(
                            frame,
                            triangle.map(|site| mesh_site(&self.vertices, site)),
                        )?
                    {
                        admitted = false;
                        break;
                    }
                }
                if !admitted {
                    continue;
                }
                self.mesh.flip_carrying(edge, &mut self.boundary, None);
                drawable.set(face, true);
                drawable.set(twin.face(), true);
                // Only neighbours whose opposite apex changed can now offer a
                // repair that was unavailable when they were visited earlier.
                for changed in [face, twin.face()] {
                    for side in FaceSide::ALL {
                        let outer = HalfedgeId::in_face(changed, side);
                        let adjacent = self.mesh.twin(outer);
                        if adjacent != EMPTY {
                            let adjacent = HalfedgeId::from_index(adjacent).face();
                            if !drawable.contains(adjacent) {
                                pending.push_back(adjacent);
                            }
                        }
                    }
                }
                break;
            }
        }
        Ok(())
    }

    /// Admit every actual output edge, face, host and retained fan together.
    ///
    /// Positive literal triangles retain the source-selected cap side, including
    /// a lone triangle whose degree-two wall cannot distinguish its complement.
    /// The complete mesh component then roots global correspondence; other
    /// components retain the background hosts supplied by the original source.
    pub(super) fn admit_drawing(&self, records: &[Point]) -> Result<()> {
        if records.len() != self.vertices.len() {
            return Err(GeometryErrorKind::triangulation(
                "mesh source records lost their site alignment",
            ));
        }
        let original = self.source.original;
        for edge in self
            .mesh
            .edge_ids()
            .filter(|edge| self.mesh.alive(edge.face()))
        {
            if let Some((_, source)) = self.boundary_source(edge) {
                let dart = source.dart;
                let (a, b) = self.mesh.edge_vertices(edge);
                if !original.mesh_carrier_contains(dart, mesh_site(records, a))?
                    || !original.mesh_carrier_contains(dart, mesh_site(records, b))?
                {
                    return Err(GeometryErrorKind::triangulation(
                        "a literal mesh boundary port does not lie on its original carrier",
                    ));
                }
            }
        }
        admit_original_drawing(
            self.frame(),
            self.source,
            &self.mesh,
            records,
            |site| self.original_port(site),
            |edge| self.boundary_source(edge).expect("original wall").1.dart,
        )
    }
}

fn admit_mesh_drawing<'mesh>(
    frame: crate::geographic::GeographicFrame,
    mesh: &'mesh Mesh,
    records: &[Point],
    cells: impl FnOnce() -> Result<MeshCells<'mesh>>,
) -> Result<()> {
    if !mesh.face_ids().any(|face| mesh.alive(face)) {
        return Ok(());
    }
    for face in mesh.face_ids().filter(|face| mesh.alive(*face)) {
        let corners = mesh.triangle(face).map(|site| mesh_site(records, site));
        if !positive_spherical_triangle(frame, corners)? {
            return Err(GeometryErrorKind::triangulation(format!(
                "spherical mesh face {} does not retain its selected triangle side: {:?}",
                face.index(),
                corners.map(|point| [point.x, point.y]),
            )));
        }
    }
    let cells = cells()?;
    let vertices = (0..records.len())
        .map(|site| Ok(Some(proof_id(site)?)))
        .collect::<Result<Vec<_>>>()?;
    let roles = (0..cells.span_count())
        .map(|span| Ok(ProofSpan::Wall(proof_id(span.wrapping_mul(2))?)))
        .collect::<Result<Vec<_>>>()?;
    let reference =
        ArealSignature::from_closed_cells(&cells, &roles, &vertices, 0, false, &mut Unmetered)?;
    let ports = records
        .iter()
        .enumerate()
        .map(|(site, &point)| {
            Ok(MappedPort {
                point,
                node: proof_id(site)?,
            })
        })
        .collect::<Result<Vec<_>>>()?;
    let edges = roles
        .iter()
        .enumerate()
        .map(|(span, &role)| {
            let dart = proof_id(span.wrapping_mul(2))?;
            Ok(MappedEdge {
                ports: cells.span_nodes(span),
                role,
                source_faces: [dart, dart ^ 1]
                    .map(|dart| reference.canonical_face(cells.left_face(dart))),
            })
        })
        .collect::<Result<Vec<_>>>()?;
    match admit_spherical(
        frame,
        &ports,
        &vertices,
        &edges,
        GeographicAdmission::ClosedWall {
            source: &reference,
            anchor_wall: 0,
            map_reversed: false,
        },
        &mut Unmetered,
    )? {
        MappedAttempt::Admitted(()) => Ok(()),
        MappedAttempt::Refine(_) => Err(GeometryErrorKind::triangulation(
            "spherical mesh drawing requires coordinate refinement to retain known incidence",
        )),
    }
}

/// Admit a sewn original mesh using the source's selected faces and exact fan.
pub(super) fn admit_original_drawing(
    frame: crate::geographic::GeographicFrame,
    selection: &super::OriginalMeshSelection<'_>,
    mesh: &Mesh,
    records: &[Point],
    node_at: impl Fn(usize) -> u32,
    carrier: impl Fn(HalfedgeId) -> u32,
) -> Result<()> {
    admit_mesh_drawing(frame, mesh, records, || {
        let original = selection.original;
        let (cells, selected) = selection.faces();
        let background = background_faces(&cells, |dart| {
            selected(cells.left_face(dart)) != selected(cells.left_face(dart ^ 1))
        })?;
        MeshCells::from_mesh(
            mesh,
            records.len(),
            cells.face_count(),
            |edge| {
                let dart = carrier(edge);
                let right = cells.left_face(dart ^ 1);
                debug_assert!(selected(cells.left_face(dart)) && !selected(right));
                #[expect(
                    clippy::indexing_slicing,
                    reason = "the coarsened background column retains native source face IDs"
                )]
                let face = background.as_ref().expect("retained mesh walls")[right as usize];
                (dart, face)
            },
            |site, observe| {
                let node = original
                    .semantic_mesh_node(node_at(site))
                    .expect("a multi-sector junction is a semantic event");
                let start = cells.incident_darts(node).next().expect("junction fan");
                let mut current = start;
                for _ in cells.incident_darts(node) {
                    observe(current);
                    current = cells.successor(current ^ 1);
                }
                debug_assert_eq!(current, start);
            },
        )
    })
}

impl<'mesh> MeshCells<'mesh> {
    /// Bind live mesh slots to the selected source's background and fan orders.
    fn from_mesh(
        mesh: &'mesh Mesh,
        site_count: usize,
        source_faces: usize,
        boundary_label: impl Fn(HalfedgeId) -> (u32, u32),
        visit_fan: impl Fn(usize, &mut dyn FnMut(u32)),
    ) -> Result<Self> {
        let spans = mesh
            .edge_ids()
            .filter(|edge| {
                mesh.alive(edge.face())
                    && (mesh.twin(*edge) == EMPTY || edge.index() < mesh.twin(*edge))
            })
            .collect::<Vec<_>>();
        spans
            .len()
            .checked_mul(2)
            .and_then(|count| u32::try_from(count).ok())
            .ok_or(ResourceError::SizeOverflow)?;
        let mut slot_darts = vec![None; mesh.edge_count()];
        let mut departures = vec![Vec::new(); site_count];
        for (span, &edge) in spans.iter().enumerate() {
            let dart = proof_id(span.wrapping_mul(2))?;
            let twin = mesh.twin(edge);
            for (slot, departure) in [(edge.index(), dart), (twin, dart ^ 1)] {
                if slot != EMPTY {
                    #[expect(
                        clippy::indexing_slicing,
                        reason = "live edge and twin slots lie in the proof halfedge column"
                    )]
                    let proof = &mut slot_darts[slot];
                    *proof = Some(departure);
                }
            }
            let endpoints = [mesh.edge_start(edge), mesh.edge_end(edge)];
            for (site, departure) in endpoints.into_iter().zip([dart, dart ^ 1]) {
                #[expect(
                    clippy::indexing_slicing,
                    reason = "live edge endpoints index this exact vertex census"
                )]
                let fan = &mut departures[site];
                fan.push(departure);
            }
        }
        let mut triangle_faces = vec![None; mesh.triangle_count()];
        let mut faces = 0_usize;
        for face in mesh.face_ids().filter(|face| mesh.alive(*face)) {
            #[expect(
                clippy::indexing_slicing,
                reason = "live triangle IDs lie in the allocated mesh face column"
            )]
            let proof = &mut triangle_faces[face.index()];
            *proof = Some(proof_id(faces)?);
            faces = faces.wrapping_add(1);
        }
        let mut backgrounds = vec![None; source_faces];
        let boundary = spans
            .iter()
            .map(|&edge| {
                if mesh.twin(edge) != EMPTY {
                    return Ok(None);
                }
                let (dart, key) = boundary_label(edge);
                let background = backgrounds
                    .get_mut(key as usize)
                    .expect("coarsened face ranks stay within the source face count");
                let face = if let Some(face) = *background {
                    face
                } else {
                    let face = proof_id(faces)?;
                    faces = faces.wrapping_add(1);
                    *background = Some(face);
                    face
                };
                Ok(Some(BoundarySide { face, dart }))
            })
            .collect::<Result<Vec<_>>>()?;
        let outside = outside_transitions(&departures, &boundary, visit_fan);
        Ok(Self {
            mesh,
            spans,
            slot_darts,
            triangle_faces,
            outside,
            departures,
            faces,
        })
    }
}

/// Coarsen only source sides that do not bound the selected region.
fn background_faces(
    topology: &impl CellTopology,
    is_constraint: impl Fn(u32) -> bool,
) -> Result<Option<Vec<u32>>> {
    let roles = (0..topology.span_count())
        .map(|span| {
            let dart = proof_id(span.wrapping_mul(2))?;
            Ok(if is_constraint(dart) {
                ProofSpan::Wall(dart)
            } else {
                ProofSpan::Omitted
            })
        })
        .collect::<Result<Vec<_>>>()?;
    let Some(germ) = roles.iter().find_map(|role| match role {
        ProofSpan::Wall(dart) => Some(*dart),
        ProofSpan::Omitted | ProofSpan::Line(_) => None,
    }) else {
        return Ok(None);
    };
    Ok(Some(
        ArealSignature::from_cells_with_face_germ(
            topology,
            &roles,
            &vec![None; topology.node_count()],
            germ,
            false,
            &mut Unmetered,
        )?
        .into_native_face_ranks(),
    ))
}

/// Publish the face and successor together from each exact source fan sector.
fn outside_transitions(
    departures: &[Vec<u32>],
    boundary: &[Option<BoundarySide>],
    visit_fan: impl Fn(usize, &mut dyn FnMut(u32)),
) -> Vec<Option<Outside>> {
    let mut outside = Vec::with_capacity(boundary.len());
    outside.resize_with(boundary.len(), || None);
    #[expect(
        clippy::indexing_slicing,
        reason = "a proof dart names its own admitted boundary span"
    )]
    let boundary_at = |span: usize| boundary[span];
    let mut publish = |dart: u32, successor: u32| {
        if dart & 1 != 0 {
            return;
        }
        debug_assert_eq!(
            successor & 1,
            1,
            "an unselected sector ends at a reverse boundary"
        );
        let span = (dart / 2) as usize;
        let source = boundary_at(span).expect("only source boundary darts enter this fan");
        #[expect(
            clippy::indexing_slicing,
            reason = "an outside transition occupies the admitted boundary's span slot"
        )]
        let outside = &mut outside[span];
        *outside = Some(Outside {
            face: source.face,
            successor,
        });
    };
    let mut labels = Vec::new();
    let mut ordered = Vec::new();
    for (site, departures) in departures.iter().enumerate() {
        labels.clear();
        labels.extend(departures.iter().filter_map(|&dart| {
            boundary_at((dart / 2) as usize).map(|source| (source.dart ^ (dart & 1), dart))
        }));
        match labels.as_mut_slice() {
            [] => {},
            [(_, first), (_, second)] => {
                // A degree-two boundary has no competing source-sector order.
                publish(*first, *second);
                publish(*second, *first);
            },
            fan => {
                fan.sort_unstable_by_key(|&(parent, _)| parent);
                ordered.clear();
                visit_fan(site, &mut |parent| {
                    if let Ok(index) = fan.binary_search_by_key(&parent, |&(parent, _)| parent) {
                        #[expect(
                            clippy::indexing_slicing,
                            reason = "the successful lookup indexes this exact sorted fan"
                        )]
                        let (_, dart) = fan[index];
                        ordered.push(dart);
                    }
                });
                assert_eq!(
                    ordered.len(),
                    fan.len(),
                    "each mesh boundary departure retains its exact source fan occurrence"
                );
                for (&dart, &next) in ordered.iter().zip(ordered.iter().cycle().skip(1)) {
                    publish(dart, next);
                }
            },
        }
    }
    for (source, transition) in boundary.iter().zip(&outside) {
        assert!(
            source.is_none() || transition.is_some(),
            "each source boundary has its unselected-side successor"
        );
    }
    outside
}

/// A directed departure either follows a live triangle or its source-backed outside.
enum MeshDeparture<'a> {
    Triangle(HalfedgeId),
    Background(&'a Outside),
}

impl MeshCells<'_> {
    #[expect(
        clippy::indexing_slicing,
        reason = "a proof span ID names one canonical live mesh halfedge"
    )]
    fn span_halfedge(&self, span: usize) -> HalfedgeId {
        self.spans[span]
    }

    #[expect(
        clippy::indexing_slicing,
        reason = "reverse boundary slots align with proof span ordinals"
    )]
    fn departure(&self, dart: u32) -> MeshDeparture<'_> {
        let span = (dart / 2) as usize;
        let edge = self.span_halfedge(span);
        if dart & 1 == 0 {
            MeshDeparture::Triangle(edge)
        } else if let Some(outside) = &self.outside[span] {
            MeshDeparture::Background(outside)
        } else {
            MeshDeparture::Triangle(HalfedgeId::from_index(self.mesh.twin(edge)))
        }
    }

    #[expect(
        clippy::indexing_slicing,
        reason = "a live mesh halfedge names one of the admitted proof triangles"
    )]
    fn selected_face(&self, face: FaceId) -> u32 {
        self.triangle_faces[face.index()].expect("a proof edge bounds a live triangle")
    }

    #[expect(
        clippy::indexing_slicing,
        reason = "every live triangle halfedge was bound to its proof departure"
    )]
    fn proof_dart(&self, edge: HalfedgeId) -> u32 {
        self.slot_darts[edge.index()].expect("a live triangle has three proof sides")
    }
}

impl CellTopology for MeshCells<'_> {
    fn node_count(&self) -> usize {
        self.departures.len()
    }
    fn span_count(&self) -> usize {
        self.spans.len()
    }
    fn face_count(&self) -> usize {
        self.faces
    }
    fn span_nodes(&self, span: usize) -> [u32; 2] {
        let edge = self.span_halfedge(span);
        [self.mesh.edge_start(edge), self.mesh.edge_end(edge)]
            .map(|site| proof_id(site).expect("mesh proof node width was admitted"))
    }
    fn left_face(&self, dart: u32) -> u32 {
        match self.departure(dart) {
            MeshDeparture::Triangle(edge) => self.selected_face(edge.face()),
            MeshDeparture::Background(outside) => outside.face,
        }
    }
    fn successor(&self, dart: u32) -> u32 {
        match self.departure(dart) {
            MeshDeparture::Triangle(edge) => self.proof_dart(edge.next()),
            MeshDeparture::Background(outside) => outside.successor,
        }
    }
    #[expect(
        clippy::indexing_slicing,
        reason = "the admitted vertex names its outgoing proof fan"
    )]
    fn incident_darts(&self, node: u32) -> impl Iterator<Item = u32> + '_ {
        self.departures[node as usize].iter().copied()
    }
    fn isolated_hosts(&self) -> impl Iterator<Item = (u32, u32)> + '_ {
        std::iter::empty()
    }
}

fn proof_id(index: usize) -> Result<u32> {
    u32::try_from(index).map_err(|_| ResourceError::SizeOverflow.into())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::geographic::{GeographicFrame, source_triangle_orientation};
    use crate::geometry::space::DirectedRegionAdmission;
    use crate::geometry::topology::{OriginalCells, spherical_relate};
    use crate::geometry::{CoordinateAxes, Shape};

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native spherical construction")]
    fn point_touching_selected_components_keep_the_source_fan_at_publication() {
        let shape =
            crate::io::parse_wkt("MULTIPOLYGON(((0 0,10 0,0 10,0 0)),((0 0,-10 0,0 -10,0 0)))")
                .unwrap();
        let shape = DirectedRegionAdmission::default().admit(&shape).unwrap();
        let frame = GeographicFrame::crs84();
        let cells = OriginalCells::build_xy(&shape, frame).unwrap();
        let selected = cells.mesh_selection().unwrap();
        let region = SeededSphericalRegion::build_original(&selected).unwrap();
        let drawing = region.drawing(None).unwrap();
        let output = Shape::narrow_polygons(
            CoordinateAxes::XY,
            drawing
                .into_iter()
                .map(|shape| {
                    let Shape::Polygon(polygon) = shape else {
                        panic!("a mesh face is a polygon");
                    };
                    polygon
                })
                .collect(),
        );
        assert!(
            spherical_relate(&shape, &output, frame)
                .unwrap()
                .is_equal_topo()
        );
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native spherical construction")]
    fn positive_disjoint_triangles_cannot_move_an_island_to_a_different_background() {
        let shape = crate::io::parse_wkt(
            "MULTIPOLYGON(((0 0,30 0,30 30,0 30,0 0),\
             (5 5,5 25,25 25,25 5,5 5)),((10 10,20 10,10 20,10 10)))",
        )
        .unwrap();
        let shape = DirectedRegionAdmission::default().admit(&shape).unwrap();
        let frame = GeographicFrame::crs84();
        let cells = OriginalCells::build_xy(&shape, frame).unwrap();
        let selected = cells.mesh_selection().unwrap();
        let mut region = SeededSphericalRegion::build_original(&selected).unwrap();
        region.drawing(None).unwrap();
        let mut moved = 0;
        for point in &mut region.vertices {
            if (10.0..=20.0).contains(&point.x) && (10.0..=20.0).contains(&point.y) {
                point.x += 60.0;
                moved += 1;
            }
        }
        assert!(moved > 0, "the inner island's actual drawing moved");
        for face in region
            .mesh
            .face_ids()
            .filter(|face| region.mesh.alive(*face))
        {
            assert_eq!(
                source_triangle_orientation(
                    frame,
                    region.mesh.triangle(face).map(|site| region.vertices[site]),
                )
                .unwrap(),
                ExactSign::Positive,
                "this counterexample preserves every local triangle side",
            );
        }
        let error = region.drawing(None).unwrap_err();
        assert!(matches!(
            error.kind(),
            crate::error::ErrorKind::Geometry(GeometryErrorKind::Triangulation(_)),
        ));
    }
}
