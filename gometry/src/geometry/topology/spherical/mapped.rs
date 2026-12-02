//! Literal spherical admission on the existing chart and world cell owners.
//!
//! The consumer codec interprets supplied coordinates without changing them.
//! Exact cube cuts represent their minor arcs; source face/host/fan signatures
//! qualify selection after contact admission. This path never invokes S2Builder.

use super::atoms::{AtomGeometry, NativeAtoms};
use super::cells::ChartCells;
use super::decomposition::PieceOrigin;
use super::world::WorldCells;
use crate::error::Result;
use crate::geographic::GeographicFrame;
use crate::geometry::embedding_completion::areal::{ArealSignature, ProofSpan};
use crate::geometry::embedding_completion::mapped::feedback::{
    FeedbackView, HintPoint, source_feedback,
};
use crate::geometry::embedding_completion::mapped::{
    GeographicAdmission, GeographicFaceRoot, MappedAttempt, MappedEdge, MappedPort,
    coarsened_point_host, geographic_region_admitted, regional_face_feedback,
};
use crate::geometry::graph::{CellTopology, forward_dart};
use crate::work::Work;

mod atlas;
use atlas::{BASES, CubeAtlas};

/// Detect real native arc change, including collinear backtracking.
pub(in crate::geometry) fn changes_spherical_chord(
    frame: GeographicFrame,
    start: crate::geometry::Point,
    end: crate::geometry::Point,
    point: crate::geometry::Point,
) -> Result<bool> {
    atlas::changes_chord(frame, start, end, point)
}

/// Literal geometry in canonical spherical cell namespaces.
struct LiteralDrawing {
    atlas: CubeAtlas,
    atoms: NativeAtoms,
    world: WorldCells,
    proof_site_node: Option<u32>,
}

impl LiteralDrawing {
    /// Join the atlas's settled incidence without changing its consumer rays.
    fn from_atlas(atlas: CubeAtlas, work: &mut impl Work) -> Result<Self> {
        let proof_site_node = atlas.proof_site_node();
        let endpoints = atlas
            .geometry
            .pieces
            .iter()
            .map(|piece| piece.ends)
            .collect::<Vec<_>>();
        let masks = atlas
            .geometry
            .pieces
            .iter()
            .map(|piece| piece.faces)
            .collect::<Vec<_>>();
        let atoms = NativeAtoms::from_known(&endpoints, &masks)?;
        drop((endpoints, masks));
        let mut charts = Vec::with_capacity(BASES.len());
        for (face, (basis, native)) in BASES.into_iter().zip(&atlas.geometry.faces).enumerate() {
            let (world_nodes, points) = atlas.chart_points(basis, work)?;
            let mut edges = Vec::new();
            let mut atom_ids = Vec::new();
            for (atom, record) in atoms.atoms().iter().enumerate() {
                if record.faces & (1 << face) == 0 {
                    continue;
                }
                if let AtomGeometry::Span(nodes) = record.geometry {
                    edges.push(nodes.map(|node| {
                        u32::try_from(
                            world_nodes
                                .binary_search(&node)
                                .expect("chart atoms retain their vertices"),
                        )
                        .expect("admitted spherical chart node width")
                    }));
                    atom_ids.push(u32::try_from(atom).expect("admitted spherical atom width"));
                }
            }
            charts.push(ChartCells::from_known(
                world_nodes,
                edges,
                atom_ids,
                &points,
                native.seed,
                work,
            )?);
        }
        let world = WorldCells::build(atlas.node_count(), &atoms, &charts)?;
        Ok(Self {
            atlas,
            atoms,
            world,
            proof_site_node,
        })
    }

    fn source(&self, span: usize) -> Option<(usize, bool)> {
        let atom = self.world.span_atom(&self.atoms, span);
        let AtomGeometry::Span(nodes) = atom.geometry else {
            unreachable!("the world span table excludes point atoms");
        };
        self.atoms.occurrences(atom).iter().find_map(|&occurrence| {
            #[expect(
                clippy::indexing_slicing,
                reason = "the native atoms retain indices into this same atlas piece inventory"
            )]
            let piece = &self.atlas.geometry.pieces[occurrence as usize];
            match &piece.origin {
                PieceOrigin::Carrier { atom: input, .. } => {
                    Some((*input, piece.ends[0] != nodes[0]))
                },
                PieceOrigin::Wall => None,
            }
        })
    }
}

impl CellTopology for LiteralDrawing {
    fn node_count(&self) -> usize {
        self.atlas.node_count()
    }
    fn span_count(&self) -> usize {
        self.world.span_atoms().len()
    }
    fn face_count(&self) -> usize {
        self.world.face_count()
    }
    fn span_nodes(&self, span: usize) -> [u32; 2] {
        let AtomGeometry::Span(nodes) = self.world.span_atom(&self.atoms, span).geometry else {
            unreachable!("a world span has edge dimension");
        };
        nodes
    }
    fn left_face(&self, dart: u32) -> u32 {
        self.world.dart_at(dart as usize).face
    }
    fn successor(&self, dart: u32) -> u32 {
        self.world.dart_at(dart as usize).next
    }
    fn incident_darts(&self, node: u32) -> impl Iterator<Item = u32> + '_ {
        self.world.incident_darts(node).iter().copied()
    }
    fn isolated_hosts(&self) -> impl Iterator<Item = (u32, u32)> + '_ {
        self.world
            .point_hosts
            .iter()
            .map(|host| (host.node, host.face))
    }
}

struct SphericalFeedback<'a> {
    drawing: &'a LiteralDrawing,
    edges: &'a [MappedEdge],
    roles: &'a [ProofSpan],
    frame: GeographicFrame,
    map_reversed: bool,
}

impl FeedbackView for SphericalFeedback<'_> {
    type Cells = LiteralDrawing;
    fn cells(&self) -> &Self::Cells {
        self.drawing
    }
    #[expect(
        clippy::indexing_slicing,
        reason = "feedback roles follow the drawing's native span census"
    )]
    fn role(&self, span: usize) -> ProofSpan {
        self.roles[span]
    }
    fn source_faces(&self, span: usize) -> [u32; 2] {
        let (input, reversed) = self
            .drawing
            .source(span)
            .expect("source-directed feedback excludes representation-only walls");
        MappedEdge::at(self.edges, input).source_faces_in(reversed ^ self.map_reversed)
    }
    fn input(&self, span: usize) -> usize {
        self.drawing
            .source(span)
            .expect("source-directed feedback excludes representation-only walls")
            .0
    }
    fn span_ports(&self, span: usize) -> [u32; 2] {
        self.drawing.span_nodes(span)
    }
    fn node_ports(&self, node: usize) -> impl Iterator<Item = u32> {
        std::iter::once(u32::try_from(node).expect("admitted spherical node width"))
    }
    fn point<W: Work>(&self, node: u32, work: &mut W) -> Result<HintPoint> {
        let point = self.drawing.atlas.hint(self.frame, node, work)?;
        let (longitude, latitude) = self
            .frame
            .to_geodesic_xy(point.x, point.y)
            .map_err(|error| crate::geometry::GeometryErrorKind::message(error.to_string()))?;
        Ok(HintPoint {
            point,
            normalized: [longitude / 360.0, latitude / 180.0],
        })
    }
}

/// Admit literal minor arcs against the source's immutable correspondence.
///
/// Auxiliary cube contacts are representation only. They receive no original
/// record weight or positional target and are never serialized as output.
/// A regional negative-site ray is added to this same atlas as a proof-only node;
/// its transparent chart-sector hosts are coarsened before occupancy is checked.
pub(in crate::geometry) fn admit_spherical(
    frame: GeographicFrame,
    ports: &[MappedPort],
    vertices: &[Option<u32>],
    edges: &[MappedEdge],
    admission: GeographicAdmission<'_>,
    work: &mut impl Work,
) -> Result<MappedAttempt<()>> {
    let reference = admission.source();
    let regional = admission.regional();
    let atlas = match CubeAtlas::build(
        frame,
        ports,
        vertices,
        edges,
        admission.excluded_poles(),
        regional.map(|regional| regional.unselected_site),
        work,
    )? {
        MappedAttempt::Admitted(atlas) => atlas,
        MappedAttempt::Refine(requests) => return Ok(MappedAttempt::Refine(requests)),
    };
    let drawing = LiteralDrawing::from_atlas(atlas, work)?;
    let roles = (0..drawing.span_count())
        .map(|span| {
            drawing
                .source(span)
                .map_or(ProofSpan::Omitted, |(input, reversed)| {
                    MappedEdge::at(edges, input).role.oriented(reversed)
                })
        })
        .collect::<Vec<_>>();
    let mut stable = vertices.to_vec();
    stable.resize(drawing.node_count(), None);
    let map_reversed = admission.map_reversed();
    let candidate = if matches!(admission, GeographicAdmission::Undivided { .. }) {
        ArealSignature::from_cells_without_walls(&drawing, &roles, &stable, map_reversed, work)?
    } else {
        match admission.face_root() {
            Some(GeographicFaceRoot::ClosedWall(anchor)) => ArealSignature::from_closed_cells(
                &drawing,
                &roles,
                &stable,
                anchor,
                map_reversed,
                work,
            )?,
            Some(GeographicFaceRoot::SourceFaceGerm(stable_dart)) => {
                ArealSignature::from_cells_with_face_germ(
                    &drawing,
                    &roles,
                    &stable,
                    stable_dart,
                    map_reversed,
                    work,
                )?
            },
            None => {
                // The marker has no source identity or field weight. Its host is
                // determined by the admitted literal topology, before omitted cube
                // walls coarsen. It only roots the complete source correspondence.
                let marker = u32::try_from(vertices.len())
                    .map_err(|_| crate::error::ResourceError::SizeOverflow)?;
                let exterior = drawing
                    .world
                    .point_hosts
                    .iter()
                    .find(|host| host.node == marker)
                    .expect("an admitted excluded-pole marker is isolated")
                    .face;
                ArealSignature::from_cells_with_exterior(
                    &drawing, &roles, &stable, exterior, false, work,
                )?
            },
        }
    };
    let regional_host = regional.and_then(|_| {
        drawing
            .proof_site_node
            .and_then(|node| coarsened_point_host(&drawing, &candidate, &[node]))
    });
    let regional_feedback_host =
        regional_host.filter(|_| reference.signature.matches(&candidate.signature));
    let mut mismatch = if let Some(regional) = regional {
        !geographic_region_admitted(
            reference,
            &candidate,
            regional.occupied_faces,
            regional_host,
        )
    } else {
        !reference.signature.matches(&candidate.signature)
    };
    for span in 0..drawing.span_count() {
        let Some((input, reversed)) = drawing.source(span) else {
            continue;
        };
        let expected = MappedEdge::at(edges, input).source_faces_in(reversed ^ map_reversed);
        let dart = forward_dart(span);
        let actual = [dart, dart ^ 1].map(|dart| candidate.canonical_face(drawing.left_face(dart)));
        mismatch |= actual != expected;
    }
    if mismatch {
        let view = SphericalFeedback {
            drawing: &drawing,
            edges,
            roles: &roles,
            frame,
            map_reversed,
        };
        let mut requests = source_feedback(&view, reference, &candidate, &stable, work)?;
        if let Some(regional) = regional
            && !geographic_region_admitted(
                reference,
                &candidate,
                regional.occupied_faces,
                regional_host,
            )
        {
            requests.extend(regional_face_feedback(
                edges,
                regional_feedback_host,
                regional.unselected_site,
            ));
        }
        Ok(MappedAttempt::Refine(requests))
    } else {
        Ok(MappedAttempt::Admitted(()))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::geometry::embedding_completion::mapped::MappedSampleRequest;
    use crate::geometry::embedding_completion::mapped::test_support::{
        assert_parent_triangle_counterexample, chart_source, chart_source_rows, chart_triangle,
        grid_break_image, grid_image, west_longitude_frame,
    };
    use crate::geometry::{Point, Shape};
    use crate::work::Unmetered;

    #[test]
    fn literal_normal_admission_preserves_an_isolated_points_open_host() {
        let frame = GeographicFrame::crs84();
        let mut ports = [
            Point::new_raw_xy(0.0, 0.0),
            Point::new_raw_xy(90.0, 0.0),
            Point::new_raw_xy(180.0, 0.0),
            Point::new_raw_xy(-90.0, 0.0),
            Point::new_raw_xy(20.0, 60.0),
        ]
        .into_iter()
        .enumerate()
        .map(|(node, point)| MappedPort {
            point,
            node: u32::try_from(node).unwrap(),
        })
        .collect::<Vec<_>>();
        let vertices = [Some(0), Some(1), Some(2), Some(3), Some(4)];
        // The fixed equator is a complete computational wall component.
        // Moving only the isolated point changes no contact or wall fan.
        let mut edges = [[0, 1], [1, 2], [2, 3], [3, 0]]
            .into_iter()
            .enumerate()
            .map(|(input, ports)| MappedEdge {
                ports,
                role: ProofSpan::Wall(u32::try_from(input * 2).unwrap()),
                source_faces: [0; 2],
            })
            .collect::<Vec<_>>();
        let MappedAttempt::Admitted(atlas) =
            CubeAtlas::build(frame, &ports, &vertices, &edges, &[], None, &mut Unmetered).unwrap()
        else {
            panic!("the equator and isolated northern point have no new contact");
        };
        let drawing = LiteralDrawing::from_atlas(atlas, &mut Unmetered).unwrap();
        let roles = (0..drawing.span_count())
            .map(|span| {
                drawing
                    .source(span)
                    .map_or(ProofSpan::Omitted, |(input, reversed)| {
                        MappedEdge::at(&edges, input).role.oriented(reversed)
                    })
            })
            .collect::<Vec<_>>();
        let mut stable = vertices.to_vec();
        stable.resize(drawing.node_count(), None);
        let reference =
            ArealSignature::from_closed_cells(&drawing, &roles, &stable, 0, false, &mut Unmetered)
                .unwrap();
        for span in 0..drawing.span_count() {
            if let Some((input, reversed)) = drawing.source(span) {
                let dart = u32::try_from(span * 2).unwrap();
                let mut faces =
                    [dart, dart ^ 1].map(|dart| reference.canonical_face(drawing.left_face(dart)));
                if reversed {
                    faces.reverse();
                }
                edges[input].source_faces = faces;
            }
        }
        drop(drawing);
        let reversed_ports = ports
            .iter()
            .map(|port| MappedPort {
                point: Point::new_raw_xy(-port.point.x, port.point.y),
                node: port.node,
            })
            .collect::<Vec<_>>();
        assert!(matches!(
            admit_spherical(
                frame,
                &reversed_ports,
                &vertices,
                &edges,
                GeographicAdmission::ClosedWall {
                    source: &reference,
                    anchor_wall: 0,
                    map_reversed: true,
                },
                &mut Unmetered,
            )
            .unwrap(),
            MappedAttempt::Admitted(())
        ));
        for point in [
            Point::new_raw_xy(20.0, 60.0),
            Point::new_raw_xy(-40.0, 30.0),
        ] {
            ports[4].point = point;
            assert!(matches!(
                admit_spherical(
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
                )
                .unwrap(),
                MappedAttempt::Admitted(())
            ));
        }
        ports[4].point = Point::new_raw_xy(20.0, -60.0);
        let MappedAttempt::Refine(requests) = admit_spherical(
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
        )
        .unwrap() else {
            panic!("an unchanged equator cannot grant the point its opposite open host");
        };
        assert!(!requests.is_empty());
    }

    #[test]
    fn regional_negative_site_rejects_the_chart_triangle_complement_and_grid_break_repairs_it() {
        let triangle = chart_triangle();
        assert_parent_triangle_counterexample();
        let ca_edge = triangle
            .ca_edge_index()
            .expect("the original C–A interval still contains the unsplit grid station");
        let site = Point::new_raw_xy(0.0, triangle.frame.pole());
        let (ports, vertices, edges) = triangle.assignment(|point| grid_image(point, false), None);

        let MappedAttempt::Refine(requests) = admit_spherical(
            triangle.frame,
            &ports,
            &vertices,
            &edges,
            triangle.regional_admission(site, false).unwrap(),
            &mut Unmetered,
        )
        .unwrap() else {
            panic!("the known-unselected North Pole must reject the wrong complement");
        };
        assert!(!requests.is_empty());
        assert!(requests.iter().any(
            |request| matches!(request, MappedSampleRequest::Curve { edge, .. } if *edge == ca_edge)
        ));

        let (ports, vertices, edges) = triangle.assignment(
            |point| grid_image(point, false),
            Some(grid_break_image(false)),
        );
        let ca_use = triangle.ca_source_use().unwrap();
        let ca_tag = match ca_use {
            ProofSpan::Wall(dart) => dart,
            ProofSpan::Omitted | ProofSpan::Line(_) => unreachable!(),
        };
        assert_eq!(
            edges
                .iter()
                .filter(|edge| matches!(edge.role, ProofSpan::Wall(tag) if tag == ca_tag))
                .count(),
            2
        );
        assert!(matches!(
            admit_spherical(
                triangle.frame,
                &ports,
                &vertices,
                &edges,
                triangle.regional_admission(site, false).unwrap(),
                &mut Unmetered,
            )
            .unwrap(),
            MappedAttempt::Admitted(())
        ));
    }

    #[test]
    fn regional_probe_distinguishes_semantic_boundary_from_cube_scaffold() {
        let triangle = chart_triangle();
        let (ports, vertices, edges) = triangle.assignment(
            |point| grid_image(point, false),
            Some(grid_break_image(false)),
        );

        let MappedAttempt::Refine(boundary_requests) = admit_spherical(
            triangle.frame,
            &ports,
            &vertices,
            &edges,
            triangle
                .regional_admission(grid_break_image(false), false)
                .unwrap(),
            &mut Unmetered,
        )
        .unwrap() else {
            panic!("a point on the mapped semantic boundary has no open-face host");
        };
        assert!(!boundary_requests.is_empty());

        let seam_site = Point::new_raw_xy(45.0, 0.0);
        assert!(matches!(
            admit_spherical(
                triangle.frame,
                &ports,
                &vertices,
                &edges,
                triangle.regional_admission(seam_site, false).unwrap(),
                &mut Unmetered,
            )
            .unwrap(),
            MappedAttempt::Admitted(())
        ));
    }

    #[test]
    fn regional_face_root_preserves_map_and_native_axis_handedness() {
        let triangle = chart_triangle();
        let site = Point::new_raw_xy(0.0, triangle.frame.pole());
        let (ports, vertices, edges) = triangle.assignment(
            |point| grid_image(point, true),
            Some(grid_break_image(true)),
        );
        assert!(matches!(
            admit_spherical(
                triangle.frame,
                &ports,
                &vertices,
                &edges,
                triangle.regional_admission(site, true).unwrap(),
                &mut Unmetered,
            )
            .unwrap(),
            MappedAttempt::Admitted(())
        ));

        let west = west_longitude_frame();
        let (ports, vertices, edges) = triangle.assignment(
            |point| {
                let physical = grid_image(point, false);
                Point::new_raw_xy(-physical.x, physical.y)
            },
            Some({
                let physical = grid_break_image(false);
                Point::new_raw_xy(-physical.x, physical.y)
            }),
        );
        assert!(matches!(
            admit_spherical(
                west,
                &ports,
                &vertices,
                &edges,
                triangle
                    .regional_admission(Point::new_raw_xy(0.0, west.pole()), false)
                    .unwrap(),
                &mut Unmetered,
            )
            .unwrap(),
            MappedAttempt::Admitted(())
        ));
    }

    #[test]
    fn regional_anchor_propagates_across_disconnected_islands_and_holes() {
        let shape = crate::io::parse_wkt(
            "MULTIPOLYGON (((0 0,10 0,10 10,0 10,0 0),(2 2,2 4,4 4,4 2,2 2)),((20 0,30 0,30 10,20 10,20 0)))",
        )
        .unwrap();
        let region = chart_source(&shape);
        let (ports, vertices, edges) = region.assignment(|point| point, None);
        assert!(matches!(
            admit_spherical(
                region.frame,
                &ports,
                &vertices,
                &edges,
                region
                    .regional_admission(Point::new_raw_xy(100.0, 20.0), false)
                    .unwrap(),
                &mut Unmetered,
            )
            .unwrap(),
            MappedAttempt::Admitted(())
        ));
    }

    #[test]
    fn undivided_full_and_empty_sources_need_no_negative_site_outline() {
        for (shape, selected) in [
            (Shape::Polygon(crate::geometry::Polygon::full()), true),
            (Shape::empty_polygon(), false),
        ] {
            let region = chart_source(&shape);
            assert_eq!(region.occupied_faces.as_slice(), &[selected]);
            let (ports, vertices, edges) = region.assignment(|point| point, None);
            assert!(matches!(
                admit_spherical(
                    region.frame,
                    &ports,
                    &vertices,
                    &edges,
                    region.undivided_admission(false).unwrap(),
                    &mut Unmetered,
                )
                .unwrap(),
                MappedAttempt::Admitted(())
            ));
        }
    }

    #[test]
    fn full_union_preserves_recipient_wall_under_physical_reflection() {
        let rows = [
            Shape::Polygon(crate::geometry::Polygon::full()),
            crate::io::parse_wkt("POLYGON ZM((0 0 11 23,2 0 11 23,2 2 11 23,0 2 11 23,0 0 11 23))")
                .unwrap(),
            Shape::Point(Point::new_raw_xy(5.0, 5.0)),
        ];
        let region = chart_source_rows(&rows, true);
        assert!(region.occupied_faces.iter().all(|&face| face));
        let root = region
            .root
            .expect("the original polygon recipient supplies a real wall germ");
        let (ports, vertices, edges) =
            region.assignment(|point| Point::new_raw_xy(-point.x, point.y), None);
        let original_point = ports
            .iter()
            .zip(&vertices)
            .find_map(|(port, &vertex)| {
                matches!((port.point.x, port.point.y), (-5.0, 5.0))
                    .then_some(vertex)
                    .flatten()
            })
            .expect("the independent off-wall recipient has an actual source identity");
        assert!(
            region
                .source
                .signature
                .vertex_host(original_point)
                .is_some_and(|host| host.face().is_some()),
            "the original point retains its source open-face host"
        );
        assert!(
            edges
                .iter()
                .any(|edge| matches!(edge.role, ProofSpan::Wall(_)))
        );
        for (map_reversed, accepted) in [(true, true), (false, false)] {
            let admission = GeographicAdmission::AllFacesOccupied {
                source: &region.source,
                root,
                map_reversed,
            };
            let outcome = admit_spherical(
                region.frame,
                &ports,
                &vertices,
                &edges,
                admission,
                &mut Unmetered,
            )
            .unwrap();
            assert_eq!(matches!(outcome, MappedAttempt::Admitted(())), accepted);
        }
    }

    #[test]
    fn undivided_full_keeps_recipient_fans_under_physical_reflection() {
        let rows = [
            Shape::Polygon(crate::geometry::Polygon::full()),
            crate::io::parse_wkt("MULTILINESTRING((0 0,2 0),(0 0,0 2),(0 0,-2 0))").unwrap(),
            crate::io::parse_wkt("POINT(5 5)").unwrap(),
        ];
        let region = chart_source_rows(&rows, true);
        for (reflect, map_reversed, accepted) in [
            (false, false, true),
            (true, true, true),
            (true, false, false),
        ] {
            let (ports, vertices, edges) = region.assignment(
                |point| Point::new_raw_xy(if reflect { -point.x } else { point.x }, point.y),
                None,
            );
            assert!(
                edges.len() >= 3 && ports.len() >= 5,
                "the Full source retains line fan and point recipients"
            );
            let outcome = admit_spherical(
                region.frame,
                &ports,
                &vertices,
                &edges,
                region.undivided_admission(map_reversed).unwrap(),
                &mut Unmetered,
            )
            .unwrap();
            assert_eq!(matches!(outcome, MappedAttempt::Admitted(())), accepted);
        }
    }
}
