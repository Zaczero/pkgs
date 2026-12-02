use crate::geometry::embedding_completion::areal::{ProofSpan, VertexHost};
use crate::geometry::embedding_completion::rounding::RoundedCells;

fn face_germ_fixture(
    coordinates: &[(f64, f64)],
    edges: &[[u32; 2]],
    edge_darts: &[u32],
    vertex_ids: &[Option<u32>],
) -> (RoundedCells, Vec<ProofSpan>, Vec<Option<u32>>) {
    use crate::geometry::embedding_completion::rounding::RoundedCells;
    use crate::geometry::graph::CellTopology as _;

    assert_eq!(edges.len(), edge_darts.len());
    assert_eq!(coordinates.len(), vertex_ids.len());
    let sites = coordinates.iter().map(|&(x, y)| XY::new(x, y)).collect();
    let mut work = Unmetered;
    let cells = match RoundedCells::from_literal(sites, edges, &mut work).unwrap() {
        std::ops::ControlFlow::Continue(cells) => cells,
        std::ops::ControlFlow::Break(_) => panic!("the source cells have known incidence"),
    };
    let mut spans = Vec::with_capacity(cells.span_count());
    for span in 0..cells.span_count() {
        let use_row = cells.first_span_input(span);
        let stable_dart = *edge_darts
            .get(use_row.input)
            .expect("each admitted edge retains its source dart");
        spans.push(ProofSpan::Wall(stable_dart).oriented(use_row.reversed));
    }
    let vertices = cells
        .graph
        .representatives
        .iter()
        .map(|&source| {
            *vertex_ids
                .get(source as usize)
                .expect("each admitted site retains its source identity")
        })
        .collect();
    (cells, spans, vertices)
}

fn local_face_germ_darts(
    spans: &[ProofSpan],
    stable_germ_dart: u32,
    reverse_native: bool,
) -> Vec<u32> {
    spans
        .iter()
        .enumerate()
        .filter_map(|(span, role)| {
            let ProofSpan::Wall(dart) = *role else {
                return None;
            };
            let normalized = dart ^ u32::from(reverse_native);
            (normalized / 2 == stable_germ_dart / 2).then(|| {
                u32::try_from(span.wrapping_mul(2))
                    .expect("admitted paired darts")
                    .wrapping_add((normalized ^ stable_germ_dart) & 1)
            })
        })
        .collect()
}

#[test]
fn source_wall_fan_preserves_cyclic_order_through_movement() {
    use crate::geometry::embedding_completion::areal::{ArealSignature, ProofSpan};

    let edges = [[0, 1], [1, 2], [2, 0], [0, 3], [0, 4]];
    let darts = [0, 2, 4, 6, 8];
    let vertices = [Some(0), Some(1), Some(2), Some(3), Some(4)];
    let signature = |coordinates: &[(f64, f64)]| {
        let (cells, mut spans, vertices) =
            face_germ_fixture(coordinates, &edges, &darts, &vertices);
        for span in &mut spans {
            if let ProofSpan::Wall(dart @ (6..=9)) = *span {
                *span = ProofSpan::Line(dart);
            }
        }
        ArealSignature::from_cells_with_exterior(
            &cells,
            &spans,
            &vertices,
            0,
            false,
            &mut Unmetered,
        )
        .unwrap()
        .signature
    };
    let reference = signature(&[(0.0, 0.0), (2.0, 0.0), (0.0, 2.0), (-1.0, 0.0), (0.0, -1.0)]);
    let moved = signature(&[
        (0.0, 0.0),
        (2.0, 0.0),
        (0.0, 2.0),
        (-1.0, -1.0),
        (1.0, -1.0),
    ]);
    let reordered = signature(&[(0.0, 0.0), (2.0, 0.0), (0.0, 2.0), (0.0, -1.0), (-1.0, 0.0)]);
    assert!(reference.matches(&moved));
    assert!(reference.rotation_matches(&moved, 0));
    assert!(!reference.rotation_matches(&reordered, 0));
    assert!(!reference.matches(&reordered));
}

#[test]
fn line_only_fan_retains_rotation_without_creating_wall_faces() {
    use crate::geometry::embedding_completion::areal::{ArealSignature, ProofSpan};

    let edges = [[0, 1], [0, 2], [0, 3], [0, 4]];
    let darts = [0, 2, 4, 6];
    let vertices = [Some(0), Some(1), Some(2), Some(3), None];
    let signature = |coordinates: &[(f64, f64)], reversed| {
        let (cells, mut spans, vertices) =
            face_germ_fixture(coordinates, &edges, &darts, &vertices);
        for span in &mut spans {
            let ProofSpan::Wall(dart) = *span else {
                unreachable!("the fixture begins with its source-labelled spans");
            };
            *span = if dart / 2 == 3 {
                ProofSpan::Omitted
            } else {
                ProofSpan::Line(dart)
            };
        }
        let result = ArealSignature::from_cells_without_walls(
            &cells,
            &spans,
            &vertices,
            reversed,
            &mut Unmetered,
        )
        .unwrap();
        assert_eq!(result.wall_component_extent(), 0);
        assert!(result.native_face_ranks().iter().all(|&face| face == 0));
        result.signature
    };
    let original = [(0.0, 0.0), (2.0, 0.0), (0.0, 2.0), (-2.0, 0.0), (0.0, -2.0)];
    let reference = signature(&original, false);
    let moved_scaffold = signature(
        &[(0.0, 0.0), (2.0, 0.0), (0.0, 2.0), (-2.0, 0.0), (1.0, -2.0)],
        false,
    );
    assert!(reference.matches(&moved_scaffold));
    let reflected = original.map(|(x, y)| (-x, y));
    let correctly_oriented = signature(&reflected, true);
    let wrong_orientation = signature(&reflected, false);
    assert!(reference.matches(&correctly_oriented));
    assert!(correctly_oriented.matches(&reference));
    assert!(reference.rotation_matches(&correctly_oriented, 0));
    assert!(!reference.rotation_matches(&wrong_orientation, 0));
    assert!(
        reference
            .mismatched_vertices(&wrong_orientation)
            .contains(&0)
    );
    assert!(
        wrong_orientation
            .mismatched_vertices(&reference)
            .contains(&0)
    );
    assert!(!reference.matches(&wrong_orientation));
    assert!(!wrong_orientation.matches(&reference));
}

#[test]
fn isolated_source_vertex_keeps_its_original_wall_host() {
    use crate::geometry::embedding_completion::areal::ArealSignature;

    let edges = [[0, 1], [1, 2], [2, 3], [3, 0]];
    let darts = [0, 2, 4, 6];
    let vertices = [Some(0), Some(1), Some(2), Some(3), Some(4)];
    let signature = |x| {
        let (cells, spans, vertices) = face_germ_fixture(
            &[(0.0, 0.0), (1.0, 0.0), (1.0, 2.0), (0.0, 2.0), (x, 1.0)],
            &edges,
            &darts,
            &vertices,
        );
        ArealSignature::from_cells_with_exterior(
            &cells,
            &spans,
            &vertices,
            0,
            false,
            &mut Unmetered,
        )
        .unwrap()
        .signature
    };
    let outside = signature(2.0);
    let same_host = signature(3.0);
    let inside = signature(0.5);
    assert_eq!(outside.vertex_host(4), same_host.vertex_host(4));
    assert_ne!(outside.vertex_host(4), inside.vertex_host(4));
    assert!(outside.matches(&same_host));
    assert!(!outside.matches(&inside));
}

#[test]
fn source_face_germ_selects_its_directed_side_across_native_reversal() {
    use crate::geometry::embedding_completion::areal::{ArealSignature, CellArealReference};
    use crate::geometry::graph::CellTopology as _;

    let coordinates = [(0.0, 0.0), (2.0, 0.0), (0.0, 2.0)];
    let edges = [[0, 1], [1, 2], [2, 0]];
    let edge_darts = [0, 2, 4];
    let vertex_ids = [Some(0), Some(1), Some(2)];
    let (cells, spans, vertices) =
        face_germ_fixture(&coordinates, &edges, &edge_darts, &vertex_ids);
    let mut work = Unmetered;
    let closed =
        ArealSignature::from_closed_cells(&cells, &spans, &vertices, 0, false, &mut work).unwrap();
    assert_eq!(closed.reference, CellArealReference::ClosedWallComponent);
    assert_eq!(closed.signature.vertex_host(0), Some(VertexHost::Anchor));
    assert_eq!(closed.signature.vertex_host(3), None);
    let mut work = Unmetered;
    let source =
        ArealSignature::from_cells_with_face_germ(&cells, &spans, &vertices, 0, false, &mut work)
            .unwrap();
    let CellArealReference::SourceFaceGerm {
        stable_dart,
        stable_face,
    } = source.reference
    else {
        panic!("the source reference remains a directed face germ");
    };
    assert_eq!(stable_dart, 0);
    assert_eq!(source.signature.exterior_face(), None);
    let germ_darts = local_face_germ_darts(&spans, stable_dart, false);
    let [source_dart] = germ_darts.as_slice() else {
        panic!("the unsplit germ occurs once");
    };
    assert_eq!(
        source.canonical_face(cells.left_face(*source_dart)),
        stable_face
    );
    assert_ne!(
        source.canonical_face(cells.left_face(*source_dart ^ 1)),
        stable_face,
        "the directed source dart selects its left face, not its twin"
    );

    let reflected = coordinates.map(|(x, y)| (x, -y));
    let (cells, spans, vertices) = face_germ_fixture(&reflected, &edges, &edge_darts, &vertex_ids);
    let mut work = Unmetered;
    let reversed =
        ArealSignature::from_cells_with_face_germ(&cells, &spans, &vertices, 0, true, &mut work)
            .unwrap();
    assert_eq!(source.reference, reversed.reference);
    assert!(source.signature.matches(&reversed.signature));
    let germ_darts = local_face_germ_darts(&spans, 0, true);
    let [source_dart] = germ_darts.as_slice() else {
        panic!("the reversed native germ occurs once");
    };
    assert_eq!(
        reversed.canonical_face(cells.left_face(*source_dart)),
        stable_face
    );
}

#[test]
fn source_face_germ_is_invariant_under_wall_subdivision() {
    use crate::geometry::embedding_completion::areal::{ArealSignature, CellArealReference};
    use crate::geometry::graph::CellTopology as _;

    let original = [(0.0, 0.0), (2.0, 0.0), (0.0, 2.0)];
    let original_edges = [[0, 1], [1, 2], [2, 0]];
    let original_darts = [0, 2, 4];
    let original_vertices = [Some(0), Some(1), Some(2)];
    let (cells, spans, vertices) = face_germ_fixture(
        &original,
        &original_edges,
        &original_darts,
        &original_vertices,
    );
    let mut work = Unmetered;
    let source =
        ArealSignature::from_cells_with_face_germ(&cells, &spans, &vertices, 0, false, &mut work)
            .unwrap();

    let subdivided = [(0.0, 0.0), (2.0, 0.0), (0.0, 2.0), (1.0, 0.0)];
    let subdivided_edges = [[0, 3], [3, 1], [1, 2], [2, 0]];
    let subdivided_darts = [0, 0, 2, 4];
    let subdivided_vertices = [Some(0), Some(1), Some(2), None];
    let (cells, spans, vertices) = face_germ_fixture(
        &subdivided,
        &subdivided_edges,
        &subdivided_darts,
        &subdivided_vertices,
    );
    let mut work = Unmetered;
    let refined =
        ArealSignature::from_cells_with_face_germ(&cells, &spans, &vertices, 0, false, &mut work)
            .unwrap();
    let CellArealReference::SourceFaceGerm {
        stable_dart,
        stable_face,
    } = refined.reference
    else {
        panic!("subdivision preserves the source face germ");
    };
    let occurrences = local_face_germ_darts(&spans, stable_dart, false);
    assert_eq!(occurrences.len(), 2);
    assert!(
        occurrences
            .iter()
            .all(|&dart| { refined.canonical_face(cells.left_face(dart)) == stable_face })
    );
    assert!(source.signature.matches(&refined.signature));
    assert_eq!(source.reference, refined.reference);
}

#[test]
fn source_face_germ_roots_nested_and_disconnected_wall_hosts() {
    use crate::geometry::embedding_completion::areal::{ArealSignature, CellArealReference};

    let coordinates = [
        (-10.0, -10.0),
        (10.0, -10.0),
        (10.0, 10.0),
        (-10.0, 10.0),
        (-3.0, -3.0),
        (3.0, -3.0),
        (3.0, 3.0),
        (-3.0, 3.0),
        (20.0, 0.0),
        (24.0, 0.0),
        (24.0, 4.0),
        (20.0, 4.0),
    ];
    let edges = [
        [0, 1],
        [1, 2],
        [2, 3],
        [3, 0],
        [4, 5],
        [5, 6],
        [6, 7],
        [7, 4],
        [8, 9],
        [9, 10],
        [10, 11],
        [11, 8],
    ];
    let edge_darts: [u32; 12] =
        std::array::from_fn(|edge| u32::try_from(edge.wrapping_mul(2)).unwrap());
    let vertex_ids: [Option<u32>; 12] =
        std::array::from_fn(|vertex| Some(u32::try_from(vertex).unwrap()));
    let (cells, spans, vertices) =
        face_germ_fixture(&coordinates, &edges, &edge_darts, &vertex_ids);
    let mut work = Unmetered;
    let source =
        ArealSignature::from_cells_with_face_germ(&cells, &spans, &vertices, 0, false, &mut work)
            .unwrap();
    let CellArealReference::SourceFaceGerm { stable_face, .. } = source.reference else {
        panic!("the nested arrangement is rooted at its source germ");
    };
    assert_eq!(source.signature.face_keys.len(), 4);

    let mut work = Unmetered;
    let exterior =
        ArealSignature::from_cells_with_exterior(&cells, &spans, &vertices, 0, false, &mut work)
            .unwrap();
    assert_eq!(exterior.reference, CellArealReference::ExteriorFace);
    let exterior_face = exterior
        .signature
        .exterior_face()
        .expect("planar source owner labels its exterior");
    assert_eq!(source.signature.face_keys, exterior.signature.face_keys);
    let face_for_cycles = |cycles: &[u32]| {
        u32::try_from(
            source
                .signature
                .face_keys
                .iter()
                .position(|key| key.as_slice() == cycles)
                .expect("the source topology retains each named face cycle"),
        )
        .unwrap()
    };
    let annulus_face = face_for_cycles(&[0, 9]);
    let inner_face = face_for_cycles(&[8]);
    let disconnected_face = face_for_cycles(&[16]);
    assert_eq!(stable_face, annulus_face);
    assert_eq!(exterior_face, face_for_cycles(&[1, 17]));

    assert_eq!(source.parent_faces.host(annulus_face), None);
    assert_eq!(source.parent_faces.host(exterior_face), Some(annulus_face));
    assert_eq!(source.parent_faces.host(inner_face), Some(annulus_face));
    assert_eq!(
        source.parent_faces.host(disconnected_face),
        Some(exterior_face)
    );
    assert_eq!(exterior.parent_faces.host(exterior_face), None);
    assert_eq!(
        exterior.parent_faces.host(annulus_face),
        Some(exterior_face)
    );
    assert_eq!(exterior.parent_faces.host(inner_face), Some(annulus_face));
    assert_eq!(
        exterior.parent_faces.host(disconnected_face),
        Some(exterior_face)
    );

    for vertex in 0..8 {
        assert_eq!(
            source.signature.vertex_host(vertex),
            Some(VertexHost::OpenFace(stable_face)),
            "nested wall component vertex {vertex} is hosted by the germ face"
        );
    }
    for vertex in 8..12 {
        assert_eq!(
            source.signature.vertex_host(vertex),
            Some(VertexHost::OpenFace(exterior_face)),
            "disconnected wall component vertex {vertex} is hosted by Exterior"
        );
    }
    for vertex in 0..4 {
        assert_eq!(
            exterior.signature.vertex_host(vertex),
            Some(VertexHost::OpenFace(exterior_face)),
            "outer wall component vertex {vertex} is hosted by Exterior"
        );
    }
    for vertex in 4..8 {
        assert_eq!(
            exterior.signature.vertex_host(vertex),
            Some(VertexHost::OpenFace(annulus_face)),
            "inner wall component vertex {vertex} is hosted by the annulus"
        );
    }
}

#[test]
fn source_face_germ_rejects_absent_and_inconsistent_wall_labels() {
    use crate::geometry::embedding_completion::areal::ArealSignature;

    let triangle = [(0.0, 0.0), (2.0, 0.0), (0.0, 2.0)];
    let triangle_edges = [[0, 1], [1, 2], [2, 0]];
    let triangle_darts = [0, 2, 4];
    let triangle_vertices = [Some(0), Some(1), Some(2)];
    let (cells, spans, vertices) = face_germ_fixture(
        &triangle,
        &triangle_edges,
        &triangle_darts,
        &triangle_vertices,
    );
    assert!(
        ArealSignature::from_cells_with_face_germ(
            &cells,
            &spans,
            &vertices,
            100,
            false,
            &mut Unmetered,
        )
        .is_err(),
        "an absent source dart cannot choose a face by fallback"
    );

    let coordinates = [
        (0.0, 0.0),
        (2.0, 0.0),
        (1.0, 2.0),
        (5.0, 0.0),
        (7.0, 0.0),
        (6.0, 2.0),
    ];
    let edges = [[0, 1], [1, 2], [2, 0], [3, 4], [4, 5], [5, 3]];
    let edge_darts = [0, 10, 12, 2, 10, 6];
    let vertex_ids = [Some(0), Some(1), Some(2), Some(3), Some(4), Some(5)];
    let (cells, spans, vertices) =
        face_germ_fixture(&coordinates, &edges, &edge_darts, &vertex_ids);
    assert!(
        ArealSignature::from_cells_with_face_germ(
            &cells,
            &spans,
            &vertices,
            10,
            false,
            &mut Unmetered,
        )
        .is_err(),
        "two occurrences of one germ dart cannot select different source faces"
    );
}

#[test]
fn coarsened_wall_cycles_skip_internal_lines_and_omitted_spans() {
    use crate::geometry::embedding_completion::areal::{
        ArealSignature, CellArealReference, ProofSpan,
    };
    use crate::geometry::graph::CellTopology as _;

    let coordinates = [(0.0, 0.0), (4.0, 0.0), (4.0, 4.0), (0.0, 4.0)];
    let edges = [[0, 1], [1, 2], [2, 3], [3, 0], [0, 2]];
    let edge_darts = [2, 4, 6, 8, 0];
    let vertex_ids = [Some(0), Some(1), Some(2), Some(3)];
    let (cells, walls, vertices) =
        face_germ_fixture(&coordinates, &edges, &edge_darts, &vertex_ids);
    let diagonal = walls
        .iter()
        .position(|role| matches!(role, ProofSpan::Wall(0 | 1)))
        .unwrap();
    let ProofSpan::Wall(diagonal_tag) = walls[diagonal] else {
        unreachable!();
    };
    let [left, right] = cells.span_faces(diagonal);
    assert_ne!(left, right);
    for (role, expected_fan) in [
        (ProofSpan::Line(diagonal_tag), &[0, 2, 9][..]),
        (ProofSpan::Omitted, &[2, 9][..]),
    ] {
        let mut spans = walls.clone();
        spans[diagonal] = role;
        let result = ArealSignature::from_cells_with_face_germ(
            &cells,
            &spans,
            &vertices,
            2,
            false,
            &mut Unmetered,
        )
        .unwrap();
        assert_eq!(result.signature.face_keys, [vec![2], vec![3]]);
        assert_eq!(result.canonical_face(left), 0);
        assert_eq!(result.canonical_face(right), 0);
        assert_eq!(result.reference, CellArealReference::SourceFaceGerm {
            stable_dart: 2,
            stable_face: 0
        });
        assert!(result.parent_faces.keys().eq([None, Some(3)]));
        assert!(result.parent_faces.hosts().eq([None, Some(0)]));
        let (_, fan) = result
            .signature
            .fan_rows
            .iter()
            .find(|(vertex, _)| *vertex == 0)
            .unwrap();
        assert_eq!(fan, expected_fan);
    }
}

#[test]
fn parent_face_hosts_follow_wall_component_incidence_not_minimum_dart_twins() {
    use crate::geometry::embedding_completion::areal::ArealSignature;
    use crate::geometry::graph::CellTopology as _;

    let coordinates = [(0.0, 0.0), (4.0, 0.0), (4.0, 4.0), (0.0, 4.0)];
    let edges = [[0, 1], [1, 2], [2, 3], [3, 0], [0, 2]];
    // The diagonal has the minimum stable edge ID. Its two directed sides bound
    // the two bounded faces, so each minimum-dart twin points at its sibling.
    let edge_darts = [2, 4, 6, 8, 0];
    let vertex_ids = [Some(0), Some(1), Some(2), Some(3)];
    let (cells, spans, vertices) =
        face_germ_fixture(&coordinates, &edges, &edge_darts, &vertex_ids);
    let mut work = Unmetered;
    let exterior =
        ArealSignature::from_cells_with_exterior(&cells, &spans, &vertices, 0, false, &mut work)
            .unwrap();
    let exterior_face = exterior
        .signature
        .exterior_face()
        .expect("the source names a distinguished planar exterior");
    assert_eq!(
        exterior.parent_faces.len(),
        exterior.signature.face_keys.len()
    );
    assert_eq!(exterior.parent_faces.host(exterior_face), None);
    let bounded_faces = (0..exterior.signature.face_keys.len())
        .filter(|&face| face as u32 != exterior_face)
        .collect::<Vec<_>>();
    assert_eq!(bounded_faces.len(), 2);
    for face in bounded_faces {
        let &[minimum_dart] = exterior.signature.face_keys[face].as_slice() else {
            panic!("each triangular face has one boundary cycle");
        };
        assert_eq!(
            minimum_dart / 2,
            0,
            "the shared diagonal is the minimum edge"
        );
        let darts = local_face_germ_darts(&spans, minimum_dart, false);
        let [dart] = darts.as_slice() else {
            panic!("the diagonal occurs once in the admitted graph");
        };
        let twin_face = exterior.canonical_face(cells.left_face(*dart ^ 1));
        assert_ne!(twin_face, exterior_face);
        assert_ne!(
            twin_face, face as u32,
            "the twin belongs to the sibling face"
        );
        assert_eq!(
            exterior.parent_faces.host(face as u32),
            Some(exterior_face),
            "both bounded faces inherit the host of their actual parent wall component"
        );
    }

    let mut work = Unmetered;
    let closed =
        ArealSignature::from_closed_cells(&cells, &spans, &vertices, 0, false, &mut work).unwrap();
    assert!(
        closed.parent_faces.hosts().all(|host| host.is_none()),
        "the unhosted closed-wall anchor remains an unhosted face parent"
    );
}

#[test]
fn undivided_surface_reference_admits_wall_free_quotients_only() {
    use crate::geometry::embedding_completion::areal::{
        ArealSignature, CellArealReference, ProofSpan,
    };

    let empty_coordinates: [(f64, f64); 0] = [];
    let empty_edges: [[u32; 2]; 0] = [];
    let empty_darts: [u32; 0] = [];
    let empty_vertices: [Option<u32>; 0] = [];
    let (cells, spans, vertices) = face_germ_fixture(
        &empty_coordinates,
        &empty_edges,
        &empty_darts,
        &empty_vertices,
    );
    let mut work = Unmetered;
    let empty =
        ArealSignature::from_cells_without_walls(&cells, &spans, &vertices, false, &mut work)
            .unwrap();
    assert_eq!(empty.reference, CellArealReference::UndividedSurface);
    assert_eq!(empty.signature.exterior_face(), None);
    assert_eq!(empty.signature.face_keys.len(), 1);
    assert!(empty.parent_faces.hosts().eq([None]));

    let point_coordinates = [(5.0, 6.0)];
    let point_ids = [Some(7)];
    let (cells, spans, vertices) =
        face_germ_fixture(&point_coordinates, &empty_edges, &empty_darts, &point_ids);
    let mut work = Unmetered;
    let point =
        ArealSignature::from_cells_without_walls(&cells, &spans, &vertices, false, &mut work)
            .unwrap();
    assert_eq!(point.reference, CellArealReference::UndividedSurface);
    assert_eq!(
        point.signature.vertex_host(7),
        Some(VertexHost::OpenFace(0))
    );
    assert!(point.parent_faces.hosts().eq([None]));

    let triangle = [(0.0, 0.0), (2.0, 0.0), (0.0, 2.0)];
    let triangle_edges = [[0, 1], [1, 2], [2, 0]];
    let triangle_darts = [0, 2, 4];
    let triangle_ids = [Some(0), Some(1), Some(2)];
    let (cells, wall_spans, vertices) =
        face_germ_fixture(&triangle, &triangle_edges, &triangle_darts, &triangle_ids);
    let line_spans = wall_spans
        .iter()
        .map(|span| match *span {
            ProofSpan::Wall(dart) | ProofSpan::Line(dart) => ProofSpan::Line(dart),
            ProofSpan::Omitted => ProofSpan::Omitted,
        })
        .collect::<Vec<_>>();
    let mut work = Unmetered;
    let line =
        ArealSignature::from_cells_without_walls(&cells, &line_spans, &vertices, false, &mut work)
            .unwrap();
    assert_eq!(line.reference, CellArealReference::UndividedSurface);
    assert_eq!(line.signature.face_keys.len(), 1);
    assert!(line.native_face_ranks().iter().all(|&face| face == 0));

    let omitted_spans = vec![ProofSpan::Omitted; wall_spans.len()];
    let mut work = Unmetered;
    let omitted = ArealSignature::from_cells_without_walls(
        &cells,
        &omitted_spans,
        &vertices,
        false,
        &mut work,
    )
    .unwrap();
    assert_eq!(omitted.reference, CellArealReference::UndividedSurface);
    assert_eq!(omitted.signature.face_keys.len(), 1);

    let mut work = Unmetered;
    assert!(
        ArealSignature::from_cells_without_walls(&cells, &wall_spans, &vertices, false, &mut work,)
            .is_err(),
        "a retained areal wall cannot use the wall-free reference"
    );
}
