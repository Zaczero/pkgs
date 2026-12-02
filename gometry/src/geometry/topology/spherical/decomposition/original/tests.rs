//! Actual original-source controls through shared cube charts and world stitching.

use super::*;
use crate::geographic::GeographicFrame;
use crate::geometry::graph::forward_dart;
use crate::geometry::topology::spherical::world::WorldCells;
use crate::geometry::types::{SurfaceRing, SurfaceSide};
use crate::geometry::{CoordinateAxes, Point, Polygon, Shape, TopologyDomain};

fn sources(wkts: &[&str]) -> SourceCatalog {
    let shapes = wkts
        .iter()
        .map(|wkt| {
            let shape = crate::io::parse_wkt(wkt).unwrap();
            match shape {
                Shape::Polygon(polygon) => Shape::Polygon(Polygon::surface(
                    SurfaceRing::new(polygon.shell().unwrap().clone(), SurfaceSide::Left),
                    Vec::new(),
                )),
                shape @ (Shape::Point(_)
                | Shape::MultiPoint(_)
                | Shape::LineString(_)
                | Shape::MultiLineString(_)
                | Shape::MultiPolygon(_)
                | Shape::GeometryCollection(_)
                | Shape::Empty(..)) => shape,
                Shape::Extended(_) => unreachable!("test fixtures hold simple features only"),
            }
        })
        .collect::<Vec<_>>();
    SourceCatalog::collect(
        TopologyDomain::Spherical(GeographicFrame::crs84()),
        shapes.iter(),
        CoordinateAxes::XY,
    )
    .unwrap()
}

fn semantic_world(cube: &OriginalCube<'_>, events: &OriginalEvents) -> WorldCells {
    let (atoms, charts, world) = cube.topology(events, &mut Unmetered).unwrap();
    assert_eq!(charts.len(), 6);
    WorldCells::semantic_quotient(
        events.events().len(),
        events.atoms(),
        cube,
        &atoms,
        &world,
        &mut Unmetered,
    )
    .unwrap()
    .0
}

#[test]
fn settled_chart_port_orders_equal_to_itself_without_expanding_its_crossing() {
    use crate::geometry::topology::spherical::grid_recovery::GridWork;

    let sources = sources(&["LINESTRING(-4 -2,4 3)", "LINESTRING(-4 3,4 -1)"]);
    let events = OriginalEvents::build(&sources).unwrap();
    let crossing = (0..u32::try_from(events.events().len()).unwrap())
        .map(|id| events.direction(id))
        .find(|direction| matches!(direction, Direction::Crossing { .. }))
        .expect("the two minor arcs cross once");
    let [axes, ..] = AXES;
    let points = OriginalPoints {
        predicates: events.predicates(),
        axes,
        reflected: false,
        points: vec![crossing, Direction::Native([1.0, 0.0, 1.0])],
    };
    // The sweep compares its event height against the same starting, ending,
    // or query port. Charge the comparison, not a second proof of its location.
    let mut work = GridWork::new("chart port identity", 1);
    assert_eq!(
        points
            .compare_axis_with_work(0, 0, RayAxis::Y, &mut work)
            .unwrap(),
        Ordering::Equal
    );
    assert_eq!(
        points.compare_axis(0, 1, RayAxis::Y).unwrap(),
        Ordering::Less
    );
}

#[test]
fn face_admission_preserves_boundary_zeros_and_rejects_extended_walls() {
    use ExactSign::{Positive, Zero};

    let predicates = Predicates::new().unwrap();
    for axes in AXES {
        let signs = |local: [i32; 3]| {
            let ray = Direction::Native(axes.to_world(local).map(f64::from));
            admitted_wall_signs(&predicates, axes, ray, &mut Unmetered).unwrap()
        };
        assert_eq!(signs([0, 0, 1]), Some([Positive; 4]));
        assert_eq!(signs([1, -1, 1]), Some([Zero, Zero, Positive, Positive]));
        // This ray is on the extended east wall, but outside the north wall.
        assert_eq!(signs([1, 2, 1]), None);
    }
}

#[test]
fn original_cube_cut_and_ancestry_are_charged_without_publishing_wall_sites() {
    use crate::geometry::topology::spherical::grid_recovery::GridWork;
    let sources = sources(&["LINESTRING(-60 0.4,60 0.4)", "LINESTRING(-0.6 -5,0.6 5)"]);
    let events = || OriginalEvents::build(&sources).unwrap();
    let mut low = GridWork::new("cube cuts", 128);
    let Err(error) = OriginalAtlas::from_events(events(), &mut low) else {
        panic!("cube atlas cannot finish with a low account")
    };
    assert!(matches!(
        error.kind(),
        crate::error::ErrorKind::Geometry(
            crate::geometry::GeometryErrorKind::GeographicGridWorkLimit { .. }
        )
    ));
    let mut funded = GridWork::new("cube cuts", 1_000_000);
    let atlas = OriginalAtlas::from_events(events(), &mut funded).unwrap();
    assert_eq!(atlas.events().events().len(), 5);
    assert!(atlas.subdivision.nodes.len() > 5);
    assert_eq!(atlas.semantic.darts().len(), 8);
    assert_eq!(atlas.semantic.face_count(), 1);
}

#[test]
fn original_chart_and_world_assembly_share_the_work_account() {
    use crate::geometry::topology::spherical::grid_recovery::GridWork;
    let sources = sources(&["LINESTRING(-60 0.4,60 0.4)", "LINESTRING(-0.6 -5,0.6 5)"]);
    let events = OriginalEvents::build(&sources).unwrap();
    let cube = OriginalCube::from_original(&events, &mut Unmetered).unwrap();
    let mut low = GridWork::new("chart and world assembly", 128);
    let Err(error) = cube.topology(&events, &mut low) else {
        panic!("low account must stop before a world is returned");
    };
    assert!(matches!(
        error.kind(),
        crate::error::ErrorKind::Geometry(
            crate::geometry::GeometryErrorKind::GeographicGridWorkLimit { .. }
        )
    ));
    let mut funded = GridWork::new("chart and world assembly", 1_000_000);
    let (atoms, charts, world) = cube.topology(&events, &mut funded).unwrap();
    assert_eq!(charts.len(), 6);
    assert!(world.face_count() >= charts.len());
    assert_eq!(world.darts().len(), 2 * world.span_atoms().len());
    let (semantic, _) = WorldCells::semantic_quotient(
        events.events().len(),
        events.atoms(),
        &cube,
        &atoms,
        &world,
        &mut funded,
    )
    .unwrap();
    assert_eq!(semantic.darts().len(), 8);
    assert_eq!(semantic.face_count(), 1);
}

#[test]
fn original_world_quotient_debits_wall_stitching_and_retains_crossing() {
    use crate::geometry::topology::spherical::graph::original::events::EventOrigin;
    use crate::geometry::topology::spherical::grid_recovery::GridWork;
    let sources = sources(&["LINESTRING(-60 0.4,60 0.4)", "LINESTRING(-0.6 -5,0.6 5)"]);
    let events = OriginalEvents::build(&sources).unwrap();
    let cube = OriginalCube::from_original(&events, &mut Unmetered).unwrap();
    let (atoms, _, world) = cube.topology(&events, &mut Unmetered).unwrap();
    let quotient = |work: &mut GridWork| {
        WorldCells::semantic_quotient(
            events.events().len(),
            events.atoms(),
            &cube,
            &atoms,
            &world,
            work,
        )
    };
    let mut low = GridWork::new("semantic quotient", 30);
    assert!(
        matches!(quotient(&mut low),Err(error) if matches!(error.kind(),crate::error::ErrorKind::Geometry(crate::geometry::GeometryErrorKind::GeographicGridWorkLimit {..})))
    );
    let mut funded = GridWork::new("semantic quotient", 100_000);
    let (semantic, parents) = quotient(&mut funded).unwrap();
    assert_eq!(semantic.face_count(), 1);
    assert!(world.face_count() > semantic.face_count());
    assert_eq!(parents, vec![0; world.face_count()]);
    assert_eq!(semantic.darts().len(), 8);
    let crossing = events
        .events()
        .iter()
        .position(|event| {
            event
                .origins()
                .iter()
                .any(|origin| matches!(origin, EventOrigin::Crossing { .. }))
        })
        .unwrap();
    assert_eq!(semantic.incident_darts(crossing as u32).len(), 4);
}

#[test]
fn full_source_has_distinct_computational_face_germs() {
    use crate::geometry::topology::grid_recovery::GridWork;
    let full = Shape::Polygon(Polygon::full());
    let sources = SourceCatalog::collect(
        TopologyDomain::Spherical(GeographicFrame::crs84()),
        [&full].into_iter(),
        CoordinateAxes::XY,
    )
    .unwrap();
    let atlas = OriginalAtlas::build(&sources, &mut Unmetered).unwrap();
    let first = Direction::Native([1.0, 0.0, 0.0]);
    let last = Direction::Native([-1.0, 0.0, 0.0]);
    let hosts = atlas
        .computational_face_germs(&[first, last, first])
        .unwrap();
    assert_eq!(hosts[0], hosts[2]);
    assert_ne!(hosts[0], hosts[1]);
    assert_eq!(atlas.semantic_face(hosts[0]), atlas.semantic_face(hosts[1]));

    let pole = Direction::Native([0., 0., 1.]);
    let mut low = GridWork::new("original polar face germ", 1);
    assert!(
        matches!(atlas.computational_face_germs_with_work(&[pole], &mut low),
        Err(error) if matches!(error.kind(), crate::error::ErrorKind::Geometry(
            crate::geometry::GeometryErrorKind::GeographicGridWorkLimit { .. })))
    );
    let mut funded = GridWork::new("original polar face germ", 100_000);
    let north = atlas
        .computational_face_germs_with_work(&[pole], &mut funded)
        .unwrap()[0];
    assert_eq!(atlas.semantic_face(north), atlas.semantic_face(hosts[0]));
}

#[test]
fn certified_event_search_matches_exact_singletons_at_aliases_and_boundaries() {
    let sources = sources(&[
        "LINESTRING (170 0,180 0,-170 0)",
        "LINESTRING (25 85,25 90)",
        "POLYGON ((1 1,4 1,4 4,1 4,1 1))",
    ]);
    let frame = sources.spherical_frame();
    let atlas = OriginalAtlas::build(&sources, &mut Unmetered).unwrap();
    let points = [
        Point::new_raw_xy(180.0, 0.0),
        Point::new_raw_xy(-180.0, 0.0),
        Point::new_raw_xy(180.0, 0.0),
        Point::new_raw_xy(175.0, 0.0),
        Point::new_raw_xy(-117.0, 90.0),
        Point::new_raw_xy(25.0, 90.0),
        Point::new_raw_xy(2.0, 2.0),
        Point::new_raw_xy(-2.0, 2.0),
        Point::new_raw_xy(1.0_f64.next_up(), 1.0),
    ];
    let mut scratch = SpanNominations::default();
    let exact = points.map(|point| atlas.locate_point(frame, point, &mut scratch).unwrap());
    assert!(atlas.event_order.get().is_none());
    assert!(matches!(exact[0], OriginalCell::Node(_)));
    assert_eq!(exact[0], exact[1]);
    assert!(matches!(exact[3], OriginalCell::Span(_)));
    assert!(matches!(exact[4], OriginalCell::Node(_)));
    assert_eq!(exact[4], exact[5]);
    assert_ne!(exact[6], exact[7]);
    assert_eq!(
        atlas.locate_points(frame, &points, &mut scratch).unwrap(),
        exact
    );
}

#[test]
fn open_faces_match_exact_cells_across_cube_charts_holes_and_isolated_points() {
    let sources = sources(&[
        "POLYGON ((-8 -6,9 -5,8 6,-8 7,-8 -6),(-2 -2,-1 2,3 1,-2 -2))",
        "POINT (4 3)",
        "LINESTRING (-100 12,-85 18)",
    ]);
    let frame = sources.spherical_frame();
    let atlas = OriginalAtlas::build(&sources, &mut Unmetered).unwrap();
    let probes = [
        (4.0, 3.0),
        (4.0, 3.01),
        (0.0, 0.1),
        (8.0, 6.0),
        (-85.0, 18.0),
        (3.0, 12.0),
        (97.0, 4.0),
        (-88.0, 15.0),
        (157.0, -12.0),
        (-32.0, 76.0),
        (72.0, -70.0),
        (45.0, 0.0),
    ]
    .map(|(x, y)| Point::new_raw_xy(x, y));
    let mut scratch = SpanNominations::default();
    let exact = probes.map(|p| atlas.locate_point(frame, p, &mut scratch).unwrap());
    assert!(matches!(exact[0], OriginalCell::Node(_)));
    assert!(atlas.open_face(probes[0], &mut scratch).unwrap().is_none());
    assert!(atlas.open_face(probes[1], &mut scratch).unwrap().is_some());
    assert_eq!(
        atlas.locate_points(frame, &probes, &mut scratch).unwrap(),
        exact
    );
}

fn assert_prefix_and_chains(cube: &OriginalCube<'_>, events: &OriginalEvents) {
    let (semantic, _) = cube
        .nodes
        .split_at_checked(events.events().len())
        .expect("every semantic event has a prefix node in the cube");
    for (id, site) in semantic.iter().enumerate() {
        assert!(matches!(site.origin, CutOrigin::Semantic(node) if node as usize == id));
        assert!(
            events
                .predicates()
                .same_direction(site.direction, events.direction(id as u32))
                .unwrap()
        );
    }
    for (atom, record) in events.atoms().atoms().iter().enumerate() {
        let pieces = cube.pieces.iter().filter(|piece| {
            matches!(piece.origin, PieceOrigin::Carrier { atom: parent, .. } if parent == atom)
        }).collect::<Vec<_>>();
        assert!(!pieces.is_empty());
        let ends = record.geometry.nodes();
        assert_eq!(pieces.first().unwrap().ends[0], ends[0]);
        assert_eq!(
            pieces.last().unwrap().ends[1],
            *ends.last().expect("an atom has at least one endpoint")
        );
        for [first, second] in pieces.array_windows::<2>() {
            assert_eq!(
                first.ends[1], second.ends[0],
                "even-dart pieces form a directed chain"
            );
        }
        for piece in pieces {
            let PieceOrigin::Carrier { interval, .. } = &piece.origin else {
                unreachable!()
            };
            assert_eq!(interval[0].atom(), atom);
            assert_eq!(
                interval[0].compare(&interval[1]).unwrap(),
                if piece.ends[0] == piece.ends[1] {
                    Ordering::Equal
                } else {
                    Ordering::Less
                }
            );
            for (node, station) in piece.ends.into_iter().zip(interval) {
                assert!(
                    events
                        .predicates()
                        .same_direction(cube.cut_node(node).direction, station.direction(),)
                        .unwrap()
                );
            }
        }
    }
}

#[test]
fn coincident_encoded_images_retain_distinct_component_hosts() {
    let tiny = 1.0e-322_f64;
    let polygon = format!("POLYGON((0 0,{tiny} 0,0 {tiny},0 0))");
    let inside = format!("POINT({} {})", tiny / 4.0, tiny / 4.0);
    let outside = format!("POINT({} {})", -tiny / 4.0, -tiny / 4.0);
    let sources = sources(&[&polygon, &inside, &outside]);
    let frame = sources.spherical_frame();
    let image = frame
        .spherical_direction(Point::new_raw_xy(0.0, 0.0))
        .unwrap();
    for point in [
        Point::new_raw_xy(tiny, 0.0),
        Point::new_raw_xy(0.0, tiny),
        Point::new_raw_xy(tiny / 4.0, tiny / 4.0),
        Point::new_raw_xy(-tiny / 4.0, -tiny / 4.0),
    ] {
        assert_eq!(
            frame.spherical_direction(point).unwrap(),
            image,
            "fixture must collide in the encoded image"
        );
    }
    let events = OriginalEvents::build(&sources).unwrap();
    let cube = OriginalCube::from_original(&events, &mut Unmetered).unwrap();
    assert_prefix_and_chains(&cube, &events);
    let world = semantic_world(&cube, &events);
    assert_eq!(
        world.face_count(),
        2,
        "the true triangle separates the sphere"
    );
    assert_eq!(world.point_hosts.len(), 2);
    assert_ne!(
        world.point_hosts[0].face, world.point_hosts[1].face,
        "original inside and outside points must not share an encoded-image host"
    );
    for host in &world.point_hosts {
        assert!(world.incident_darts(host.node).is_empty());
    }
}

#[rstest::rstest]
#[case::positive("POLYGON((45 9.999999999999998,45 10,0 11,45 9.999999999999998))")]
#[case::antipodal("POLYGON((-135 -9.999999999999998,-135 -10,180 -11,-135 -9.999999999999998))")]
fn near_join_ring_keeps_two_faces_without_a_nonincident_contact(#[case] wkt: &str) {
    let sources = sources(&[wkt]);
    let events = OriginalEvents::build(&sources).unwrap();
    assert!(events.words().iter().all(|word| word.visits().len() == 2));
    let cube = OriginalCube::from_original(&events, &mut Unmetered).unwrap();
    assert_prefix_and_chains(&cube, &events);
    assert_eq!(semantic_world(&cube, &events).face_count(), 2);
}

#[rstest::rstest]
#[case::published(
    "GEOMETRYCOLLECTION(MULTILINESTRING((-20 -10,30 25),(-15 30,25 -20)),POINT(3.754687237396271 8.161572021160993))"
)]
#[case::retained(
    "GEOMETRYCOLLECTION(MULTILINESTRING((37 11,53 29),(35 27,58 13)),POINT(45.518113074987625 21.290920248978672))"
)]
fn crossing_image_does_not_join_an_authored_point(#[case] wkt: &str) {
    let sources = sources(&[wkt]);
    let events = OriginalEvents::build(&sources).unwrap();
    let cube = OriginalCube::from_original(&events, &mut Unmetered).unwrap();
    assert_prefix_and_chains(&cube, &events);
    let world = semantic_world(&cube, &events);
    assert_eq!(world.face_count(), 1);
    assert_eq!(world.point_hosts.len(), 1);
    let point = world.point_hosts[0].node;
    assert!(world.incident_darts(point).is_empty());
    let crossing = events.words()[0].visits()[1];
    assert_eq!(crossing, events.words()[1].visits()[1]);
    assert_ne!(point, crossing);
    assert_eq!(world.incident_darts(crossing).len(), 4);
}

#[test]
fn wall_coincident_carrier_and_reciprocal_corners_have_one_identity() {
    let sources = sources(&["LINESTRING(45 0,45 80)"]);
    let events = OriginalEvents::build(&sources).unwrap();
    let cube = OriginalCube::from_original(&events, &mut Unmetered).unwrap();
    assert_prefix_and_chains(&cube, &events);
    let corners = cube
        .nodes
        .iter()
        .enumerate()
        .filter_map(|(id, node)| {
            events
                .predicates()
                .same_direction(node.direction, Direction::Native([1.0; 3]))
                .unwrap()
                .then_some(id as u32)
        })
        .collect::<Vec<_>>();
    assert_eq!(corners.len(), 1);
    let corner = corners[0];
    assert!(matches!(
        cube.cut_node(corner).origin,
        CutOrigin::Carrier { .. }
    ));
    let pieces = cube
        .pieces
        .iter()
        .filter(|piece| matches!(piece.origin, PieceOrigin::Carrier { .. }))
        .collect::<Vec<_>>();
    assert_eq!(pieces.len(), 2);
    assert!(pieces.iter().any(|piece| piece.faces == 0b00_0011));
    assert!(pieces.iter().any(|piece| piece.faces == 0b00_0100));
    assert_eq!(semantic_world(&cube, &events).face_count(), 1);
}

#[test]
fn opposite_shared_uses_keep_independent_original_clocks() {
    let sources = sources(&["MULTILINESTRING((45 0,45 80),(45 80,45 0))"]);
    let events = OriginalEvents::build(&sources).unwrap();
    assert_eq!(events.atoms().atoms().len(), 1);
    assert_eq!(events.atoms().occurrences(events.atoms().atom(0)).len(), 2);
    let cube = OriginalCube::from_original(&events, &mut Unmetered).unwrap();
    assert_prefix_and_chains(&cube, &events);
    let first = events.locations(0).next().unwrap();
    let reversed = events.locations(1).last().unwrap();
    assert_eq!(first.event(), reversed.event());
    assert_eq!(first.endpoint_clock(), Some(0.0));
    assert_eq!(reversed.endpoint_clock(), Some(1.0));
    assert_eq!(semantic_world(&cube, &events).span_atoms().len(), 1);
    let mut recovered_cuts = 0;
    for (id, node) in cube.nodes.iter().enumerate() {
        match cube.cut_recipe(id as u32, &events).unwrap() {
            OriginalCutRecipe::Semantic(event) => {
                assert!(
                    events
                        .predicates()
                        .same_direction(node.direction, events.direction(event),)
                        .unwrap()
                );
            },
            OriginalCutRecipe::Constant(direction) => {
                assert!(
                    events
                        .predicates()
                        .same_direction(node.direction, Direction::Native(direction),)
                        .unwrap()
                );
            },
            OriginalCutRecipe::FixedPlane {
                source,
                plane,
                negative,
            } => {
                recovered_cuts += 1;
                let support = sources.edges().nth(source).unwrap().map(|point| {
                    events
                        .predicates()
                        .original(sources.spherical_frame(), point)
                        .unwrap()
                });
                let restored = events
                    .predicates()
                    .fixed_plane_cut([&support[0], &support[1]], plane, negative)
                    .unwrap()
                    .unwrap();
                assert!(
                    events
                        .predicates()
                        .same_direction(node.direction, restored)
                        .unwrap(),
                    "retained recipe must recover the exact chosen support and branch"
                );
            },
        }
    }
    assert_eq!(
        recovered_cuts, 1,
        "the shared carrier has one true corner cut"
    );
}

#[test]
fn a_true_source_crossing_at_a_corner_keeps_its_semantic_fan() {
    let sources = sources(&["MULTILINESTRING((45 0,45 80),(0 45,90 0))"]);
    let events = OriginalEvents::build(&sources).unwrap();
    let cube = OriginalCube::from_original(&events, &mut Unmetered).unwrap();
    assert_prefix_and_chains(&cube, &events);
    let corners = cube
        .nodes
        .iter()
        .enumerate()
        .filter_map(|(id, node)| {
            events
                .predicates()
                .same_direction(node.direction, Direction::Native([1.0; 3]))
                .unwrap()
                .then_some(id as u32)
        })
        .collect::<Vec<_>>();
    assert_eq!(corners.len(), 1);
    let corner = corners[0];
    assert!(matches!(cube.cut_node(corner).origin, CutOrigin::Semantic(node) if node == corner));
    assert_eq!(events.words()[0].visits()[1], corner);
    assert_eq!(events.words()[1].visits()[1], corner);
    let world = semantic_world(&cube, &events);
    assert_eq!(world.incident_darts(corner).len(), 4);
    assert_eq!(world.face_count(), 1);
}

#[rstest::rstest]
#[case::generated("LINESTRING(37 70,217 80)", 1.0, Some(false))]
#[case::south_reversed("LINESTRING(217 -80,37 -70)", -1.0, Some(false))]
#[case::authored(
    "GEOMETRYCOLLECTION(LINESTRING(37 70,217 80),POINT(0 90))",
    1.0,
    Some(true)
)]
#[case::near_meridian("LINESTRING(37 70,217.00000000000003 80)", 1.0, None)]
fn strict_poles_use_original_support_and_preserve_authored_roles(
    #[case] wkt: &str,
    #[case] pole_sign: f64,
    #[case] semantic_pole: Option<bool>,
) {
    let sources = sources(&[wkt]);
    let events = OriginalEvents::build(&sources).unwrap();
    let cube = OriginalCube::from_original(&events, &mut Unmetered).unwrap();
    assert_prefix_and_chains(&cube, &events);
    let poles = cube
        .nodes
        .iter()
        .filter(|node| {
            events
                .predicates()
                .same_direction(node.direction, Direction::Native([0.0, 0.0, pole_sign]))
                .unwrap()
        })
        .collect::<Vec<_>>();
    if let Some(authored) = semantic_pole {
        assert_eq!(poles.len(), 1);
        assert_eq!(matches!(poles[0].origin, CutOrigin::Semantic(_)), authored);
    } else {
        assert!(poles.is_empty(), "near-meridians cannot acquire a pole");
    }
    assert_eq!(semantic_world(&cube, &events).face_count(), 1);
}

#[test]
fn constant_occurrences_retain_equal_stations_and_an_isolated_host() {
    let sources = sources(&["GEOMETRYCOLLECTION(LINESTRING(12 34,12 34),POINT(12 34))"]);
    let events = OriginalEvents::build(&sources).unwrap();
    let cube = OriginalCube::from_original(&events, &mut Unmetered).unwrap();
    assert_prefix_and_chains(&cube, &events);
    let world = semantic_world(&cube, &events);
    assert!(world.darts().is_empty());
    assert_eq!(world.point_hosts.len(), 1);
    assert_eq!(world.face_count(), 1);
}

#[rstest::rstest]
#[case::even("POLYGON((0 0,80 0,0 80,0 0))", false)]
#[case::odd("POLYGON((80 0,0 0,0 80,80 0))", true)]
#[case::constant_prefix("POLYGON((80 0,80 0,0 0,0 80,80 0))", true)]
fn first_directed_ring_occurrence_resolves_to_its_semantic_world_dart(
    #[case] wkt: &str,
    #[case] reverse: bool,
) {
    let sources = sources(&[wkt]);
    let events = OriginalEvents::build(&sources).unwrap();
    let cube = OriginalCube::from_original(&events, &mut Unmetered).unwrap();
    assert_prefix_and_chains(&cube, &events);
    let world = semantic_world(&cube, &events);
    assert_eq!(world.face_count(), 2);
    let directed = events
        .occurrences()
        .iter()
        .find(|occurrence| occurrence.endpoints[0] != occurrence.endpoints[1])
        .unwrap()
        .endpoints;
    let mut canonical = directed;
    canonical.sort_unstable();
    let atom = events
        .atoms()
        .atoms()
        .iter()
        .position(|atom| matches!(atom.geometry, AtomGeometry::Span(ends) if ends == canonical))
        .unwrap() as u32;
    let span = world.span_atoms().binary_search(&atom).unwrap();
    assert_eq!(directed[0] > directed[1], reverse);
    let dart = forward_dart(span) ^ u32::from(reverse);
    assert!(world.incident_darts(directed[0]).contains(&dart));
    assert!(world.incident_darts(directed[1]).contains(&(dart ^ 1)));
}

#[test]
fn empty_original_drawing_has_only_transparent_cube_incidence() {
    let sources = sources(&[]);
    let events = OriginalEvents::build(&sources).unwrap();
    let cube = OriginalCube::from_original(&events, &mut Unmetered).unwrap();
    assert_eq!(cube.nodes.len(), 8);
    assert!(
        cube.nodes
            .iter()
            .all(|node| matches!(node.origin, CutOrigin::Corner))
    );
    let world = semantic_world(&cube, &events);
    assert_eq!(world.face_count(), 1);
    assert!(world.darts().is_empty());
    assert!(world.point_hosts.is_empty());
}

#[rstest::rstest]
#[case::seam("POLYGON((30 -10,60 -10,60 10,30 10,30 -10))", "POINT(45 0)", [1, 0], 2)]
#[case::seam_reversed("POLYGON((30 -10,30 10,60 10,60 -10,30 -10))", "POINT(45 0)", [0, 1], 2)]
#[case::pole("POLYGON((0 80,120 80,240 80,0 80))", "POINT(37 90)", [1, 0], 0)]
#[case::pole_reversed("POLYGON((0 80,240 80,120 80,0 80))", "POINT(37 90)", [0, 1], 0)]
fn original_departure_normalizes_sewn_hosts(
    #[case] ring: &str,
    #[case] inside: &str,
    #[case] expected: [i64; 2],
    #[case] seam_cuts: usize,
) {
    use crate::geometry::topology::spherical::graph::original::events::EventOrigin;
    use crate::geometry::topology::spherical::windings::original_ring_windings;

    let sources = sources(&[ring, inside, "POINT(0 0)"]);
    let atlas = Box::new(OriginalAtlas::build(&sources, &mut Unmetered).unwrap());
    let events = atlas.events();
    let world = &atlas.semantic;
    assert_eq!(world.face_count(), 2);
    assert_eq!(atlas.charts.len(), 6);
    for (chart, cells) in atlas.charts.iter().enumerate() {
        let [start, end] = atlas.face(chart).seed;
        assert!(cells.world_nodes.contains(&start));
        assert!(cells.world_nodes.contains(&end));
    }
    assert!(atlas.world.span_atoms().iter().all(|&atom| matches!(
        atlas.atoms.atom(atom as usize).geometry,
        AtomGeometry::Span(_)
    )));
    assert_eq!(atlas.face_parents.len(), atlas.world.face_count());
    assert_eq!(atlas.ancestry.face_charts.len(), atlas.world.face_count());
    for (span, pieces) in atlas.ancestry.semantic_pieces.iter().enumerate() {
        assert!(!pieces.is_empty());
        let atom = world.span_atom_id(span) as usize;
        let AtomGeometry::Span(ends) = events.atoms().atom(atom).geometry else {
            unreachable!("semantic span");
        };
        let carrier = ends.map(|node| events.direction(node));
        for &piece in pieces {
            let (parent, ends) = atlas
                .carrier_piece(atlas.world.span_atom_id(piece))
                .unwrap();
            assert_eq!(parent, span);
            let [first, last] = ends.map(|node| atlas.direction(node));
            assert_eq!(
                events
                    .predicates()
                    .compare_carrier_positions(carrier, first, last)
                    .unwrap(),
                Ordering::Less,
            );
        }
    }
    let mut cuts = 0_usize;
    for (node, cut) in atlas.subdivision.nodes.iter().enumerate() {
        if let OriginalCutRecipe::FixedPlane { plane, .. } = &cut.direction {
            assert_eq!(
                events
                    .predicates()
                    .dot(atlas.direction(node as u32), Direction::Native(*plane))
                    .unwrap(),
                ExactSign::Zero,
            );
            cuts = cuts.wrapping_add(1);
        }
    }
    assert_eq!(cuts, seam_cuts);
    let winding = original_ring_windings(&sources, events, world).unwrap();
    let values = [0, 1].map(|source| {
        let host = world
            .point_hosts
            .iter()
            .find(|host| {
                events
                    .event_at_id(host.node)
                    .origins()
                    .contains(&EventOrigin::Point { source })
            })
            .expect("each disjoint point has an open face host");
        assert!(
            events
                .predicates()
                .same_direction(atlas.direction(host.node), events.direction(host.node))
                .unwrap()
        );
        winding.value(0, host.face)
    });
    assert_eq!(values, expected);
    let frame = sources.spherical_frame();
    let directions = [inside, "POINT(0 0)"].map(|wkt| {
        let Shape::Point(point) = crate::io::parse_wkt(wkt).unwrap() else {
            unreachable!("point probe");
        };
        events.predicates().original(frame, point).unwrap()
    });
    let faces = atlas
        .computational_face_germs(&directions.each_ref().map(Direction::Original))
        .unwrap();
    assert_eq!(
        [
            winding.value(0, atlas.semantic_face(faces[0])),
            winding.value(0, atlas.semantic_face(faces[1])),
        ],
        expected,
    );
}

#[rstest::rstest]
#[case::left(SurfaceSide::Left)]
#[case::right(SurfaceSide::Right)]
fn cancelled_ring_departure_does_not_fill_the_sewn_world(#[case] side: SurfaceSide) {
    use crate::geometry::sources::SourcePathKind;
    use crate::geometry::topology::spherical::graph::original::ring_departure;
    use crate::geometry::topology::spherical::support::area::{
        PolygonSweep, RingRule, WindingGauge,
    };
    use crate::geometry::topology::spherical::windings::original_ring_windings;

    let mut sources = sources(&[
        "POLYGON((0 0,10 0,-10 0,0 0))",
        "POLYGON((30 -10,60 -10,60 10,30 10,30 -10))",
    ]);
    let SourcePathKind::Ring { interior, .. } = &mut sources.paths[0].kind else {
        unreachable!("first source is a polygon ring");
    };
    *interior = Some(side);
    let atlas = OriginalAtlas::build(&sources, &mut Unmetered).unwrap();
    let events = atlas.events();
    assert_eq!(
        ring_departure(events, &sources.paths[0], SurfaceSide::Left)
            .unwrap()
            .unwrap()
            .1,
        1
    );
    let winding = original_ring_windings(&sources, events, &atlas.semantic).unwrap();
    assert_eq!(winding.faces().len(), 2);
    assert!(
        winding
            .faces()
            .iter()
            .all(|&face| winding.value(0, face) == 0)
    );
    assert!(winding.nonzero_faces(0).next().is_none());
    assert_ne!(winding.value(1, 0), winding.value(1, 1));
    let retraces = winding
        .columns()
        .map(|changes| changes.len() == 1)
        .collect::<Vec<_>>();
    let rules = RingRule::collect(&sources, &retraces, false, WindingGauge::SelectedSide(None));
    let mut sweep = PolygonSweep::new(&sources, &winding, &rules);
    assert!(!sweep.occupied(0));
    let first_live = sweep.occupied(1);
    let changes = winding.events();
    sweep.advance(&sources, &rules, &changes);
    assert!(!sweep.occupied(0));
    assert_ne!(sweep.occupied(1), first_live);
}

#[test]
fn original_query_resolves_source_incidence_before_cube_germs() {
    let sources = sources(&["LINESTRING(30 0,60 0)", "POINT(37 90)"]);
    let atlas = OriginalAtlas::build(&sources, &mut Unmetered).unwrap();
    let events = atlas.events();
    let directions = [(45.0, 0.0), (45.0, 1e-15), (-120.0, 90.0)].map(|(x, y)| {
        events
            .predicates()
            .original(sources.spherical_frame(), Point::new_raw_xy(x, y))
            .unwrap()
    });
    let mut query = atlas.query();
    let directions = directions.each_ref().map(Direction::Original);
    let hits = query.locate(&directions).unwrap();
    assert_eq!(query.locate(&directions).unwrap(), hits);
    assert_eq!(hits, [
        OriginalCell::Span(0),
        OriginalCell::Face(0),
        OriginalCell::Node(events.input_ends(1)[0]),
    ]);
}
