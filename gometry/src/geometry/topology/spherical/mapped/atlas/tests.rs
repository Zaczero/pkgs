//! Literal admission controls on the shared exact computational subdivision.

use super::*;
use crate::geometry::embedding_completion::areal::ProofSpan;
use crate::work::Unmetered;

#[test]
fn identity_feedback_retains_supplied_stable_vertex_ids() {
    let ports = [
        MappedPort {
            point: Point::new_raw_xy(10.0, 20.0),
            node: 0,
        },
        MappedPort {
            point: Point::new_raw_xy(10.0, 20.0),
            node: 1,
        },
    ];
    let MappedAttempt::Refine(requests) = CubeAtlas::build(
        GeographicFrame::crs84(),
        &ports,
        &[Some(91), Some(7)],
        &[],
        &[],
        None,
        &mut Unmetered,
    )
    .unwrap() else {
        panic!("independent supplied identities cannot silently coalesce");
    };
    let vertices = requests
        .iter()
        .filter_map(|request| match request {
            MappedSampleRequest::Vertex(vertex) => Some(*vertex),
            MappedSampleRequest::Curve { .. } => None,
        })
        .collect::<Vec<_>>();
    assert_eq!(vertices, [91, 7]);
}

#[test]
fn excluded_pole_refines_a_chord_whose_endpoints_avoid_the_pole() {
    let ports = [
        MappedPort {
            point: Point::new_raw_xy(0.0, -80.0),
            node: 0,
        },
        MappedPort {
            point: Point::new_raw_xy(180.0, -80.0),
            node: 1,
        },
    ];
    let vertices = [Some(0), Some(1)];
    let edges = [MappedEdge {
        ports: [0, 1],
        role: ProofSpan::Line(0),
        source_faces: [0; 2],
    }];
    assert!(matches!(
        CubeAtlas::build(
            GeographicFrame::crs84(),
            &ports,
            &vertices,
            &edges,
            &[],
            None,
            &mut Unmetered
        )
        .unwrap(),
        MappedAttempt::Admitted(_),
    ));
    let MappedAttempt::Refine(requests) = CubeAtlas::build(
        GeographicFrame::crs84(),
        &ports,
        &vertices,
        &edges,
        &[GeodeticPole::South],
        None,
        &mut Unmetered,
    )
    .unwrap() else {
        panic!("the literal arc reaches the analytically excluded pole")
    };
    assert!(requests.iter().any(|request| matches!(
        request, MappedSampleRequest::Curve { edge: 0, near } if matches!(near.y, -90.0)
    )));
}

#[test]
fn normal_contacts_require_the_callers_declared_center_node() {
    let ports = [
        Point::new_raw_xy(-10.0, 0.0),
        Point::new_raw_xy(10.0, 0.0),
        Point::new_raw_xy(0.0, -10.0),
        Point::new_raw_xy(0.0, 10.0),
        Point::new_raw_xy(0.0, 0.0),
    ]
    .into_iter()
    .enumerate()
    .map(|(node, point)| MappedPort {
        point,
        node: node as u32,
    })
    .collect::<Vec<_>>();
    let edge = |ports, tag| MappedEdge {
        ports,
        role: ProofSpan::Line(tag),
        source_faces: [0; 2],
    };
    let MappedAttempt::Refine(requests) = CubeAtlas::build(
        GeographicFrame::crs84(),
        &ports[..4],
        &[Some(0), Some(1), Some(2), Some(3)],
        &[edge([0, 1], 0), edge([2, 3], 2)],
        &[],
        None,
        &mut Unmetered,
    )
    .unwrap() else {
        panic!("a new crossing must not become a declared node")
    };
    assert!(!requests.is_empty());
    assert!(matches!(
        CubeAtlas::build(
            GeographicFrame::crs84(),
            &ports,
            &[Some(0), Some(1), Some(2), Some(3), Some(4)],
            &[
                edge([0, 4], 0),
                edge([4, 1], 2),
                edge([2, 4], 4),
                edge([4, 3], 6)
            ],
            &[],
            None,
            &mut Unmetered,
        )
        .unwrap(),
        MappedAttempt::Admitted(_)
    ));
}

#[test]
fn cube_cut_is_homogeneous_and_does_not_reencode_input_endpoints() {
    let ports = [
        MappedPort {
            point: Point::new_raw_xy(0.0, 0.0),
            node: 0,
        },
        MappedPort {
            point: Point::new_raw_xy(90.0, 0.0),
            node: 1,
        },
    ];
    let MappedAttempt::Admitted(atlas) = CubeAtlas::build(
        GeographicFrame::crs84(),
        &ports,
        &[Some(0), Some(1)],
        &[MappedEdge {
            ports: [0, 1],
            role: ProofSpan::Line(0),
            source_faces: [0; 2],
        }],
        &[],
        None,
        &mut Unmetered,
    )
    .unwrap() else {
        panic!("the minor arc has no new source contact")
    };
    let pieces = atlas
        .geometry
        .pieces
        .iter()
        .filter(|piece| matches!(piece.origin, PieceOrigin::Carrier { atom: 0, .. }))
        .collect::<Vec<_>>();
    let cut = pieces
        .iter()
        .flat_map(|piece| piece.ends)
        .find(|&node| {
            let direction = &atlas.geometry.nodes[node as usize].direction;
            direction[0] == direction[1] && direction[0].sign() == ExactSign::Positive
        })
        .expect("the source carrier retains its actual X=Y wall contact");
    let direction = &atlas.geometry.nodes[cut as usize].direction;
    assert_eq!(direction[0], direction[1]);
    assert_eq!(direction[0].sign(), ExactSign::Positive);
    assert!(direction[2].is_zero());
    assert_eq!(atlas.geometry.nodes[0].direction, [
        ExactDyadic::from_i64(1),
        ExactDyadic::zero(),
        ExactDyadic::zero(),
    ]);
    assert_eq!(atlas.geometry.nodes[1].direction, [
        ExactDyadic::zero(),
        ExactDyadic::from_i64(1),
        ExactDyadic::zero(),
    ]);
}

#[rstest::rstest]
#[case::foreign_carrier(true)]
#[case::foreign_point(false)]
fn a_computational_wall_cut_cannot_grant_undeclared_literal_incidence(
    #[case] foreign_carrier: bool,
) {
    let mut points = vec![(40.0, 0.0), (50.0, 0.0)];
    if foreign_carrier {
        points.extend([(45.0, -5.0), (45.0, 5.0)]);
    } else {
        points.push((45.0, 0.0));
    }
    let mut ports = points
        .into_iter()
        .enumerate()
        .map(|(node, (x, y))| MappedPort {
            point: Point::new_raw_xy(x, y),
            node: node as u32,
        })
        .collect::<Vec<_>>();
    let edge = |ends, tag| MappedEdge {
        ports: ends,
        role: ProofSpan::Line(tag),
        source_faces: [0; 2],
    };
    let mut edges = vec![edge([0, 1], 0)];
    if foreign_carrier {
        edges.push(edge([2, 3], 2));
    }
    let vertices = (0..ports.len())
        .map(|node| Some(node as u32))
        .collect::<Vec<_>>();
    assert!(
        matches!(
            CubeAtlas::build(
                GeographicFrame::crs84(),
                &ports,
                &vertices,
                &edges,
                &[],
                None,
                &mut Unmetered,
            )
            .unwrap(),
            MappedAttempt::Refine(_)
        ),
        "the X=Y wall must not merge supplied occurrences before their admission"
    );
    let center = if foreign_carrier {
        let node = ports.len() as u32;
        ports.push(MappedPort {
            point: Point::new_raw_xy(45.0, 0.0),
            node,
        });
        node
    } else {
        2
    };
    let mut edges = vec![edge([0, center], 0), edge([center, 1], 2)];
    if foreign_carrier {
        edges.extend([edge([2, center], 4), edge([center, 3], 6)]);
    }
    let vertices = (0..ports.len())
        .map(|node| Some(node as u32))
        .collect::<Vec<_>>();
    assert!(
        matches!(
            CubeAtlas::build(
                GeographicFrame::crs84(),
                &ports,
                &vertices,
                &edges,
                &[],
                None,
                &mut Unmetered,
            )
            .unwrap(),
            MappedAttempt::Admitted(_)
        ),
        "an actually declared common endpoint remains admissible at the same wall"
    );
}
