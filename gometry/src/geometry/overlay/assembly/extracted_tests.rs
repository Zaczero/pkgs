use super::super::test_support::{chain_coords, chains_coordinate_bits};
use crate::geometry::overlay::{Strictness, merge_chains};
use crate::geometry::{CoordSeq, CoordinateAxes, GeometryErrorKind, MOrdinate, Point, ZOrdinate};

#[test]
fn merge_chains_discards_empty_and_xy_coincident_sequences() {
    let no_edges: [CoordSeq; 0] = [];
    assert!(merge_chains(&no_edges).unwrap().is_empty());

    let one_point = CoordSeq::try_from_points(&[Point::new_raw_xy(2.0, 3.0)]).unwrap();
    let coincident_xy = CoordSeq::try_from_points(&[
        Point::new_axes(7.0, 9.0, ZOrdinate(Some(1.0)), MOrdinate(Some(11.0))).unwrap(),
        Point::new_axes(7.0, 9.0, ZOrdinate(Some(2.0)), MOrdinate(Some(22.0))).unwrap(),
    ])
    .unwrap();
    let edges = [
        CoordSeq::empty(CoordinateAxes::XY),
        one_point,
        coincident_xy,
    ];
    assert!(merge_chains(&edges).unwrap().is_empty());
}

#[test]
fn merge_chains_keeps_a_late_single_noncoincident_closed_edge() {
    let ignored = chain_coords(&[(7.0, 9.0), (7.0, 9.0)]);
    let closed = chain_coords(&[(0.0, 0.0), (1.0, 0.0), (0.0, 0.0)]);
    let edges = [CoordSeq::empty(CoordinateAxes::XY), ignored, closed];

    let chains = merge_chains(&edges).unwrap();

    assert_eq!(chains_coordinate_bits(&chains), [vec![
        (0.0_f64.to_bits(), 0.0_f64.to_bits(), None, None),
        (1.0_f64.to_bits(), 0.0_f64.to_bits(), None, None),
        (0.0_f64.to_bits(), 0.0_f64.to_bits(), None, None),
    ]]);
}

#[test]
fn merge_chains_preserves_reversed_path_after_filtered_input_ordinals() {
    let edges = [
        chain_coords(&[(9.0, 9.0), (9.0, 9.0)]),
        chain_coords(&[(2.0, 0.0), (1.0, 0.0)]),
        chain_coords(&[(8.0, 8.0), (8.0, 8.0)]),
        chain_coords(&[(0.0, 0.0), (1.0, 0.0)]),
    ];

    let chains = merge_chains(&edges).unwrap();

    assert_eq!(chains_coordinate_bits(&chains), [vec![
        (2.0_f64.to_bits(), 0.0_f64.to_bits(), None, None),
        (1.0_f64.to_bits(), 0.0_f64.to_bits(), None, None),
        (0.0_f64.to_bits(), 0.0_f64.to_bits(), None, None),
    ]]);
}

#[test]
fn merge_chains_turns_parallel_duplicate_edges_into_one_cycle() {
    let edge = chain_coords(&[(0.0, 0.0), (1.0, 0.0)]);
    let edges = [edge.clone(), edge];

    let chains = merge_chains(&edges).unwrap();

    assert_eq!(chains_coordinate_bits(&chains), [vec![
        (0.0_f64.to_bits(), 0.0_f64.to_bits(), None, None),
        (1.0_f64.to_bits(), 0.0_f64.to_bits(), None, None),
        (0.0_f64.to_bits(), 0.0_f64.to_bits(), None, None),
    ]]);
}

#[test]
fn merge_chains_emits_open_paths_before_lower_seed_cycles() {
    let edges = [
        chain_coords(&[(10.0, 0.0), (11.0, 0.0)]),
        chain_coords(&[(11.0, 0.0), (10.0, 1.0)]),
        chain_coords(&[(10.0, 1.0), (10.0, 0.0)]),
        chain_coords(&[(2.0, 0.0), (1.0, 0.0)]),
        chain_coords(&[(0.0, 0.0), (1.0, 0.0)]),
    ];

    let chains = merge_chains(&edges).unwrap();

    assert_eq!(chains_coordinate_bits(&chains), [
        vec![
            (2.0_f64.to_bits(), 0.0_f64.to_bits(), None, None),
            (1.0_f64.to_bits(), 0.0_f64.to_bits(), None, None),
            (0.0_f64.to_bits(), 0.0_f64.to_bits(), None, None),
        ],
        vec![
            (10.0_f64.to_bits(), 0.0_f64.to_bits(), None, None),
            (11.0_f64.to_bits(), 0.0_f64.to_bits(), None, None),
            (10.0_f64.to_bits(), 1.0_f64.to_bits(), None, None),
            (10.0_f64.to_bits(), 0.0_f64.to_bits(), None, None),
        ],
    ]);
}

#[test]
fn merge_chains_splits_each_arm_at_a_degree_three_junction() {
    let edges = [
        chain_coords(&[(0.0, 0.0), (1.0, 0.0)]),
        chain_coords(&[(1.0, 0.0), (2.0, 0.0)]),
        chain_coords(&[(1.0, 0.0), (1.0, 1.0)]),
    ];

    let chains = merge_chains(&edges).unwrap();

    assert_eq!(chains_coordinate_bits(&chains), [
        vec![
            (0.0_f64.to_bits(), 0.0_f64.to_bits(), None, None),
            (1.0_f64.to_bits(), 0.0_f64.to_bits(), None, None),
        ],
        vec![
            (1.0_f64.to_bits(), 0.0_f64.to_bits(), None, None),
            (2.0_f64.to_bits(), 0.0_f64.to_bits(), None, None),
        ],
        vec![
            (1.0_f64.to_bits(), 0.0_f64.to_bits(), None, None),
            (1.0_f64.to_bits(), 1.0_f64.to_bits(), None, None),
        ],
    ]);
}

#[test]
fn merge_chains_preserves_xyz_m_bits_and_signed_zero_at_reversed_joins() {
    let point = |x_coordinate, y_coordinate, elevation, measure| {
        Point::new_axes(
            x_coordinate,
            y_coordinate,
            ZOrdinate(Some(elevation)),
            MOrdinate(Some(measure)),
        )
        .unwrap()
    };
    let first = CoordSeq::try_from_points(&[
        point(2.0, -0.0, 22.0, 202.0),
        point(1.5, -0.0, 15.0, 150.0),
        point(1.0, -0.0, 11.0, 101.0),
    ])
    .unwrap();
    let second =
        CoordSeq::try_from_points(&[point(0.0, -0.0, 0.0, 0.0), point(1.0, 0.0, 11.0, 101.0)])
            .unwrap();

    let chains = merge_chains(&[first, second]).unwrap();

    assert_eq!(chains_coordinate_bits(&chains), [vec![
        (
            2.0_f64.to_bits(),
            (-0.0_f64).to_bits(),
            Some(22.0_f64.to_bits()),
            Some(202.0_f64.to_bits()),
        ),
        (
            1.5_f64.to_bits(),
            (-0.0_f64).to_bits(),
            Some(15.0_f64.to_bits()),
            Some(150.0_f64.to_bits()),
        ),
        (
            1.0_f64.to_bits(),
            (-0.0_f64).to_bits(),
            Some(11.0_f64.to_bits()),
            Some(101.0_f64.to_bits()),
        ),
        (
            0.0_f64.to_bits(),
            (-0.0_f64).to_bits(),
            Some(0.0_f64.to_bits()),
            Some(0.0_f64.to_bits()),
        ),
    ]]);
}

#[test]
fn merge_chains_preserves_coordinate_axis_mismatch_error() {
    let xy = chain_coords(&[(0.0, 0.0), (1.0, 0.0)]);
    let xyz = CoordSeq::try_from_points(&[
        Point::new_axes(1.0, 0.0, ZOrdinate(Some(3.0)), MOrdinate(None)).unwrap(),
        Point::new_axes(2.0, 0.0, ZOrdinate(Some(4.0)), MOrdinate(None)).unwrap(),
    ])
    .unwrap();

    let error = merge_chains(&[xy, xyz]).unwrap_err();

    assert!(matches!(
        error.kind(),
        crate::error::ErrorKind::Geometry(GeometryErrorKind::CoordinateAxesMismatch { .. })
    ));
}

#[test]
fn overlay_output_rings_preserve_selected_support() {
    let shape = |wkt: &str| crate::io::parse_wkt(wkt).unwrap();
    let holed = shape("POLYGON ((0 0, 4 0, 4 4, 0 4, 0 0), (1 1, 2 1, 2 2, 1 2, 1 1))");
    let plain = shape("POLYGON ((0 0, 4 0, 4 4, 0 4, 0 0))");
    let partner = shape("POLYGON ((1 1, 3 1, 3 4, 1 4, 1 1))");
    let strict = Strictness::Strict;
    assert!(
        plain
            .union(&partner, strict)
            .unwrap()
            .equals(&plain)
            .unwrap()
    );
    assert!(
        holed
            .union(&partner, strict)
            .unwrap()
            .equals(&plain)
            .unwrap()
    );
    let expected = shape("POLYGON ((0 0, 4 0, 4 4, 3 4, 3 1, 1 1, 1 4, 0 4, 0 0))");
    assert!(
        holed
            .difference(&partner, strict)
            .unwrap()
            .equals(&expected)
            .unwrap()
    );
}

#[test]
fn spherical_chain_uses_physical_degree_but_keeps_directed_end_records() {
    let frame = crate::geographic::GeographicFrame::crs84();
    let first = chain_coords(&[(170.0, 10.0), (180.0, 20.0)]);
    let reversed = chain_coords(&[(-165.0, 35.0), (-180.0, 20.0)]);
    let edges = [first, reversed];
    let merged = super::merge_spherical_chains(&edges, frame, false).unwrap();
    assert_eq!(merged.len(), 1);
    assert_eq!(merged.first().unwrap().len(), 3);
    assert_eq!(
        super::merge_spherical_chains(&edges, frame, true)
            .unwrap()
            .len(),
        2
    );
    let mut branch = edges.to_vec();
    branch.push(chain_coords(&[(540.0, 20.0), (160.0, 45.0)]));
    assert_eq!(
        super::merge_spherical_chains(&branch, frame, false)
            .unwrap()
            .len(),
        3
    );
}
