//! Chart contraction at a genuine crossing of a periodic cap and bounded regions.

use super::*;
use crate::geometry::relate::Loc;
use crate::geometry::{ChartMetric as _, Point, Strictness};

fn fixture() -> ChartGridFixture {
    ChartGridFixture::new("Chart contraction with a transverse polygon incidence")
}

fn crossing_rows(reverse: bool) -> (Shape, Vec<Shape>) {
    let cap = parse(if reverse {
        "POLYGON ZM((0 74 10 100,-90 74 10 100,-180 74 10 100,90 74 10 100,0 74 10 100))"
    } else {
        "POLYGON ZM((0 74 10 100,90 74 10 100,180 74 10 100,-90 74 10 100,0 74 10 100))"
    });
    let bounded = parse(if reverse {
        "POLYGON ZM((31 72 40 100,31.9375 75.75 100 100,31.96875 75.875 60 100,32 76 20 100,37 76 40 100,37 72 40 100,31 72 40 100))"
    } else {
        "POLYGON ZM((31 72 40 100,37 72 40 100,37 76 40 100,32 76 20 100,31.96875 75.875 60 100,31.9375 75.75 100 100,31 72 40 100))"
    });
    let rows = if reverse {
        vec![bounded, cap.clone()]
    } else {
        vec![cap.clone(), bounded]
    };
    let crossing = parse(if reverse {
        "POLYGON ZM((30 77.84375 50 100,35 78 80 100,33 74.84375 130 100,30 77.84375 50 100))"
    } else {
        "POLYGON ZM((30 77.84375 50 100,33 74.84375 130 100,35 78 80 100,30 77.84375 50 100))"
    });
    let mut rows = rows;
    rows.push(crossing);
    (cap, rows)
}

/// The two exact source crossings are fractions of authored Chart edges, not snapped edges.
fn source_fraction(grid: &ChartGridFixture, [a, b]: [(f64, f64); 2], t: f64) -> f64 {
    let edge = crate::crs::ChartEdge::new(
        Point::new_raw_xy(a.0, a.1),
        Point::new_raw_xy(b.0, b.1),
        grid.frame(),
    )
    .unwrap();
    grid.metric
        .chart_edge_interval_length(&edge, 0., t)
        .unwrap()
        / grid
            .metric
            .chart_edge_interval_length(&edge, 0., 1.)
            .unwrap()
}

fn left_crossing_fraction(grid: &ChartGridFixture) -> f64 {
    source_fraction(grid, [(30., 77.84375), (33., 74.84375)], 21. / 32.)
}

fn ordinary(grid: &ChartGridFixture, parts: &[Shape]) -> Shape {
    overlay_all_with_metric(
        parts,
        grid.domain(),
        OverlayOp::Intersection,
        Strictness::Strict,
        &|| Ok(&grid.metric),
    )
    .unwrap()
}

#[rstest::rstest]
#[case::authored(false)]
#[case::reversed(true)]
fn contracted_area_and_original_crossings_reenter(#[case] reverse: bool) {
    let grid = fixture();
    let frame = grid.frame();
    let (_, rows) = crossing_rows(reverse);
    let result = grid.select(rows.clone(), OverlayOp::Intersection);
    let Shape::Polygon(polygon) = &result else {
        panic!("expected the occupied triangle");
    };
    let mut points = polygon
        .shell()
        .unwrap()
        .coords()
        .points()
        .skip(1)
        .map(|p| (p.x, p.y))
        .collect::<Vec<_>>();
    points.sort_unstable_by(|a, b| a.0.total_cmp(&b.0).then(a.1.total_cmp(&b.1)));
    // A base of 2 and height of 1 give area 1.
    assert_eq!(points, [(32., 76.), (33., 75.), (34., 76.)]);
    let l = left_crossing_fraction(&grid);
    let r = source_fraction(&grid, [(33., 74.84375), (35., 78.)], 37. / 101.);
    let top = source_fraction(&grid, [(32., 76.), (37., 76.)], 35. / 101.);
    for (x, z) in [
        (32., (100. + 60. + 20. + 50. + 80. * l) / 4.),
        (34., (20. + 20. * top + 130. - 50. * r) / 2.),
    ] {
        let probe = parse(&format!("POINT({x} 76)"));
        let Shape::Point(out) = grid.select(vec![result.clone(), probe], OverlayOp::Intersection)
        else {
            panic!("expected an original crossing")
        };
        assert_eq!((out.x, out.y, out.m()), (x, 76., Some(100.)));
        assert!((out.z().unwrap() - z).abs() < 1e-9);
    }
    let union = grid.select(rows, OverlayOp::Union);
    let probe = parse("POINT(33 73)");
    assert!(
        !grid
            .select(vec![union, probe], OverlayOp::Intersection)
            .is_empty()
    );
    let result_at = exact_area_locator(frame, &result);
    assert_eq!(result_at(Point::new_raw_xy(32., 76.)), Loc::Boundary);
    assert_eq!(result_at(Point::new_raw_xy(33., 75.5)), Loc::Interior);
}

#[rstest::rstest]
#[case::authored(false)]
#[case::reversed(true)]
fn exterior_scalar_forced_to_the_crossing(#[case] reverse: bool) {
    let grid = fixture();
    let frame = grid.frame();
    let (_, rows) = crossing_rows(reverse);
    let l = left_crossing_fraction(&grid);
    let exterior_point = parse("POINT ZM(31.96 75.875 201 100)");
    let mut exterior = rows.clone();
    exterior.push(exterior_point.clone());
    assert!(ordinary(&grid, &exterior).is_empty());
    let hit = grid.select(exterior.clone(), OverlayOp::Intersection);
    let Shape::Point(p) = hit else {
        panic!("expected unavoidable contact: {hit:?}")
    };
    assert_eq!((p.x, p.y, p.m()), (32., 76., Some(100.)));
    let exterior_z = (100. + 60. + 20. + 50. + 80. * l + 201.) / 5.;
    assert!(
        (p.z().unwrap() - exterior_z).abs() < 1e-9,
        "{p:?}, expected {exterior_z}"
    );
    assert_eq!(ordinary(&grid, &[hit.clone(), parse("POINT(32 76)")]), hit);
    let union = grid.select(exterior, OverlayOp::Union);
    assert_eq!(
        exact_area_locator(frame, &union)(Point::new_raw_xy(32., 76.)),
        Loc::Interior
    );
    let mut difference = vec![exterior_point];
    difference.extend(rows);
    assert!(grid.select(difference, OverlayOp::Difference).is_empty());
}

#[rstest::rstest]
#[case::authored(false)]
#[case::reversed(true)]
fn detached_and_occupied_scalars_have_distinct_incidence(#[case] reverse: bool) {
    let grid = fixture();
    let frame = grid.frame();
    let (cap, mut rows) = crossing_rows(reverse);
    let l = left_crossing_fraction(&grid);
    let scalar = parse("POINT ZM(31.98 75.875 200 100)");
    for region in &rows {
        let region_at = exact_area_locator(frame, region);
        assert_eq!(region_at(Point::new_raw_xy(31.98, 75.875)), Loc::Interior);
        if region != &cap {
            assert_eq!(region_at(Point::new_raw_xy(31.96, 75.875)), Loc::Exterior);
            assert_eq!(
                region_at(Point::new_raw_xy(31.96875, 75.875)),
                Loc::Boundary
            );
        }
    }
    let mut detached = rows.clone();
    let neighbor = parse("POINT ZM(31.49 75.875 202 100)");
    detached.push(neighbor);
    assert!(ordinary(&grid, &detached).is_empty());
    assert!(grid.select(detached, OverlayOp::Intersection).is_empty());
    rows.push(scalar.clone());
    assert_eq!(ordinary(&grid, &rows), scalar);
    let selected = grid.select(rows, OverlayOp::Intersection);
    let Shape::Point(point) = selected else {
        panic!("expected an occupied station")
    };
    assert_eq!((point.x, point.y, point.m()), (32., 76., Some(100.)));
    let z = (100. + 60. + 20. + 50. + 80. * l + 200.) / 5.;
    assert!(
        (point.z().unwrap() - z).abs() < 1e-9,
        "{point:?}, expected {z}"
    );
    assert_eq!(
        ordinary(&grid, &[selected.clone(), parse("POINT(32 76)")]),
        selected
    );
}
