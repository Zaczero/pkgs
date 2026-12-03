//! Consecutive shared boundary atoms must repair both hosts without losing the pinned donor clocks.

use super::*;
use crate::geometry::{ChartMetric as _, Point};

const BUDGET: u64 = 4_000_000;

fn fixture() -> ChartGridFixture {
    ChartGridFixture::new("Chart consecutive shared atoms")
}

fn sources(reverse: bool) -> Vec<Shape> {
    let outside = parse("POINT ZM(4.08 71.99 100 900)");
    let inside = parse("POINT ZM(13.52 76.2 130 300)");
    let cap = parse(if reverse {
        "POLYGON ZM((0 70.25 0 100,-90 70.25 30 100,-180 78 20 100,90 78 10 100,18 78 10 100,0 70.25 0 100))"
    } else {
        "POLYGON ZM((0 70.25 0 100,18 78 10 100,90 78 10 100,180 78 20 100,-90 70.25 30 100,0 70.25 0 100))"
    });
    let a = parse(if reverse {
        "LINESTRING ZM(9 74.125 220 100,0 70.25 200 100)"
    } else {
        "LINESTRING ZM(0 70.25 200 100,9 74.125 220 100)"
    });
    let b = parse(if reverse {
        "LINESTRING ZM(18 78 320 100,9 74.125 300 100)"
    } else {
        "LINESTRING ZM(9 74.125 300 100,18 78 320 100)"
    });
    if reverse {
        vec![inside, outside, b, a, cap]
    } else {
        vec![cap, a, b, outside, inside]
    }
}

#[rstest::rstest]
#[case::authored(false)]
#[case::reversed(true)]
fn five_rows_have_no_common_intersection(#[case] reverse: bool) {
    assert!(
        ready(
            fixture()
                .run(sources(reverse), OverlayOp::Intersection, BUDGET)
                .unwrap()
        )
        .is_empty()
    );
}

#[rstest::rstest]
#[case::authored(false)]
#[case::reversed(true)]
fn union_preserves_both_hosts_and_three_station_fields(#[case] reverse: bool) {
    let grid = fixture();
    let inputs = sources(reverse);
    let union = ready(grid.run(inputs.clone(), OverlayOp::Union, BUDGET).unwrap());
    let Shape::GeometryCollection(parts) = &union else {
        panic!("cap and independent exterior point: {union:?}")
    };
    let detached = parse("POINT ZM(4 72 100 900)");
    assert!(parts.contains(&detached));
    let drawn = parts.iter().find_map(as_polygon).unwrap();
    let occupied = parse("POINT(14 76)");
    let outside_site = parse("POINT(4 72)");
    assert_eq!(
        ready(
            grid.run(
                vec![Shape::Polygon(drawn.clone()), occupied.clone()],
                OverlayOp::Intersection,
                BUDGET
            )
            .unwrap()
        ),
        occupied
    );
    assert!(
        ready(
            grid.run(
                vec![Shape::Polygon(drawn.clone()), outside_site],
                OverlayOp::Intersection,
                BUDGET
            )
            .unwrap()
        )
        .is_empty()
    );
    let sample = |[x0, y0]: [f64; 2], [x1, y1]: [f64; 2], x: f64, z0: f64, z1: f64| -> f64 {
        let edge = crate::crs::ChartEdge::new(
            Point::new_raw_xy(x0, y0),
            Point::new_raw_xy(x1, y1),
            grid.frame(),
        )
        .unwrap();
        let f = grid
            .metric
            .chart_edge_interval_length(&edge, 0., (x - x0) / (x1 - x0))
            .unwrap()
            / grid
                .metric
                .chart_edge_interval_length(&edge, 0., 1.)
                .unwrap();
        z0 + (z1 - z0) * f
    };
    let vertices = drawn.shell().unwrap().coords().points().collect::<Vec<_>>();
    let pin_z = (sample([0., 70.25], [18., 78.], 9., 0., 10.) + 220. + 300.) / 3.;
    let left = vertices
        .iter()
        .find(|p| 0. < p.x && p.x < 9.)
        .expect("left atom repair");
    let right = vertices
        .iter()
        .find(|p| 9. < p.x && p.x < 18.)
        .expect("right atom repair");
    let original_x = |p: &Point| {
        let lo = (p.x - 0.5).max((p.y - 0.5 - 70.25) * 72. / 31.);
        let hi = (p.x + 0.5).min((p.y + 0.5 - 70.25) * 72. / 31.);
        assert!(lo < hi, "owner preimage");
        f64::midpoint(lo, hi)
    };
    let a = original_x(left);
    let b = original_x(right);
    for (x, y, z) in [
        (9., 74., pin_z),
        (
            left.x,
            left.y,
            f64::midpoint(
                sample([0., 70.25], [18., 78.], a, 0., 10.),
                sample([0., 70.25], [9., 74.125], a, 200., 220.),
            ),
        ),
        (
            right.x,
            right.y,
            f64::midpoint(
                sample([0., 70.25], [18., 78.], b, 0., 10.),
                sample([9., 74.125], [18., 78.], b, 300., 320.),
            ),
        ),
    ] {
        let p = parse(&format!("POINT({x} {y})"));
        let Shape::Point(out) = ready(
            grid.run(vec![union.clone(), p], OverlayOp::Intersection, BUDGET)
                .unwrap(),
        ) else {
            panic!("literal re-ingress")
        };
        assert_eq!((out.x, out.y, out.m()), (x, y, Some(100.)));
        assert!((out.z().unwrap() - z).abs() < 1e-8, "{out:?} expected {z}");
    }
    assert!(matches!(
        grid.run(inputs, OverlayOp::Union, 40).unwrap_err().kind(),
        crate::error::ErrorKind::Geometry(GeometryErrorKind::GeographicGridWorkLimit { .. })
    ));
}

#[test]
fn either_isolated_repair_leaves_the_other_host_on_the_wrong_side() {
    let grid = fixture();
    let occupied = parse("POINT(14 76)");
    let outside_site = parse("POINT(4 72)");
    let left_only = parse("POLYGON((0 70,3 72,9 74,18 78,90 78,180 78,-90 70,0 70))");
    let right_only = parse("POLYGON((0 70,9 74,15 76,18 78,90 78,180 78,-90 70,0 70))");
    assert!(
        ready(
            grid.run(vec![left_only, occupied], OverlayOp::Intersection, BUDGET)
                .unwrap()
        )
        .is_empty()
    );
    assert!(
        !ready(
            grid.run(
                vec![right_only, outside_site],
                OverlayOp::Intersection,
                BUDGET
            )
            .unwrap()
        )
        .is_empty()
    );
}
