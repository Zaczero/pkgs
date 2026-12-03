//! A bounded region crossing a cap keeps its faces, crossing fields and independent point roots.

use super::*;
use crate::geometry::relate::Loc;
use crate::geometry::{ChartMetric as _, Point};

fn hosts(frame: crate::geographic::GeographicFrame, shape: &Shape) -> [Loc; 5] {
    let sites = [(34., 73.), (34., 75.), (28., 75.), (28., 73.), (34., 80.)];
    let view = crate::geographic::ScalarGeographicView::try_new(frame, shape).unwrap();
    let chart =
        topology::ExactGeographicTopology::from_views_as_set(frame, std::iter::once(view)).unwrap();
    sites.map(|(x, y)| chart.locate_point(Point::new_raw_xy(x, y)).unwrap().area)
}

const fn operations() -> [(OverlayOp, [Loc; 5]); 3] {
    let [inside, outside] = [Loc::Interior, Loc::Exterior];
    [
        (OverlayOp::Union, [inside, inside, inside, outside, inside]),
        (OverlayOp::Intersection, [
            outside, inside, outside, outside, outside,
        ]),
        (OverlayOp::Difference, [
            outside, outside, inside, outside, inside,
        ]),
    ]
}

#[test]
fn aligned_crossings_retain_the_selected_faces_and_both_contact_fields() {
    let grid = ChartGridFixture::new("Chart aligned mixed winding");
    for reverse in [false, true] {
        let cap = parse(if reverse {
            "POLYGON ZM((0 74 10 100,-90 74 10 100,-180 74 10 100,90 74 10 100,0 74 10 100))"
        } else {
            "POLYGON ZM((0 74 10 100,90 74 10 100,180 74 10 100,-90 74 10 100,0 74 10 100))"
        });
        let region = parse(if reverse {
            "POLYGON ZM((31 72 40 100,31 76 40 100,37 76 40 100,37 72 40 100,31 72 40 100))"
        } else {
            "POLYGON ZM((31 72 40 100,37 72 40 100,37 76 40 100,31 76 40 100,31 72 40 100))"
        });
        for (op, expected) in operations() {
            let mut parts = vec![cap.clone(), region.clone()];
            if reverse && op != OverlayOp::Difference {
                parts.reverse();
            }
            let result = grid.select(parts, op);
            assert_eq!(hosts(grid.frame(), &result), expected);
            for x in [31, 37] {
                let mark = parse(&format!("POINT({x} 74)"));
                let preserved = grid.select(vec![result.clone(), mark], OverlayOp::Intersection);
                assert_eq!(preserved, parse(&format!("POINT ZM({x} 74 25 100)")));
            }
        }
    }
}

fn slanted_pair(reverse: bool) -> (Shape, Shape) {
    let cap = parse(if reverse {
        "POLYGON ZM((0 74 0 100,-90 74 50 100,-180 74 60 100,90 74 90 100,0 74 0 100))"
    } else {
        "POLYGON ZM((0 74 0 100,90 74 90 100,180 74 60 100,-90 74 50 100,0 74 0 100))"
    });
    let slant = parse(if reverse {
        "POLYGON ZM((31 72 20 100,32 76 40 100,37 76 40 100,37 72 40 100,31 72 20 100))"
    } else {
        "POLYGON ZM((31 72 20 100,37 72 40 100,37 76 40 100,32 76 40 100,31 72 20 100))"
    });
    (cap, slant)
}

fn left_contact_z(grid: &ChartGridFixture) -> f64 {
    // The slanted region cannot use the unchanged certificate: the slant
    // meets the cap at x=31.5, with original clocks 1/2 and 7/20.
    let left = crate::crs::ChartEdge::new(
        Point::new_raw_xy(31., 72.),
        Point::new_raw_xy(32., 76.),
        grid.frame(),
    )
    .unwrap();
    let f = grid
        .metric
        .chart_edge_interval_length(&left, 0., 0.5)
        .unwrap()
        / grid
            .metric
            .chart_edge_interval_length(&left, 0., 1.)
            .unwrap();
    (31.5 + 20. + 20. * f) / 2.
}

#[rstest::rstest]
#[case::authored(false)]
#[case::reversed(true)]
fn slanted_crossings_retain_their_clipped_corners_and_original_fields(#[case] reverse: bool) {
    let grid = ChartGridFixture::new("Chart aligned mixed winding");
    let (cap, slant) = slanted_pair(reverse);
    let expected_left = left_contact_z(&grid);
    for (op, expected) in operations() {
        let mut inputs = vec![cap.clone(), slant.clone()];
        if reverse && op != OverlayOp::Difference {
            inputs.reverse();
        }
        let selected = grid.select(inputs, op);
        assert_eq!(hosts(grid.frame(), &selected), expected);
        if op == OverlayOp::Intersection {
            let Shape::Polygon(clip) = &selected else {
                panic!("one occupied rectangle")
            };
            let shell = clip.shell().unwrap();
            let mut corners = shell
                .coords()
                .points()
                .skip(1)
                .map(|p| (p.x, p.y))
                .collect::<Vec<_>>();
            corners.sort_unstable_by(|a, b| a.0.total_cmp(&b.0).then(a.1.total_cmp(&b.1)));
            assert_eq!(corners, [(32., 74.), (32., 76.), (37., 74.), (37., 76.)]);
        }
        for (x, z) in [(32., expected_left), (37., 38.5)] {
            let mark = parse(&format!("POINT({x} 74)"));
            let Shape::Point(point) =
                grid.select(vec![selected.clone(), mark], OverlayOp::Intersection)
            else {
                panic!("retained mixed-winding contact")
            };
            assert_eq!((point.x, point.y, point.m()), (x, 74., Some(100.)));
            assert!((point.z().unwrap() - z).abs() < 1e-9);
        }
    }
}

#[rstest::rstest]
#[case::authored(false)]
#[case::reversed(true)]
fn independent_roots_share_the_moved_crossing_without_merging_faces(#[case] reverse: bool) {
    let grid = ChartGridFixture::new("Chart aligned mixed winding");
    let (cap, slant) = slanted_pair(reverse);
    let [inside, outside] = [Loc::Interior, Loc::Exterior];
    // Independent original point and actual crossing both have
    // mandatory image (32,74). Do not sample either carrier at
    // the point's authored coordinates.
    let point = parse("POINT ZM(31.75 74.25 999 300)");
    let order = |point: Shape| {
        if reverse {
            vec![point, slant.clone(), cap.clone()]
        } else {
            vec![cap.clone(), slant.clone(), point]
        }
    };
    let intersection = grid.select(order(point.clone()), OverlayOp::Intersection);
    let expected = (999. + 2. * left_contact_z(&grid)) / 3.;
    let check = |shape| {
        let Shape::Point(p) = shape else {
            panic!("the independent point row must select its mandatory site")
        };
        assert_eq!((p.x, p.y, p.m()), (32., 74., None));
        assert!(
            (p.z().unwrap() - expected).abs() < 1e-9,
            "{p:?} expected Z{expected}"
        );
    };
    check(intersection.clone());
    check(grid.select(
        vec![intersection, parse("POINT(32 74)")],
        OverlayOp::Intersection,
    ));
    let union = grid.select(order(point), OverlayOp::Union);
    check(grid.select(
        vec![union.clone(), parse("POINT(32 74)")],
        OverlayOp::Intersection,
    ));
    assert_eq!(hosts(grid.frame(), &union), [
        inside, inside, inside, outside, inside
    ]);
    // The originally cap-exterior root shares a *mandatory* visit
    // of both original carriers. This gains closed cap membership
    // without merging any open sectors or manufacturing clocks.
    let exterior = parse("POINT ZM(31.625 73.875 999 300)");
    let selected = grid.select(order(exterior.clone()), OverlayOp::Intersection);
    check(selected.clone());
    check(grid.select(
        vec![selected, parse("POINT(32 74)")],
        OverlayOp::Intersection,
    ));
    let union = grid.select(order(exterior.clone()), OverlayOp::Union);
    assert_eq!(hosts(grid.frame(), &union), [
        inside, inside, inside, outside, inside
    ]);
    check(grid.select(vec![union, parse("POINT(32 74)")], OverlayOp::Intersection));
    let error = ChartGridFixture {
        label: "Chart forced boundary point",
        ..grid
    }
    .run(order(exterior), OverlayOp::Intersection, 40)
    .unwrap_err();
    assert!(matches!(
        error.kind(),
        crate::error::ErrorKind::Geometry(
            crate::geometry::GeometryErrorKind::GeographicGridWorkLimit {
                operation: "Chart forced boundary point",
                limit: 40
            }
        )
    ));
}
