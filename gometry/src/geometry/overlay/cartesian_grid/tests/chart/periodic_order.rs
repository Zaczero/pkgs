//! Periodic Chart order, confined cells and point authority at unequal breakpoints.

use super::*;
use crate::geometry::relate::Loc;
use crate::geometry::{Point, Strictness};

const LOWER: &str = "POLYGON((0 70,90 77,180 80,-90 75,0 70))";
const UPPER: &str = "POLYGON((0 72,45 76,90 79,180 82,-90 77,0 72))";
const REVERSED_LOWER: &str = "POLYGON((0 70,-90 75,-180 80,90 77,0 70))";
const REVERSED_UPPER: &str = "POLYGON((0 72,-90 77,-180 82,90 79,45 76,0 72))";

fn fixture() -> ChartGridFixture {
    ChartGridFixture::new("Chart pointwise periodic order")
}

#[rstest::rstest]
#[case::authored(LOWER, UPPER)]
#[case::reversed(REVERSED_LOWER, REVERSED_UPPER)]
fn unequal_longitude_breakpoints_preserve_order_on_reentry(
    #[case] lower: &str,
    #[case] upper: &str,
) {
    let grid = fixture();
    let frame = grid.frame();
    let domain = grid.domain();
    let operands = vec![parse(lower), parse(upper)];
    let source = overlay_all(&operands, domain, OverlayOp::Difference, Strictness::Strict).unwrap();
    let result = grid.select(operands, OverlayOp::Difference);
    let Shape::Polygon(belt) = &result else {
        panic!("expected periodic belt: {result:?}");
    };
    assert_eq!(belt.holes().len(), 1);
    let mut stations = std::iter::once(belt.shell().unwrap())
        .chain(belt.holes())
        .map(|r| {
            let coords = r.coords().points().skip(1).collect::<Vec<_>>();
            assert!(
                coords
                    .iter()
                    .all(|p| p.x == p.x.round() && p.y == p.y.round())
            );
            coords.len()
        })
        .collect::<Vec<_>>();
    stations.sort_unstable();
    assert_eq!(stations, [4, 5]);
    let source_at = exact_area_locator(frame, &source);
    let result_at = exact_area_locator(frame, &result);
    // Each probe re-enters the published belt as a scalar overlay operand.
    for (x, y, expected) in [
        (0.0, 71.0, Loc::Interior),
        (90.0, 78.0, Loc::Interior),
        (45.0, 75.0, Loc::Interior),
        (45.0, 76.0, Loc::Boundary),
        (90.0, 77.0, Loc::Boundary),
        (-180.0, 81.0, Loc::Interior),
        (180.0, 81.0, Loc::Interior),
        (0.0, 78.0, Loc::Exterior),
        (90.0, 71.0, Loc::Exterior),
    ] {
        let p = crate::geometry::Point::new_raw_xy(x, y);
        assert_eq!(source_at(p), expected);
        assert_eq!(result_at(p), expected);
        let output = grid.select(
            vec![Shape::Point(p), result.clone()],
            OverlayOp::Intersection,
        );
        if expected == Loc::Exterior {
            assert!(output.is_empty());
        } else {
            assert!(
                matches!(output,Shape::Point(q) if q.y == y && (q.x == x || (x.abs() == 180.0 && q.x.abs() == 180.0)))
            );
        }
    }
}

#[test]
fn confined_vertices_retain_four_measured_open_cells() {
    let grid = fixture();
    let frame = grid.frame();
    // The original separation is 0.25 throughout. All four stored
    // vertices coalesce, but original inverse stations can retain
    // the positive open cells between those pins.
    for reverse in [false, true] {
        let [lo, hi] = if reverse {
            [
                "POLYGON ZM((0 70 10 100,-90 75 10 100,-180 80 10 100,90 77 10 100,0 70 10 100))",
                "POLYGON ZM((0 70.25 30 100,-90 75.25 30 100,-180 80.25 30 100,90 77.25 30 100,0 70.25 30 100))",
            ]
        } else {
            [
                "POLYGON ZM((0 70 10 100,90 77 10 100,180 80 10 100,-90 75 10 100,0 70 10 100))",
                "POLYGON ZM((0 70.25 30 100,90 77.25 30 100,180 80.25 30 100,-90 75.25 30 100,0 70.25 30 100))",
            ]
        };
        let result = grid.select(vec![parse(lo), parse(hi)], OverlayOp::Difference);
        let Shape::MultiPolygon(lobes) = &result else {
            panic!("expected four open cells separated by authored pins: {result:?}")
        };
        assert_eq!(lobes.iter().count(), 4);
        let p = crate::geometry::Point::new_raw_xy;
        let result_at = exact_area_locator(frame, &result);
        for (x, y) in [(45., 73.), (135., 78.), (-135., 77.), (-45., 72.)] {
            assert_eq!(result_at(p(x, y + 0.5)), Loc::Interior);
            assert_eq!(result_at(p(x, y - 0.5)), Loc::Exterior);
            assert_eq!(result_at(p(x, y + 1.5)), Loc::Exterior);
        }
        for (x, y) in [
            (0., 70.),
            (90., 77.),
            (-90., 75.),
            (-180., 80.),
            (180., 80.),
        ] {
            assert_eq!(result_at(p(x, y)), Loc::Boundary);
        }
        let written = lobes
            .iter()
            .flat_map(|l| l.shell().unwrap().coords().points())
            .collect::<Vec<_>>();
        for (x, lower_y) in [(45., 73.), (135., 78.), (-135., 77.), (-45., 72.)] {
            for (y, z) in [(lower_y, 10.), (lower_y + 1., 30.)] {
                assert!(
                    written
                        .iter()
                        .any(|p| (p.x, p.y, p.z(), p.m()) == (x, y, Some(z), Some(100.)))
                );
            }
        }
        for (x, y) in [(0., 70.), (90., 77.), (-90., 75.), (-180., 80.)] {
            assert!(
                written
                    .iter()
                    .any(|p| p.x == x && p.y == y && p.z() == Some(20.) && p.m() == Some(100.))
            );
        }
    }
}

#[rstest::rstest]
#[case::authored(false)]
#[case::reversed(true)]
fn forced_flat_interval_keeps_other_cells_and_original_point_authority(#[case] reverse: bool) {
    let grid = fixture();
    let frame = grid.frame();
    // The flat interval is forced shared, not a reason to throw away
    // the other three open cells. The third cell needs a longitude
    // off the midpoint to obtain its two independent inverse visits.
    let flat = if reverse {
        [
            "POLYGON ZM((0 70 10 100,-90 75 10 100,-180 73 10 100,90 70 10 100,0 70 10 100))",
            "POLYGON ZM((0 70.25 30 100,-90 75.25 30 100,-180 73.25 30 100,90 70.25 30 100,0 70.25 30 100))",
        ]
    } else {
        [
            "POLYGON ZM((0 70 10 100,90 70 10 100,180 73 10 100,-90 75 10 100,0 70 10 100))",
            "POLYGON ZM((0 70.25 30 100,90 70.25 30 100,180 73.25 30 100,-90 75.25 30 100,0 70.25 30 100))",
        ]
    };
    let rows = flat.into_iter().map(parse).collect::<Vec<_>>();
    let difference = grid.select(rows.clone(), OverlayOp::Difference);
    let Shape::MultiPolygon(lobes) = &difference else {
        panic!("expected three retained open cells: {difference:?}")
    };
    assert_eq!(lobes.iter().count(), 3);
    let p = crate::geometry::Point::new_raw_xy;
    let difference_at = exact_area_locator(frame, &difference);
    assert_eq!(difference_at(p(45., 70.)), Loc::Exterior);
    assert_eq!(difference_at(p(135., 71.5)), Loc::Interior);
    assert_eq!(difference_at(p(-45., 72.5)), Loc::Interior);
    for lobe in lobes.iter() {
        let interior = lobe
            .shell()
            .unwrap()
            .coords()
            .points()
            .find(|p| ![0., 90., 180.].contains(&p.x.abs()) && p.z() == Some(10.))
            .unwrap();
        let upper = lobe
            .shell()
            .unwrap()
            .coords()
            .points()
            .find(|p| p.x == interior.x && p.z() == Some(30.))
            .unwrap();
        assert_eq!(interior.m(), Some(100.));
        assert_eq!(upper.m(), Some(100.));
        assert_eq!(
            difference_at(p(interior.x, f64::midpoint(interior.y, upper.y))),
            Loc::Interior
        );
    }
    for x in [-180., 180.] {
        assert_eq!(difference_at(p(x, 73.)), Loc::Boundary);
    }
    // Independent point row: its literal is mandatory, and both
    // confined original carriers must visit it. Only their own
    // original inverse clocks contribute alongside the point.
    let mut marked = rows.clone();
    marked.push(parse("POINT ZM(45 70.125 90 100)"));
    let Shape::Point(hit) = grid.select(marked.clone(), OverlayOp::Intersection) else {
        panic!("expected the forced incidence on all three rows")
    };
    assert_eq!((hit.x, hit.y, hit.m()), (45., 70., Some(100.)));
    assert!((hit.z().unwrap() - 130. / 3.).abs() < 1e-10, "{hit:?}");
    let cells = |shape| {
        let Shape::MultiPolygon(parts) = shape else {
            panic!("expected the surviving bands")
        };
        let mut cells = parts
            .iter()
            .map(|lobe| {
                let mut records = lobe
                    .shell()
                    .unwrap()
                    .coords()
                    .points()
                    .skip(1)
                    .map(|p| {
                        (
                            p.x.to_bits(),
                            p.y.to_bits(),
                            p.z().map(f64::to_bits),
                            p.m().map(f64::to_bits),
                        )
                    })
                    .collect::<Vec<_>>();
                records.sort_unstable();
                records
            })
            .collect::<Vec<_>>();
        cells.sort_unstable();
        cells
    };
    let marked_difference = grid.select(marked, OverlayOp::Difference);
    assert_eq!(
        exact_area_locator(frame, &marked_difference)(p(45., 70.)),
        Loc::Exterior
    );
    assert_eq!(cells(marked_difference), cells(difference));
    // The sloped edge has an alternative inverse station at
    // longitude 134, so coincidence with the midpoint candidate
    // at (135,71) is not a reason to grant forced point authority.
    let mut avoidable = rows;
    avoidable.push(parse("POINT ZM(135 71.125 90 100)"));
    assert!(
        grid.select(avoidable.clone(), OverlayOp::Intersection)
            .is_empty()
    );
    let Shape::GeometryCollection(parts) = grid.select(avoidable.clone(), OverlayOp::Union) else {
        panic!("expected the still-detached measured point")
    };
    assert!(parts.iter().any(|p| p == &parse("POINT ZM(135 71 90 100)")));
    let cap = parts
        .iter()
        .find(|p| matches!(p, Shape::Polygon(_)))
        .unwrap();
    assert_eq!(exact_area_locator(frame, cap)(p(135., 71.)), Loc::Exterior);
    let routed = grid.select(avoidable, OverlayOp::Difference);
    assert_eq!(
        exact_area_locator(frame, &routed)(p(135., 71.)),
        Loc::Exterior
    );
    let Shape::MultiPolygon(bands) = &routed else {
        panic!("expected all three open bands")
    };
    assert_eq!(bands.iter().count(), 3);
}

fn bent_operands() -> Vec<Shape> {
    vec![
        parse("POLYGON((0 70.375,90 75.625,180 80,-90 75,0 70.375))"),
        parse("POLYGON((0 72,23 72.125,90 78,180 82,-90 77,0 72))"),
    ]
}

const BENT_MARK: Point = Point::new_raw_xy(22.5, 71.6875);
const DRAWN_MARK: Point = Point::new_raw_xy(23., 72.);

/// The drawn witnesses move the marked original boundary contact to the slot at (23, 72).
fn drawn_boundaries() -> [Shape; 2] {
    [
        parse("POLYGON((0 70,23 72,90 76,180 80,-90 75,0 70))"),
        parse("POLYGON((0 72,23 72,90 78,180 82,-90 77,0 72))"),
    ]
}

#[test]
fn bent_boundaries_admit_the_original_point_but_not_its_neighbor() {
    let grid = fixture();
    let frame = grid.frame();
    let domain = grid.domain();
    let mut operands = bent_operands();
    let lower_at = exact_area_locator(frame, &operands[0]);
    let upper_at = exact_area_locator(frame, &operands[1]);
    assert_eq!(lower_at(BENT_MARK), Loc::Boundary);
    assert_eq!(upper_at(BENT_MARK), Loc::Exterior);
    let ordinary =
        |terms: &[Shape], op| overlay_all(terms, domain, op, Strictness::Strict).unwrap();
    let u = OverlayOp::Union;
    let i = OverlayOp::Intersection;
    let d = OverlayOp::Difference;
    let [drawn_lower, drawn_upper] = drawn_boundaries();
    let row = Shape::Point(BENT_MARK);
    let x = OverlayOp::SymmetricDifference;
    let drawn_rows = [drawn_lower, drawn_upper, Shape::Point(DRAWN_MARK)];
    for op in [u, i, d] {
        let expected = ordinary(&drawn_rows, op);
        for terms in [
            vec![operands[0].clone(), operands[1].clone(), row.clone()],
            vec![
                operands[0].reverse().unwrap(),
                row.clone(),
                operands[1].reverse().unwrap(),
            ],
        ] {
            let selected = grid.select(terms, op);
            assert!(
                ordinary(&[selected, expected.clone()], x).is_empty(),
                "separate rows {op:?}"
            );
        }
    }
    let neighbor = Point::new_raw_xy(16.875, 71.359_375);
    assert_eq!(lower_at(neighbor), Loc::Boundary);
    assert_eq!(upper_at(neighbor), Loc::Exterior);
    operands.push(Shape::Point(neighbor));
    assert!(grid.select(operands, i).is_empty());
}

#[rstest::rstest]
#[case::union(OverlayOp::Union)]
#[case::intersection(OverlayOp::Intersection)]
#[case::difference(OverlayOp::Difference)]
fn explicit_bent_belt_preserves_the_original_point_slot(#[case] op: OverlayOp) {
    let grid = fixture();
    let frame = grid.frame();
    let domain = grid.domain();
    let ordinary =
        |terms: &[Shape], op| overlay_all(terms, domain, op, Strictness::Strict).unwrap();
    let pair = bent_operands();
    let original = ordinary(&pair, OverlayOp::Difference);
    let drawn_belt = ordinary(&drawn_boundaries(), OverlayOp::Difference);

    if op == OverlayOp::Intersection {
        // Establish where the original mark touches before testing the selected point.
        assert_eq!(
            exact_area_locator(frame, &original)(BENT_MARK),
            Loc::Boundary
        );
        assert!(matches!(
            grid.select(pair, OverlayOp::Difference),
            Shape::Polygon(_)
        ));
        let drawn_at = exact_area_locator(frame, &drawn_belt);
        for (x, y, host) in [
            (22., 71.96, Loc::Interior),
            (23., 72., Loc::Boundary),
            (24., 72.075, Loc::Interior),
            (-180., 81., Loc::Interior),
            (180., 81., Loc::Interior),
        ] {
            assert_eq!(drawn_at(Point::new_raw_xy(x, y)), host);
        }
    }

    let expected = ordinary(&[drawn_belt, Shape::Point(DRAWN_MARK)], op);
    // The explicit ordinary belt has an authored cut sample; snapping it can
    // move the remote rim. Both windings must match the same ordinary hosts.
    let expected_hosts = (op != OverlayOp::Intersection).then(|| {
        let expected_at = exact_area_locator(frame, &expected);
        [
            (22., 71.96),
            (24., 72.075),
            (-180., 81.),
            (180., 81.),
            (0., 69.),
            (0., 85.),
        ]
        .map(|(x, y)| {
            let p = Point::new_raw_xy(x, y);
            (p, expected_at(p))
        })
    });
    let reversed = original.reverse().unwrap();
    for belt in [original, reversed] {
        let selected = grid.select(vec![belt, Shape::Point(BENT_MARK)], op);
        if let Some(hosts) = &expected_hosts {
            let selected_at = exact_area_locator(frame, &selected);
            for &(p, host) in hosts {
                assert_eq!(selected_at(p), host, "{op:?} at {p:?}");
            }
        } else {
            assert_eq!(selected, expected);
        }
    }
}

#[test]
fn pointwise_order_charges_the_work_limit() {
    let grid = fixture();
    assert!(matches!(
        grid.run(vec![parse(LOWER), parse(UPPER)], OverlayOp::Difference, 40)
            .unwrap_err()
            .kind(),
        crate::error::ErrorKind::Geometry(
            crate::geometry::GeometryErrorKind::GeographicGridWorkLimit { .. }
        )
    ));
}
