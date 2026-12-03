//! Signed seam joins must preserve the difference between topology-only cuts and source stations.

use super::*;
use crate::geographic::GeographicFrame;
use crate::geometry::relate::Loc;
use crate::geometry::{Point, Strictness, TopologyDomain};

const LOWER: &str = "POLYGON((0 70,90 75,170 80,-90 75,0 70))";
const UPPER: &str = "POLYGON((0 72,90 77,170 82,-90 77,0 72))";
const REVERSE_LOWER: &str = "POLYGON((0 70,-90 75,170 80,90 75,0 70))";
const REVERSE_UPPER: &str = "POLYGON((0 72,-90 77,170 82,90 77,0 72))";
const TOUCHING: &str = "POLYGON((0 70.25,90 75.25,170 80.25,-90 75.25,0 70.25))";

struct SeamGrid(crate::crs::GeodesicMetric);

impl SeamGrid {
    fn run(
        &self,
        shapes: Vec<Shape>,
        op: OverlayOp,
        step: f64,
        budget: u64,
    ) -> Result<GridOutcome<Shape>> {
        let access = || Ok(&self.0);
        let context = SourceArcContext::new(
            TopologyDomain::Chart(GeographicFrame::crs84()),
            Some(&access),
        );
        let input = rows(shapes, &[]);
        let mut work = GridWork::new("Chart two signed seam boundaries", budget);
        GeographicGrid {
            size: (1., step),
            origin: (0., 0.),
            context: &context,
            work: &mut work,
        }
        .aggregate(&input, op)
    }

    fn select(&self, shapes: Vec<Shape>, op: OverlayOp, step: f64) -> Shape {
        ready(self.run(shapes, op, step, 500_000).unwrap())
    }
}

fn sites(shape: &Shape) -> Vec<Point> {
    let Shape::Polygon(poly) = shape else {
        panic!("expected one seam-spanning belt: {shape:?}");
    };
    assert_eq!(poly.holes().len(), 1);
    std::iter::once(poly.shell().unwrap())
        .chain(poly.holes())
        .flat_map(|r| r.coords().points().skip(1))
        .collect()
}

#[rstest::rstest]
#[case::authored(LOWER, UPPER)]
#[case::reversed(REVERSE_LOWER, REVERSE_UPPER)]
fn belt_keeps_only_authored_seam_stations(#[case] lower: &str, #[case] upper: &str) {
    let frame = GeographicFrame::crs84();
    let domain = TopologyDomain::Chart(frame);
    let grid = SeamGrid(crs84_metric());
    let pair = vec![parse(lower), parse(upper)];
    let ordinary = overlay_all(&pair, domain, OverlayOp::Difference, Strictness::Strict).unwrap();
    let belt = grid.select(pair, OverlayOp::Difference, 1.0);
    let vertices = sites(&belt);
    assert_eq!(vertices.len(), 8);
    assert!(vertices.iter().all(|p| p.x.abs() != 180.0));
    let ordinary_at = exact_area_locator(frame, &ordinary);
    let belt_at = exact_area_locator(frame, &belt);
    for x in [-180.0, 180.0] {
        for (y, expected) in [
            (79.0, Loc::Exterior),
            (79.5, Loc::Boundary),
            (80.0, Loc::Interior),
            (81.5, Loc::Boundary),
            (82.0, Loc::Exterior),
        ] {
            let p = Point::new_raw_xy(x, y);
            assert_eq!(ordinary_at(p), expected);
            assert_eq!(belt_at(p), expected);
        }
    }
    // A meridian after the signed split must bind to the original
    // ring roots, not to their new piece ordinals.
    let middle = grid.select(
        vec![belt.clone(), parse("LINESTRING(-150 76,-150 82)")],
        OverlayOp::Intersection,
        1.0,
    );
    let Shape::LineString(line) = middle else {
        panic!("expected the selected seam-sheet meridian: {middle:?}");
    };
    let mut ys = line
        .points()
        .map(|p| {
            assert_eq!(p.x, -150.0);
            p.y
        })
        .collect::<Vec<_>>();
    ys.sort_unstable_by(f64::total_cmp);
    assert_eq!(ys, [78.0, 80.0]);
    let marks = parse("MULTIPOINT((175 79.75),(-150 80))");
    let routed = grid.select(vec![belt.clone(), marks], OverlayOp::Union, 1.0);
    let coords = sites(&routed);
    assert_eq!(coords.len(), 10);
    assert!(coords.iter().all(|p| p.x.abs() != 180.0));
    for (x, y) in [(175.0, 80.0), (-150.0, 80.0)] {
        let p = Shape::Point(Point::new_raw_xy(x, y));
        assert_eq!(
            grid.select(
                vec![p.clone(), routed.clone()],
                OverlayOp::Intersection,
                1.0
            ),
            p
        );
    }
    let routed_at = exact_area_locator(frame, &routed);
    for (x, y, expected) in [
        (-180.0, 79.5, Loc::Exterior),
        (180.0, 80.0, Loc::Interior),
        (-180.0, 81.5, Loc::Boundary),
    ] {
        assert_eq!(routed_at(Point::new_raw_xy(x, y)), expected);
    }
    // Preserve a real station on one boundary while the other
    // signed seam join still exists only for topology.
    let retained = grid.select(
        vec![belt.clone(), parse("POINT(180 81.5)")],
        OverlayOp::Union,
        0.5,
    );
    let seam = sites(&retained)
        .into_iter()
        .filter(|p| p.x.abs() == 180.0)
        .map(|p| p.y)
        .collect::<Vec<_>>();
    assert_eq!(seam, [81.5]);
    let near = parse("POINT(180 79.625)");
    assert_eq!(belt_at(Point::new_raw_xy(180., 79.625)), Loc::Interior);
    let backed =
        parse("POLYGON((0 70,90 75,170 80,-175 79,-90 75,0 70),(0 72,-90 77,170 82,90 77,0 72))");
    let backed_at = exact_area_locator(frame, &backed);
    assert_eq!(backed_at(Point::new_raw_xy(180., 79.5)), Loc::Interior);
    assert_eq!(backed_at(Point::new_raw_xy(180., 82.)), Loc::Exterior);
    let repaired = grid.select(vec![belt, near], OverlayOp::Union, 0.5);
    let repaired_at = exact_area_locator(frame, &repaired);
    assert!(sites(&repaired).iter().all(|p| p.x.abs() != 180.));
    assert_eq!(repaired_at(Point::new_raw_xy(180., 79.5)), Loc::Interior);
    assert_eq!(repaired_at(Point::new_raw_xy(180., 82.)), Loc::Exterior);
}

#[test]
fn paired_pin_lobes_match_original_sides_and_reversed_difference() {
    let frame = GeographicFrame::crs84();
    let domain = TopologyDomain::Chart(frame);
    let grid = SeamGrid(crs84_metric());
    // In each pin-separated span both knots have a source preimage
    // at their exact longitude. The paired chords are strictly ordered
    // on both sides of every knot, including across the signed seam.
    let drawn_lower = parse("POLYGON((0 70,5 70,90 75,95 75,170 80,-179 79,-90 75,-80 74,0 70))");
    let drawn_upper = parse("POLYGON((0 70,5 71,90 75,95 76,170 80,-179 80,-90 75,-80 75,0 70))");
    let difference = |shapes: &[Shape]| {
        overlay_all(shapes, domain, OverlayOp::Difference, Strictness::Strict).unwrap()
    };
    let original = difference(&[parse(LOWER), parse(TOUCHING)]);
    let Shape::Polygon(_) = original else {
        panic!("expected one original band: {original:?}")
    };
    let drawn = difference(&[drawn_lower, drawn_upper]);
    let Shape::MultiPolygon(pieces) = &drawn else {
        panic!("expected four surviving lobes: {drawn:?}")
    };
    assert_eq!(pieces.len(), 4);
    let drawn_at = exact_area_locator(frame, &drawn);
    for (x, y) in [(5., 70.5), (95., 75.5), (-179., 79.5), (-80., 74.5)] {
        assert_eq!(drawn_at(Point::new_raw_xy(x, y)), Loc::Interior);
    }
    for (x, y) in [(0., 70.), (90., 75.), (170., 80.), (-90., 75.)] {
        assert_eq!(drawn_at(Point::new_raw_xy(x, y)), Loc::Boundary);
    }
    let selected = grid.select(
        vec![parse(LOWER), parse(TOUCHING)],
        OverlayOp::Difference,
        1.,
    );
    let Shape::MultiPolygon(selected_pieces) = &selected else {
        panic!("expected four grid lobes: {selected:?}")
    };
    assert_eq!(selected_pieces.len(), 4);
    let selected_at = exact_area_locator(frame, &selected);
    for piece in selected_pieces {
        let points = piece.shell().unwrap().coords().points().collect::<Vec<_>>();
        let mut inside = false;
        for a in &points {
            for b in &points {
                if a.x == b.x && a.y < b.y {
                    inside |= selected_at(Point::new_raw_xy(a.x, f64::midpoint(a.y, b.y)))
                        == Loc::Interior;
                }
            }
        }
        assert!(inside, "missing interior at source-backed knot: {piece:?}");
    }
    for (x, y) in [(0., 70.), (90., 75.), (170., 80.), (-90., 75.)] {
        assert_eq!(selected_at(Point::new_raw_xy(x, y)), Loc::Boundary);
    }
    let reverse = grid.select(
        vec![
            parse(LOWER).reverse().unwrap(),
            parse(TOUCHING).reverse().unwrap(),
        ],
        OverlayOp::Difference,
        1.,
    );
    assert!(
        overlay_all(
            &[selected, reverse],
            domain,
            OverlayOp::SymmetricDifference,
            Strictness::Strict
        )
        .unwrap()
        .is_empty()
    );
}

#[test]
fn measured_lobes_retain_both_rim_fields_on_strict_reentry() {
    let domain = TopologyDomain::Chart(GeographicFrame::crs84());
    let grid = SeamGrid(crs84_metric());
    let access = || Ok(&grid.0);
    let measured = grid.select(
        vec![
            parse("POLYGON ZM((0 70 10 100,90 75 10 100,170 80 10 100,-90 75 10 100,0 70 10 100))"),
            parse(
                "POLYGON ZM((0 70.25 30 100,90 75.25 30 100,170 80.25 30 100,-90 75.25 30 100,0 70.25 30 100))",
            ),
        ],
        OverlayOp::Difference,
        1.,
    );
    let Shape::MultiPolygon(measured_pieces) = &measured else {
        panic!("expected measured lobes: {measured:?}")
    };
    assert_eq!(measured_pieces.len(), 4);
    for piece in measured_pieces {
        let points = piece.shell().unwrap().coords().points().collect::<Vec<_>>();
        let (lo, hi) = points
            .iter()
            .find_map(|a| {
                points
                    .iter()
                    .find(|b| a.x == b.x && a.y < b.y)
                    .map(|b| (a, b))
            })
            .expect("paired rim knots");
        for (p, z) in [(lo, 10.), (hi, 30.)] {
            let hit = overlay_all_with_metric(
                &[measured.clone(), Shape::Point(Point::new_raw_xy(p.x, p.y))],
                domain,
                OverlayOp::Intersection,
                Strictness::Strict,
                &access,
            )
            .unwrap();
            assert!(
                matches!(hit,Shape::Point(p) if p.z()==Some(z) && p.m()==Some(100.)),
                "{hit:?}"
            );
        }
    }
}

#[test]
fn upper_minus_lower_has_no_surviving_lobes() {
    let grid = SeamGrid(crs84_metric());
    assert!(
        grid.select(
            vec![parse(TOUCHING), parse(LOWER)],
            OverlayOp::Difference,
            1.
        )
        .is_empty()
    );
}

#[test]
fn seam_belt_difference_obeys_short_work_account() {
    let grid = SeamGrid(crs84_metric());
    assert!(matches!(
        grid.run(
            vec![parse(LOWER), parse(UPPER)],
            OverlayOp::Difference,
            1.0,
            40
        )
        .unwrap_err()
        .kind(),
        crate::error::ErrorKind::Geometry(
            crate::geometry::GeometryErrorKind::GeographicGridWorkLimit { .. }
        )
    ));
}
