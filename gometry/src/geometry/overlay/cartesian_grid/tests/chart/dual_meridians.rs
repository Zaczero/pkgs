//! Published intervals, exposed tails and original clocks for two meridians crossing one belt.

use super::*;
use crate::geometry::Point;

fn fixture() -> ChartGridFixture {
    ChartGridFixture::new("Chart periodic dual occupancy")
}

fn capped_belt(grid: &ChartGridFixture) -> Shape {
    grid.select(
        vec![
            parse("POLYGON((0 70,90 75,180 80,-90 75,0 70))"),
            parse("POLYGON((0 81,90 86,180 84,-90 86,0 81))"),
        ],
        OverlayOp::Difference,
    )
}

fn opposite_meridians() -> Shape {
    parse("MULTILINESTRING((36 68,36 88),(-36 88,-36 68))")
}

fn span(seq: &crate::geometry::LineSeq) -> (f64, f64, f64) {
    let mut points = seq.points();
    let a = points.next().unwrap();
    let b = points.next().unwrap();
    assert!(points.next().is_none());
    assert_eq!(a.x, b.x);
    (a.x, a.y.min(b.y), a.y.max(b.y))
}

/// Re-enter the actual area published alongside the four tails, not the input belt.
fn published_belt(grid: &ChartGridFixture, belt: Shape, lines: Shape) -> Shape {
    let combined = grid.select(vec![lines, belt], OverlayOp::Union);
    let Shape::GeometryCollection(parts) = &combined else {
        panic!("expected belt and four tails: {combined:?}");
    };
    let mut tails = Vec::new();
    let mut area = None;
    for part in parts {
        match part {
            Shape::Polygon(region) => {
                assert!(area.replace(part.clone()).is_none());
                assert_eq!(region.holes().len(), 1);
            },
            Shape::LineString(seq) => tails.push(span(seq)),
            Shape::MultiLineString(seqs) => tails.extend(seqs.iter().map(span)),
            Shape::Point(_)
            | Shape::MultiPoint(_)
            | Shape::MultiPolygon(_)
            | Shape::GeometryCollection(_)
            | Shape::Empty(..) => panic!("unexpected member: {part:?}"),
            Shape::Extended(_) => unreachable!("test fixtures hold simple features only"),
        }
    }
    tails.sort_unstable_by(|a, b| a.0.total_cmp(&b.0).then(a.1.total_cmp(&b.1)));
    assert_eq!(tails, [
        (-36.0, 68.0, 72.0),
        (-36.0, 83.0, 88.0),
        (36.0, 68.0, 72.0),
        (36.0, 83.0, 88.0)
    ]);
    area.expect("one reusable belt")
}

fn nearby_meridian_pair() -> Shape {
    parse("MULTILINESTRING((36 68,36 88),(36.25 88,36.25 68))")
}

/// The wire-first difference and actual union readback for one input presentation.
fn assert_coincident_meridian_tails(
    grid: &ChartGridFixture,
    area: Shape,
    wires: Shape,
    reversed: bool,
) {
    let expected_tails = [(36., 68., 72.), (36., 83., 88.)];
    let difference = grid.select(vec![wires.clone(), area.clone()], OverlayOp::Difference);
    let Shape::MultiLineString(tails) = &difference else {
        panic!("expected exterior tails: {difference:?}")
    };
    let mut ends = tails.iter().map(span).collect::<Vec<_>>();
    ends.sort_unstable_by(|a, b| a.1.total_cmp(&b.1));
    assert_eq!(ends, expected_tails);
    let union = grid.select(
        if reversed {
            vec![wires, area]
        } else {
            vec![area, wires]
        },
        OverlayOp::Union,
    );
    assert_eq!(
        grid.strict_overlay(&[&union, &parse("POINT(36 68)")], OverlayOp::Intersection),
        parse("POINT(36 68)")
    );
}

#[test]
fn authored_meridians_preserve_belt_sectors_and_exterior_tails() {
    let grid = fixture();
    let belt = capped_belt(&grid);
    let lines = opposite_meridians();
    let middle = grid.select(vec![belt.clone(), lines.clone()], OverlayOp::Intersection);
    let Shape::MultiLineString(seqs) = &middle else {
        panic!("expected both middle intervals: {middle:?}");
    };
    let mut spans = seqs.iter().map(span).collect::<Vec<_>>();
    spans.sort_unstable_by(|a, b| a.0.total_cmp(&b.0));
    assert_eq!(spans, [(-36.0, 72.0, 83.0), (36.0, 72.0, 83.0)]);
    let belt = published_belt(&grid, belt, lines.clone());
    let probes = parse("MULTIPOINT((0 77),(180 82),(0 68),(180 86))");
    let two_sectors = |shape: Shape| {
        let Shape::MultiPoint(points) = shape else {
            panic!("both sector probes must survive: {shape:?}");
        };
        let mut ys = points.points().map(|p| p.y).collect::<Vec<_>>();
        ys.sort_unstable_by(f64::total_cmp);
        assert_eq!(ys, [77.0, 82.0]);
    };
    two_sectors(grid.select(vec![belt.clone(), probes.clone()], OverlayOp::Intersection));
    // Including probes alongside the lines tests isolated hosts
    // without requiring line membership at the probes.
    let with_lines = grid.select(vec![belt.clone(), lines.clone(), probes], OverlayOp::Union);
    let locate = exact_area_locator(grid.frame(), &with_lines);
    for (x, y) in [(0.0, 77.0), (180.0, 82.0)] {
        assert_eq!(locate(Point::new_raw_xy(x, y)), relate::Loc::Interior);
    }
    assert_coincident_meridian_tails(&grid, belt.clone(), nearby_meridian_pair(), false);
    assert!(matches!(
        grid.run(vec![belt, lines], OverlayOp::Intersection, 40)
            .unwrap_err()
            .kind(),
        crate::error::ErrorKind::Geometry(
            crate::geometry::GeometryErrorKind::GeographicGridWorkLimit { .. }
        )
    ));
}

#[test]
fn reversed_meridians_preserve_exterior_tails_on_reentry() {
    let grid = fixture();
    let belt = published_belt(&grid, capped_belt(&grid), opposite_meridians());
    assert_coincident_meridian_tails(
        &grid,
        belt.reverse().unwrap(),
        nearby_meridian_pair().reverse().unwrap(),
        true,
    );
}

#[test]
fn shared_clipped_interval_preserves_both_original_endpoint_fields() {
    let grid = fixture();
    let belt = published_belt(&grid, capped_belt(&grid), opposite_meridians());
    let frame = grid.frame();
    let ordinary = |parts: &[&Shape]| grid.strict_overlay(parts, OverlayOp::Intersection);
    let overlap = parse(
        "MULTILINESTRING ZM((36 68 10 100,36 88 30 100),(36.25 68 110 100,36.25 88 150 100))",
    );
    let source_middle = ordinary(&[&belt, &overlap]);
    let Shape::MultiLineString(source_intervals) = source_middle else {
        panic!("expected two distinct original clipped intervals: {source_middle:?}");
    };
    let mut original = source_intervals.iter().map(span).collect::<Vec<_>>();
    original.sort_unstable_by(|a, b| a.0.total_cmp(&b.0));
    for ((x, lo, hi), source_x) in original.into_iter().zip([36., 36.25]) {
        assert_eq!(x, source_x);
        assert!((lo - (70. + source_x / 18.)).abs() < 1e-11);
        assert!((hi - (81. + source_x / 18.)).abs() < 1e-11);
    }
    for line in source_intervals.iter() {
        for p in line.points() {
            let (base, rise) = if p.x == 36. { (10., 20.) } else { (110., 40.) };
            let edge = crate::crs::ChartEdge::new(
                Point::new_raw_xy(p.x, 68.),
                Point::new_raw_xy(p.x, 88.),
                frame,
            )
            .unwrap();
            let t = (p.y - 68.) / 20.;
            let fraction = grid
                .metric
                .chart_edge_interval_length(&edge, 0., t)
                .unwrap()
                / grid
                    .metric
                    .chart_edge_interval_length(&edge, 0., 1.)
                    .unwrap();
            assert!((p.z().unwrap() - (base + rise * fraction)).abs() < 1e-9);
            assert_eq!(p.m(), Some(100.));
        }
    }
    let snapped = parse("LINESTRING(36 68,36 88)");
    let candidate = ordinary(&[&belt, &snapped]);
    let Shape::LineString(seq) = candidate else {
        panic!("expected one drawn interval")
    };
    assert_eq!(span(&seq), (36., 72., 83.));
    let endpoints = [72., 83.].map(|lat| {
        let expected = source_intervals
            .iter()
            .map(|line| {
                line.points()
                    .min_by(|a, b| (a.y - lat).abs().total_cmp(&(b.y - lat).abs()))
                    .unwrap()
                    .z()
                    .unwrap()
            })
            .sum::<f64>()
            / 2.;
        (lat, expected)
    });
    for input in [vec![belt.clone(), overlap.clone()], vec![
        overlap.reverse().unwrap(),
        belt.reverse().unwrap(),
    ]] {
        let actual = grid.select(input, OverlayOp::Intersection);
        let Shape::LineString(line) = &actual else {
            panic!("expected shared clipped interval: {actual:?}")
        };
        assert_eq!(span(line), (36., 72., 83.));
        for (lat, expected) in endpoints {
            let mark = ordinary(&[&actual, &parse(&format!("POINT(36 {lat})"))]);
            let Shape::Point(p) = mark else {
                panic!("expected clipped endpoint: {mark:?}")
            };
            assert!(
                (p.z().unwrap() - expected).abs() < 1e-9,
                "{p:?}, expected Z {expected}"
            );
            assert_eq!(p.m(), Some(100.));
        }
    }
    let separated = grid.select(
        vec![
            belt,
            parse("MULTILINESTRING((36 68,36 88),(36.75 88,36.75 68))"),
        ],
        OverlayOp::Intersection,
    );
    let Shape::MultiLineString(separated) = separated else {
        panic!("expected distinct clipped meridians")
    };
    let mut intervals = separated.iter().map(span).collect::<Vec<_>>();
    intervals.sort_unstable_by(|a, b| a.0.total_cmp(&b.0));
    assert_eq!(intervals, [(36., 72., 83.), (37., 72., 83.)]);
}
