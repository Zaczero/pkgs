//! Only an original point on a periodic rim authorizes its station in the published belt.

use super::*;
use crate::geometry::{Point, Strictness};

const OUTER: &str = "POLYGON((0 70,90 75,180 80,-90 75,0 70))";
const REVERSED: &str = "POLYGON((0 70,-90 75,180 80,90 75,0 70))";
const INNER: &str = "POLYGON((0 81,90 82,180 84,-90 82,0 81))";

const WEST: Point = Point::new_raw_xy(36.0, 72.0);

fn fixture() -> ChartGridFixture {
    ChartGridFixture::new("Chart periodic point splits")
}

fn has_station(shape: &Shape) -> bool {
    let Shape::Polygon(region) = shape else {
        panic!("expected one belt: {shape:?}");
    };
    assert_eq!(region.holes().len(), 1);
    std::iter::once(region.shell().unwrap())
        .chain(region.holes())
        .flat_map(|r| r.coords().points())
        .any(|q| q == WEST)
}

/// The west root is originally on the rim; the snapped east root remains an interior point.
fn check_distinct_roots(shape: &Shape) {
    assert!(has_station(shape));
    let locate = exact_area_locator(crate::geographic::GeographicFrame::crs84(), shape);
    assert_eq!(locate(WEST), relate::Loc::Boundary);
    assert_eq!(locate(Point::new_raw_xy(126., 77.)), relate::Loc::Interior);
}

#[test]
fn ordinary_words_distinguish_backed_stations_from_interior_points() {
    let frame = crate::geographic::GeographicFrame::crs84();
    let domain = crate::geometry::TopologyDomain::Chart(frame);
    let p = WEST;
    let point = Shape::Point(p);
    let ordinary = overlay_all(
        &[parse(OUTER), parse(INNER)],
        domain,
        OverlayOp::Difference,
        Strictness::Strict,
    )
    .unwrap();
    {
        let locate = exact_area_locator(frame, &ordinary);
        assert_eq!(locate(p), relate::Loc::Boundary);
        assert_eq!(
            locate(Point::new_raw_xy(36.0, 72.25)),
            relate::Loc::Interior
        );
        assert_eq!(
            locate(Point::new_raw_xy(126., 77.25)),
            relate::Loc::Interior
        );
        assert_eq!(locate(Point::new_raw_xy(126., 77.)), relate::Loc::Boundary);
    }
    // This is a distinct strict point-host repair, not authority to
    // identify the independently authored point with the rim. The
    // original lower carrier visits (8,70); its backed word places the
    // snapped point strictly inside with no new boundary incidence.
    let backed =
        parse("POLYGON((0 70,8 70,90 75,180 80,-90 75,0 70),(0 81,-90 82,-180 84,90 82,0 81))");
    assert_eq!(exact_area_locator(frame, &backed)(p), relate::Loc::Interior);
    assert_eq!(
        overlay_all(
            &[backed, point.clone()],
            domain,
            OverlayOp::Intersection,
            Strictness::Strict
        )
        .unwrap(),
        point
    );
    let backed = parse(
        "POLYGON((0 70,36 72,90 75,91 75,180 80,-90 75,0 70),(0 81,-90 82,-180 84,90 82,0 81))",
    );
    check_distinct_roots(&backed);
}

#[rstest::rstest]
#[case::authored(OUTER)]
#[case::reversed(REVERSED)]
fn published_belt_retains_only_original_point_stations(#[case] source: &str) {
    let grid = fixture();
    let frame = grid.frame();
    let p = WEST;
    let point = Shape::Point(p);
    let other = parse("POINT(126 77)");
    let coincides_only_after_snap = parse("POINT(36 72.25)");
    let unrelated_no_proof = parse("POINT(126 77.25)");
    assert_eq!(
        grid.select(vec![parse(source), point.clone()], OverlayOp::Intersection),
        point
    );
    if source == OUTER {
        assert!(matches!(
            grid.run(
                vec![parse(OUTER), point.clone()],
                OverlayOp::Intersection,
                40
            )
            .unwrap_err()
            .kind(),
            crate::error::ErrorKind::Geometry(
                crate::geometry::GeometryErrorKind::GeographicGridWorkLimit { .. }
            )
        ));
    }
    let belt = grid.select(vec![parse(source), parse(INNER)], OverlayOp::Difference);
    assert!(!has_station(&belt));
    assert_eq!(
        grid.select(vec![point.clone(), belt.clone()], OverlayOp::Intersection),
        point
    );
    let marked = grid.select(vec![belt.clone(), point.clone()], OverlayOp::Union);
    assert!(has_station(&marked));
    assert_eq!(
        grid.select(vec![marked, point.clone()], OverlayOp::Intersection),
        point
    );
    assert!(has_station(&grid.select(
        vec![belt.clone(), point.clone(), other],
        OverlayOp::Union
    )));
    assert_eq!(
        grid.select(
            vec![belt.clone(), coincides_only_after_snap.clone()],
            OverlayOp::Intersection
        ),
        point
    );
    let strict = grid.select(
        vec![belt.clone(), coincides_only_after_snap],
        OverlayOp::Union,
    );
    assert!(!has_station(&strict));
    assert_eq!(exact_area_locator(frame, &strict)(p), relate::Loc::Interior);
    // The east root is originally interior, whereas the west root
    // really is on the carrier. A backed east-only bend can retain
    // both memberships without treating the east root as a station.
    let selected = grid
        .run(
            vec![belt.clone(), point, unrelated_no_proof.clone()],
            OverlayOp::Union,
            500_000,
        )
        .unwrap();
    assert!(matches!(selected, GridOutcome::Ready(_)), "{selected:?}");
    check_distinct_roots(&ready(selected));
    assert_eq!(
        grid.select(vec![belt, unrelated_no_proof], OverlayOp::Intersection),
        parse("POINT(126 77)")
    );
}

#[test]
fn snapped_interior_root_keeps_its_fields_without_becoming_a_station() {
    let grid = fixture();
    let measured = parse(
        "POLYGON ZM((0 70 11 100,90 75 11 100,180 80 11 100,-90 75 11 100,0 70 11 100),(0 81 22 200,-90 82 22 200,-180 84 22 200,90 82 22 200,0 81 22 200))",
    );
    let mark = parse("POINT ZM(36 72.25 777 600)");
    let retained = parse("POINT ZM(36 72 777 600)");
    assert_eq!(
        grid.select(
            vec![measured.clone(), mark.clone()],
            OverlayOp::Intersection
        ),
        retained
    );
    let drawn = grid.select(vec![measured, mark], OverlayOp::Union);
    assert!(!has_station(&drawn));
    let probe = overlay_all_with_metric(
        &[drawn.clone(), parse("POINT(1 70)")],
        grid.domain(),
        OverlayOp::Intersection,
        Strictness::Lenient,
        &|| Ok(&grid.metric),
    )
    .unwrap();
    assert_eq!(probe, parse("POINT ZM(1 70 11 100)"));
    assert_eq!(
        exact_area_locator(grid.frame(), &drawn)(WEST),
        relate::Loc::Interior
    );
}
