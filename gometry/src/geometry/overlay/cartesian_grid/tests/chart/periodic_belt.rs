//! Chart belts with two real boundaries, scalar re-entry and signed-seam incidence.

use super::*;
use crate::geometry::relate::Loc;
use crate::geometry::{Point, Strictness};

const OUTER: &str = "POLYGON((0 70,90 75,180 80,-90 75,0 70))";
const REVERSED_OUTER: &str = "POLYGON((0 70,-90 75,180 80,90 75,0 70))";
const SHIFTED_OUTER: &str = "POLYGON((0 70.25,90 75.25,180 80.25,-90 75.25,0 70.25))";
const INNER: &str = "POLYGON((0 81,90 82,180 84,-90 82,0 81))";
const REVERSED_INNER: &str = "POLYGON((0 81,-90 82,180 84,90 82,0 81))";
const TOO_CLOSE: &str = "POLYGON((0 84,90 82,180 80.375,-90 82,0 84))";

fn fixture() -> ChartGridFixture {
    ChartGridFixture::new("Chart periodic belt")
}

#[rstest::rstest]
#[case::authored(OUTER, INNER)]
#[case::reversed(REVERSED_OUTER, REVERSED_INNER)]
#[case::shifted_outer(SHIFTED_OUTER, INNER)]
fn real_boundaries_survive_scalar_reentry(#[case] outer: &str, #[case] inner: &str) {
    let grid = fixture();
    let frame = grid.frame();
    let domain = grid.domain();
    // Both alternate presentations must match the unshifted ordinary reference.
    let ordinary = overlay_all(
        &[parse(OUTER), parse(INNER)],
        domain,
        OverlayOp::Difference,
        Strictness::Strict,
    )
    .unwrap();
    let ordinary_at = exact_area_locator(frame, &ordinary);
    let belt = grid.select(vec![parse(outer), parse(inner)], OverlayOp::Difference);
    let Shape::Polygon(region) = &belt else {
        panic!("expected one belt: {belt:?}");
    };
    assert_eq!(region.holes().len(), 1);
    let mut station_latitudes = std::iter::once(region.shell().unwrap())
        .chain(region.holes())
        .map(|ring| {
            ring.coords()
                .points()
                .skip(1)
                .map(|p| {
                    assert_eq!(p.x, p.x.round());
                    p.y
                })
                .collect::<Vec<_>>()
        })
        .collect::<Vec<_>>();
    for ring in &mut station_latitudes {
        ring.sort_unstable_by(f64::total_cmp);
    }
    station_latitudes.sort_unstable_by(|a, b| a[0].total_cmp(&b[0]));
    assert_eq!(station_latitudes, [vec![70.0, 75.0, 75.0, 80.0], vec![
        81.0, 82.0, 82.0, 84.0
    ]]);
    let belt_at = exact_area_locator(frame, &belt);
    // Check scalar overlay re-entry as well as exact point location.
    for (x, y) in [
        (0.0, 68.0),
        (0.0, 78.0),
        (0.0, 86.0),
        (0.0, 70.0),
        (0.0, 81.0),
        (-180.0, 82.0),
        (180.0, 82.0),
        (90.0, 82.0),
        (90.0, 75.0),
        (45.0, 74.0),
        (170.0, 79.0),
        (-90.0, 80.0),
        (0.0, 90.0),
        (0.0, -90.0),
    ] {
        let p = crate::geometry::Point::new_raw_xy(x, y);
        let expected = ordinary_at(p);
        assert_eq!(belt_at(p), expected, "({x},{y})");
        let probe = Shape::Point(p);
        let selected = grid.select(vec![probe, belt.clone()], OverlayOp::Intersection);
        if expected == Loc::Exterior {
            assert!(selected.is_empty(), "({x},{y})");
        } else {
            assert!(
                matches!(selected,Shape::Point(q) if q.y == p.y && (q.x == p.x || q.x.abs() == 180.0 && p.x.abs() == 180.0)),
                "({x},{y}): {selected:?}"
            );
        }
    }
}

#[test]
fn authored_cut_station_survives_scalar_reentry() {
    let grid = fixture();
    // This is the longitude of the synthetic cut in the unmarked
    // fixture, but here it is an authored station on the lower ring.
    let authored = parse("POLYGON((0 70,90 75,180 80,-135 77,-90 74,0 70))");
    let p = crate::geometry::Point::new_raw_xy(-135.0, 77.0);
    let marked = grid.select(vec![authored, parse(INNER)], OverlayOp::Difference);
    let Shape::Polygon(region) = &marked else {
        panic!("missing marked belt");
    };
    assert!(
        std::iter::once(region.shell().unwrap())
            .chain(region.holes())
            .any(|ring| ring.coords().points().any(|q| q == p))
    );
    assert_eq!(
        grid.select(vec![marked, Shape::Point(p)], OverlayOp::Intersection),
        Shape::Point(p)
    );
}

#[test]
fn ordinary_open_and_sewn_pinch_have_distinct_hosts() {
    let frame = crate::geographic::GeographicFrame::crs84();
    let domain = crate::geometry::TopologyDomain::Chart(frame);
    let ordinary_op = |parts: &[Shape], op| overlay_all(parts, domain, op, Strictness::Strict);
    let a = parse(SHIFTED_OUTER);
    let b = parse(TOO_CLOSE);
    let d = OverlayOp::Difference;
    let i = OverlayOp::Intersection;
    let old = ordinary_op(&[a.clone(), b.clone()], d).unwrap();
    let at = Point::new_raw_xy;
    let a_at = exact_area_locator(frame, &a);
    let b_at = exact_area_locator(frame, &b);
    let old_at = exact_area_locator(frame, &old);
    for x in [-180., 180.] {
        assert_eq!(a_at(at(x, 80.3125)), Loc::Interior);
        assert_eq!(b_at(at(x, 80.3125)), Loc::Exterior);
        assert_eq!(old_at(at(x, 80.3125)), Loc::Interior);
    }
    for x in [-170., 170.] {
        assert_eq!(old_at(at(x, 79.875)), Loc::Interior);
    }
    // Follow only the two selected source boundaries: lower chain
    // eastbound and upper westbound, meeting at the mandatory pinch.
    let Shape::Polygon(walk) =
        parse("POLYGON((180 80,-90 75,0 70,90 75,180 80,90 82,0 84,-90 82,180 80))")
    else {
        unreachable!()
    };
    let sewn = Shape::Polygon(crate::geometry::Polygon::surface(
        SurfaceRing::new(walk.shell().unwrap().clone(), SurfaceSide::Left),
        Vec::new(),
    ));
    let sewn_at = exact_area_locator(frame, &sewn);
    for (x, y, host) in [
        (0., 77., Loc::Interior),
        (-170., 79.875, Loc::Interior),
        (170., 79.875, Loc::Interior),
        (180., 80., Loc::Boundary),
        (0., 85., Loc::Exterior),
        (0., 69., Loc::Exterior),
    ] {
        assert_eq!(sewn_at(at(x, y)), host);
        let hit = ordinary_op(&[sewn.clone(), Shape::Point(at(x, y))], i).unwrap();
        assert_eq!(hit.is_empty(), host == Loc::Exterior);
    }
}

#[rstest::rstest]
#[case::union(OverlayOp::Union)]
#[case::intersection(OverlayOp::Intersection)]
#[case::difference(OverlayOp::Difference)]
fn near_pinch_preserves_selected_faces_and_both_signed_aliases(#[case] op: OverlayOp) {
    let grid = fixture();
    let domain = grid.domain();
    let ordinary_op = |parts: &[Shape], op| overlay_all(parts, domain, op, Strictness::Strict);
    let a = parse(SHIFTED_OUTER);
    let b = parse(TOO_CLOSE);
    let fixed_a = parse(OUTER);
    let fixed_b = parse("POLYGON((0 84,90 82,180 80,-90 82,0 84))");
    let at = Point::new_raw_xy;
    let i = OverlayOp::Intersection;
    let expected = ordinary_op(&[fixed_a, fixed_b], op).unwrap();
    for parts in [vec![a.clone(), b.clone()], vec![
        a.reverse().unwrap(),
        b.reverse().unwrap(),
    ]] {
        let actual = grid.select(parts, op);
        assert!(
            ordinary_op(
                &[actual.clone(), expected.clone()],
                OverlayOp::SymmetricDifference
            )
            .unwrap()
            .is_empty(),
            "{op:?}: {actual:?}"
        );
        for x in [-180., 180.] {
            assert!(
                !ordinary_op(&[actual.clone(), Shape::Point(at(x, 80.))], i)
                    .unwrap()
                    .is_empty()
            );
        }
        let Shape::Polygon(published) = actual else {
            panic!("one selected component")
        };
        assert!(
            published
                .rings()
                .flat_map(|r| r.coords().points())
                .all(|p| p.x.fract() == 0. && p.y.fract() == 0.)
        );
    }
}

#[test]
fn true_seam_crossing_cannot_collapse_to_a_tangent() {
    let grid = fixture();
    let frame = grid.frame();
    let domain = grid.domain();
    let a = parse(SHIFTED_OUTER);
    let at = Point::new_raw_xy;
    let d = OverlayOp::Difference;
    for (height, seam_host) in [(80.125, Loc::Exterior), (80.625, Loc::Interior)] {
        let neighbor = parse(&format!("POLYGON((0 84,90 82,180 {height},-90 82,0 84))"));
        let belt = overlay_all(
            &[a.clone(), neighbor.clone()],
            domain,
            d,
            Strictness::Strict,
        )
        .unwrap();
        assert_eq!(
            exact_area_locator(frame, &belt)(at(180., 80.3125)),
            seam_host
        );
        let selected = grid.run(vec![a.clone(), neighbor], d, 500_000).unwrap();
        if seam_host == Loc::Exterior {
            assert!(
                matches!(selected, GridOutcome::Unresolved(_)),
                "cannot replace the original crossings by a tangent"
            );
        } else {
            assert_eq!(
                exact_area_locator(frame, &ready(selected))(at(180., 80.5)),
                Loc::Interior
            );
        }
    }
}

#[test]
fn two_real_boundaries_charge_the_work_limit() {
    let grid = fixture();
    assert!(matches!(
        grid.run(vec![parse(OUTER), parse(INNER)], OverlayOp::Difference, 40)
            .unwrap_err()
            .kind(),
        crate::error::ErrorKind::Geometry(
            crate::geometry::GeometryErrorKind::GeographicGridWorkLimit { .. }
        )
    ));
}
