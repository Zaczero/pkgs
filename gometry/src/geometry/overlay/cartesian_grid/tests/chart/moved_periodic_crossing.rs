//! Crossing periodic caps keep their selected bands, snapped contacts and field stations on re-entry.

use super::*;
use crate::geographic::GeographicFrame;
use crate::geometry::relate::Loc;
use crate::geometry::{Point, Strictness, TopologyDomain};

const RISING: &str = "POLYGON((0 70.25,90 78,180 78,-90 70.25,0 70.25))";
const REVERSED_RISING: &str = "POLYGON((0 70.25,-90 70.25,180 78,90 78,0 70.25))";
const FLAT: &str = "POLYGON((0 74,90 74,180 74,-90 74,0 74))";
const REVERSED_FLAT: &str = "POLYGON((0 74,-90 74,180 74,90 74,0 74))";
const DISJOINT: &str = "POLYGON((0 82,90 82,180 82,-90 82,0 82))";
const PLATEAU: &str = "POLYGON((0 78.25,90 78.25,170 78.25,-90 78.25,0 78.25))";

struct CrossingGrid(crate::crs::GeodesicMetric);

impl CrossingGrid {
    fn run(&self, shapes: Vec<Shape>, op: OverlayOp, budget: u64) -> Result<GridOutcome<Shape>> {
        let access = || Ok(&self.0);
        let context = SourceArcContext::new(
            TopologyDomain::Chart(GeographicFrame::crs84()),
            Some(&access),
        );
        let input = rows(shapes, &[]);
        let mut work = GridWork::new("Chart moved periodic crossing", budget);
        GeographicGrid {
            size: (1., 1.),
            origin: (0., 0.),
            context: &context,
            work: &mut work,
        }
        .aggregate(&input, op)
    }
}

fn ordinary(shapes: &[Shape], op: OverlayOp) -> Shape {
    overlay::overlay_all(
        shapes,
        TopologyDomain::Chart(GeographicFrame::crs84()),
        op,
        Strictness::Strict,
    )
    .unwrap()
}

fn locations(shape: &Shape) -> impl Fn(&[(f64, f64)]) -> Vec<Loc> + use<> {
    let frame = GeographicFrame::crs84();
    let view = crate::geographic::ScalarGeographicView::try_new(frame, shape).unwrap();
    let topology =
        topology::ExactGeographicTopology::from_views_as_set(frame, std::iter::once(view)).unwrap();
    move |xy| {
        xy.iter()
            .map(|&(x, y)| topology.locate_point(Point::new_raw_xy(x, y)).unwrap().area)
            .collect::<Vec<_>>()
    }
}

const PROBES: [(f64, f64); 5] = [(0., 72.), (90., 76.), (0., 80.), (90., 70.), (0., 84.)];
const PLATEAU_PROBES: [(f64, f64); 5] = [(0., 72.), (90., 76.), (0., 76.), (0., 79.), (135., 78.)];

#[rstest::rstest]
#[case::union(OverlayOp::Union, [Loc::Interior, Loc::Interior, Loc::Interior, Loc::Exterior, Loc::Interior])]
#[case::intersection(OverlayOp::Intersection, [Loc::Exterior, Loc::Exterior, Loc::Interior, Loc::Exterior, Loc::Interior])]
fn switched_cap(#[case] op: OverlayOp, #[case] expected: [Loc; 5]) {
    let grid = CrossingGrid(crs84_metric());
    let a = parse(RISING);
    let b = parse(FLAT);
    let boundary = Loc::Boundary;
    let outside = Loc::Exterior;
    let marks = [(44., 74.), (-134., 74.)];
    {
        let locate = locations(&ordinary(&[a.clone(), b.clone()], op));
        assert_eq!(locate(&PROBES), expected);
        assert_eq!(
            locate(&marks),
            if op == OverlayOp::Union {
                [boundary; 2]
            } else {
                [outside; 2]
            }
        );
    }
    for pair in [[a, b], [parse(REVERSED_FLAT), parse(REVERSED_RISING)]] {
        let shape = ready(grid.run(pair.into(), op, 750_000).unwrap());
        {
            let locate = locations(&shape);
            assert_eq!(locate(&PROBES), expected);
            assert_eq!(locate(&marks), [boundary; 2]);
        }
        let Shape::Polygon(poly) = &shape else {
            panic!("expected a switched cap");
        };
        let sites = poly
            .shell()
            .unwrap()
            .coords()
            .points()
            .skip(1)
            .map(|p| (p.x, p.y))
            .collect::<Vec<_>>();
        assert_eq!(sites.len(), 6);
        assert!(marks.iter().all(|p| sites.contains(p)));
        assert!(
            sites
                .iter()
                .all(|&(x, y)| x.fract() == 0. && y.fract() == 0.)
        );
        let reuse = ready(
            grid.run(
                vec![shape, parse("MULTIPOINT((44 74),(-134 74),(0 80),(90 70))")],
                OverlayOp::Intersection,
                750_000,
            )
            .unwrap(),
        );
        let Shape::MultiPoint(points) = reuse else {
            panic!("expected all three supported probes");
        };
        let actual = points.points().map(|p| (p.x, p.y)).collect::<Vec<_>>();
        assert_eq!(actual.len(), 3);
        assert!(
            marks
                .into_iter()
                .chain([(0., 80.)])
                .all(|p| actual.contains(&p))
        );
    }
}

#[test]
fn disjoint_cap_xor() {
    let grid = CrossingGrid(crs84_metric());
    let inside = Loc::Interior;
    let outside = Loc::Exterior;
    let triple = [parse(RISING), parse(FLAT), parse(DISJOINT)];
    let op = OverlayOp::SymmetricDifference;
    let expected = [inside, inside, outside, outside, inside];
    assert_eq!(locations(&ordinary(&triple, op))(&PROBES), expected);
    assert_eq!(
        locations(&ready(grid.run(triple.into(), op, 750_000).unwrap()))(&PROBES),
        expected
    );
}

#[test]
fn third_cap_plateau() {
    let grid = CrossingGrid(crs84_metric());
    let a = parse(RISING);
    let b = parse(FLAT);
    let plateau = parse(PLATEAU);
    let [inside, outside, boundary] = [Loc::Interior, Loc::Exterior, Loc::Boundary];
    for (op, expected) in [
        (OverlayOp::Union, [inside, inside, inside, inside, inside]),
        (OverlayOp::Intersection, [
            outside, outside, outside, inside, boundary,
        ]),
        (OverlayOp::Difference, [
            inside, outside, outside, outside, outside,
        ]),
        (OverlayOp::SymmetricDifference, [
            inside, inside, outside, inside, inside,
        ]),
    ] {
        assert_eq!(
            locations(&ready(
                grid.run(vec![a.clone(), b.clone(), plateau.clone()], op, 750_000)
                    .unwrap()
            ))(&PLATEAU_PROBES),
            expected
        );
    }
}

#[test]
fn retained_plateau_stations() {
    let grid = CrossingGrid(crs84_metric());
    let [inside, outside, boundary] = [Loc::Interior, Loc::Exterior, Loc::Boundary];
    let measured_a =
        "POLYGON ZM((0 70.25 0 100,90 78 90 100,180 78 180 100,-90 70.25 270 100,0 70.25 0 100))";
    let measured_a_rev =
        "POLYGON ZM((0 70.25 0 100,-90 70.25 270 100,-180 78 180 100,90 78 90 100,0 70.25 0 100))";
    let measured_b =
        "POLYGON ZM((0 74 800 900,90 74 800 900,180 74 800 900,-90 74 800 900,0 74 800 900))";
    let measured_b_rev =
        "POLYGON ZM((0 74 800 900,-90 74 800 900,-180 74 800 900,90 74 800 900,0 74 800 900))";
    let measured_p = "POLYGON ZM((0 78.25 100 100,90 78.25 190 100,170 78.25 270 100,-90 78.25 370 100,0 78.25 100 100))";
    let measured_p_rev = "POLYGON ZM((0 78.25 100 100,-90 78.25 370 100,170 78.25 270 100,90 78.25 190 100,0 78.25 100 100))";
    for inputs in [[measured_a, measured_b, measured_p], [
        measured_p_rev,
        measured_b_rev,
        measured_a_rev,
    ]] {
        let cap = ready(
            grid.run(inputs.map(parse).into(), OverlayOp::Intersection, 750_000)
                .unwrap(),
        );
        assert_eq!(locations(&cap)(&PLATEAU_PROBES), [
            outside, outside, outside, inside, boundary
        ]);
        for (probe, z) in [("POINT(170 78)", 220.), ("POINT(180 78)", 230.)] {
            let Shape::Point(p) = ready(
                grid.run(
                    vec![cap.clone(), parse(probe)],
                    OverlayOp::Intersection,
                    750_000,
                )
                .unwrap(),
            ) else {
                panic!("retained physical plateau station")
            };
            assert_eq!(p.m(), Some(100.));
            assert!((p.z().unwrap() - z).abs() < 1e-10);
        }
    }
}

#[test]
fn distinct_lobes_with_equal_membership() {
    let grid = CrossingGrid(crs84_metric());
    let inside = Loc::Interior;
    let outside = Loc::Exterior;
    // Distinct open lobes can have identical row membership. They
    // remain separate even when the larger gap runs through the seam.
    let twice = parse("POLYGON((0 70.25,90 78,180 78,-135 70.25,-90 77,-45 70.25,0 70.25))");
    let lobes = ready(
        grid.run(
            vec![twice, parse(FLAT), parse(PLATEAU)],
            OverlayOp::Difference,
            750_000,
        )
        .unwrap(),
    );
    let Shape::MultiPolygon(parts) = &lobes else {
        panic!("the two A-only gaps must not be identified by equal row labels")
    };
    assert_eq!(parts.iter().count(), 2);
    assert_eq!(
        locations(&lobes)(&[(0., 72.), (-135., 72.), (-90., 72.), (90., 76.)]),
        [inside, inside, outside, outside]
    );
}

#[test]
fn switched_cap_enforces_work_limit() {
    let grid = CrossingGrid(crs84_metric());
    assert!(matches!(
        grid.run(vec![parse(RISING), parse(FLAT)], OverlayOp::Union, 40)
            .unwrap_err()
            .kind(),
        crate::error::ErrorKind::Geometry(
            crate::geometry::GeometryErrorKind::GeographicGridWorkLimit { .. }
        )
    ));
}
