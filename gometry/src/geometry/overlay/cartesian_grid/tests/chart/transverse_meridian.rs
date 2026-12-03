//! End-to-end Chart publication and re-entry for a periodic belt crossed by a meridian.

use super::*;
use crate::geographic::GeographicFrame;
use crate::geometry::relate::Loc;
use crate::geometry::{LineSeq, Polygon, Strictness, TopologyDomain};

struct Meridian {
    reversed: bool,
    metric: crate::crs::GeodesicMetric,
}

impl Meridian {
    fn new(reversed: bool) -> Self {
        Self {
            reversed,
            metric: crs84_metric(),
        }
    }

    fn run(&self, shapes: Vec<Shape>, op: OverlayOp, budget: u64) -> Result<GridOutcome<Shape>> {
        let access = || Ok(&self.metric);
        let context = SourceArcContext::new(
            TopologyDomain::Chart(GeographicFrame::crs84()),
            Some(&access),
        );
        let mut work = GridWork::new("Chart transverse period meridian", budget);
        GeographicGrid {
            size: (1., 1.),
            origin: (0., 0.),
            context: &context,
            work: &mut work,
        }
        .aggregate(&rows(shapes, &[]), op)
    }

    fn select(&self, shapes: Vec<Shape>, op: OverlayOp) -> Shape {
        ready(self.run(shapes, op, 500_000).unwrap())
    }

    fn belt(&self) -> Shape {
        let shell = if self.reversed {
            "POLYGON((0 70,-90 75,180 80,90 75,0 70))"
        } else {
            "POLYGON((0 70,90 75,180 80,-90 75,0 70))"
        };
        let inner = parse("POLYGON((0 81,90 86,180 84,-90 82,0 81))");
        self.select(vec![parse(shell), inner], OverlayOp::Difference)
    }

    fn wire(&self) -> Shape {
        parse(if self.reversed {
            "LINESTRING(36 88,36 68)"
        } else {
            "LINESTRING(36 68,36 88)"
        })
    }

    fn crossing(&self, belt: Shape) -> Vec<Shape> {
        let wire = self.wire();
        if self.reversed {
            vec![wire, belt]
        } else {
            vec![belt, wire]
        }
    }
}

fn probes() -> Shape {
    parse("MULTIPOINT((36 70),(36 76),(36 86),(37 70),(37 86))")
}

fn levels(line: &LineSeq) -> Vec<f64> {
    let mut ys = line
        .points()
        .map(|p| {
            assert_eq!(p.x, 36.0);
            p.y
        })
        .collect::<Vec<_>>();
    ys.sort_unstable_by(f64::total_cmp);
    ys
}

fn assert_middle(shape: &Shape) {
    let Shape::LineString(line) = shape else {
        panic!("expected the inside interval: {shape:?}");
    };
    assert_eq!(levels(line), [72.0, 83.0]);
}

fn members(shape: &Shape) -> &[Shape] {
    let Shape::GeometryCollection(parts) = shape else {
        panic!("expected belt plus exposed tails: {shape:?}");
    };
    parts.as_slice()
}

/// Separate one published belt from its exposed meridian intervals; reject any other member.
fn belt_and_tails(parts: &[Shape]) -> (&Polygon, Vec<Vec<f64>>) {
    let mut tails = Vec::new();
    let mut area = None;
    for part in parts {
        match part {
            Shape::LineString(seq) => tails.push(levels(seq)),
            Shape::MultiLineString(lines) => tails.extend(lines.iter().map(levels)),
            Shape::Polygon(region) => {
                assert!(area.replace(region).is_none());
                assert_eq!(region.holes().len(), 1);
            },
            Shape::Point(_)
            | Shape::MultiPoint(_)
            | Shape::MultiPolygon(_)
            | Shape::GeometryCollection(_)
            | Shape::Empty(..) => {
                panic!("unexpected synthetic or separate member {part:?}")
            },
            Shape::Extended(_) => unreachable!("test fixtures hold simple features only"),
        }
    }
    tails.sort_unstable_by(|a, b| a[0].total_cmp(&b[0]));
    (area.expect("one belt"), tails)
}

#[rstest::rstest]
#[case::authored(false)]
#[case::reversed(true)]
fn published_belt_and_tails_reenter_as_one_row(#[case] reversed: bool) {
    let source = Meridian::new(reversed);
    let frame = GeographicFrame::crs84();
    let operands = source.crossing(source.belt());
    let middle = source.select(operands.clone(), OverlayOp::Intersection);
    assert_middle(&middle);
    let union = source.select(operands, OverlayOp::Union);
    let parts = members(&union);
    let (region, tails) = belt_and_tails(parts);
    assert_eq!(tails, [vec![68.0, 72.0], vec![83.0, 88.0]]);
    let mut contacts = Vec::new();
    for ring in std::iter::once(region.shell().unwrap()).chain(region.holes()) {
        let stations = ring.coords().points().skip(1).collect::<Vec<_>>();
        assert_eq!(stations.len(), 5);
        assert!(
            stations
                .iter()
                .all(|p| p.x == p.x.round() && p.y == p.y.round())
        );
        contacts.extend(stations.iter().filter(|p| p.x == 36.0).map(|p| p.y));
    }
    contacts.sort_unstable_by(f64::total_cmp);
    assert_eq!(contacts, [72.0, 83.0]);
    assert_middle(&source.select(
        vec![Shape::Polygon(region.clone()), middle],
        OverlayOp::Intersection,
    ));
    let view = crate::geographic::ScalarGeographicView::try_new(frame, &union).unwrap();
    let chart =
        topology::ExactGeographicTopology::from_views(frame, std::iter::once(view)).unwrap();
    for (x, y, area, geometry) in [
        (36.0, 70.0, Loc::Exterior, Loc::Interior),
        (36.0, 76.0, Loc::Interior, Loc::Interior),
        (36.0, 86.0, Loc::Exterior, Loc::Interior),
        (37.0, 70.0, Loc::Exterior, Loc::Exterior),
        (37.0, 86.0, Loc::Exterior, Loc::Exterior),
    ] {
        let at = chart
            .locate_point(crate::geometry::Point::new_raw_xy(x, y))
            .unwrap();
        assert_eq!((at.area, at.geometry), (area, geometry));
    }
    let probes = probes();
    let shuffled = Shape::geometry_collection(parts.iter().rev().cloned().collect()).unwrap();
    for operands in [[union.clone(), probes.clone()], [probes, shuffled]] {
        // The intact union is one Boolean row; selecting its
        // leaves separately would drop each independent probe.
        let hit = source.select(Vec::from(operands), OverlayOp::Intersection);
        let Shape::MultiPoint(points) = hit else {
            panic!("expected three mixed-row probe hits: {hit:?}");
        };
        let mut ys = points
            .points()
            .map(|p| {
                assert_eq!(p.x, 36.0);
                p.y
            })
            .collect::<Vec<_>>();
        ys.sort_unstable_by(f64::total_cmp);
        assert_eq!(ys, [70.0, 76.0, 86.0]);
    }
    let round_trip = source.select(vec![union], OverlayOp::Union);
    let (_, reentered_tails) = belt_and_tails(members(&round_trip));
    assert_eq!(reentered_tails, tails);
}

#[rstest::rstest]
#[case::authored(false)]
#[case::reversed(true)]
fn detached_and_inward_tails_keep_their_source_authority(#[case] reversed: bool) {
    let source = Meridian::new(reversed);
    let frame = GeographicFrame::crs84();
    let union = source.select(source.crossing(source.belt()), OverlayOp::Union);
    let (region, _) = belt_and_tails(members(&union));
    let area = Shape::Polygon(region.clone());
    let probes = probes();
    let with_tail = |tail| {
        Shape::geometry_collection(vec![
            parse(tail),
            area.clone(),
            parse("LINESTRING(36 68,36 72)"),
        ])
        .unwrap()
    };
    // Snapping a detached source onto the rim still needs authority.
    let ordinary = |parts: &[Shape]| {
        overlay_all(
            parts,
            TopologyDomain::Chart(frame),
            OverlayOp::Intersection,
            Strictness::Strict,
        )
        .unwrap()
    };
    assert!(
        region
            .rings()
            .any(|ring| ring.coords().points().any(|p| p.x == 36. && p.y == 83.))
    );
    assert!(ordinary(&[area.clone(), parse("LINESTRING(36 83.25,36 88)")]).is_empty());
    assert_eq!(
        ordinary(&[area.clone(), parse("LINESTRING(36 83,36 88)")]),
        parse("POINT(36 83)")
    );
    let snap_only = with_tail("LINESTRING(36 83.25,36 88)");
    let backed = with_tail("LINESTRING(36 83,36 88)");
    let contact = parse("POINT(36 83)");
    for (candidate, oracle) in [
        (snap_only.clone(), backed.clone()),
        (snap_only.reverse().unwrap(), backed.reverse().unwrap()),
    ] {
        assert_eq!(
            source.select(
                vec![candidate.clone(), probes.clone()],
                OverlayOp::Intersection
            ),
            ordinary(&[oracle, probes.clone()])
        );
        let published = source.select(vec![candidate, contact.clone()], OverlayOp::Union);
        assert_eq!(ordinary(&[published.clone(), contact.clone()]), contact);
        assert_eq!(
            ordinary(&[published, parse("POINT(36 88)")]),
            parse("POINT(36 88)")
        );
    }
    // A true original inward tail is not an exterior-tail drawing.
    // The unchanged signed owner instead preserves its actual host:
    // the same-row belt absorbs it and the upper probe stays outside.
    let inward = with_tail("LINESTRING(36 83,36 80)");
    let result = source.select(vec![inward, probes], OverlayOp::Intersection);
    let Shape::MultiPoint(points) = result else {
        panic!("lower tail and belt probes only")
    };
    let mut hits = points.points().map(|p| (p.x, p.y)).collect::<Vec<_>>();
    hits.sort_unstable_by(|a, b| a.1.total_cmp(&b.1));
    assert_eq!(hits, [(36., 70.), (36., 76.)]);
}

#[rstest::rstest]
#[case::authored(false)]
#[case::reversed(true)]
fn snapped_endpoint_is_covered_without_an_upper_crossing(#[case] reversed: bool) {
    let source = Meridian::new(reversed);
    let belt = source.belt();
    let near = parse("LINESTRING(36 68,36 82.75)");
    // The snapped top endpoint is covered without becoming a
    // crossing; only the lower rim retains the original crossing.
    assert_middle(&source.select(vec![belt, near], OverlayOp::Intersection));
}

#[rstest::rstest]
#[case::authored(false)]
#[case::reversed(true)]
fn work_limit_rejects_mixed_and_original_rows(#[case] reversed: bool) {
    let source = Meridian::new(reversed);
    let belt = source.belt();
    let union = source.select(source.crossing(belt.clone()), OverlayOp::Union);
    for operands in [vec![union, probes()], vec![belt, source.wire()]] {
        assert!(matches!(
            source
                .run(operands, OverlayOp::Intersection, 40)
                .unwrap_err()
                .kind(),
            crate::error::ErrorKind::Geometry(GeometryErrorKind::GeographicGridWorkLimit { .. })
        ));
    }
}
