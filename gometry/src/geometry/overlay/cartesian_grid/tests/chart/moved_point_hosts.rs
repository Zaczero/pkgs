//! Moved point roots keep their closed incidences and occupied hosts on a periodic grid.

use std::borrow::Borrow;

use super::*;
use crate::geometry::Strictness;
use crate::geometry::relate::Loc;

fn caps() -> [Shape; 3] {
    [
        parse("POLYGON((0 70.25,90 78,180 78,-90 70.25,0 70.25))"),
        parse("POLYGON((0 74,90 74,180 74,-90 74,0 74))"),
        parse("POLYGON((0 82,90 82,180 82,-90 82,0 82))"),
    ]
}

const PROBES: [(f64, f64); 2] = [(20., 72.), (-110., 72.)];

fn joint_rows() -> Vec<Shape> {
    let [a, b, c] = caps();
    vec![
        a,
        b,
        c,
        parse("MULTIPOINT((20.4 71.99),(-110.4 71.99),(0 84))"),
    ]
}

fn unit_grid() -> impl Fn(Vec<Shape>, OverlayOp) -> Shape {
    let grid = ChartGridFixture::new("Chart moved periodic point hosts");
    move |shapes, op| ready(grid.run(shapes, op, 5_000_000).unwrap())
}

fn ordinary(shapes: &[impl Borrow<Shape>], op: OverlayOp) -> Shape {
    overlay::overlay_all(
        shapes,
        crate::geometry::TopologyDomain::Chart(crate::geographic::GeographicFrame::crs84()),
        op,
        Strictness::Strict,
    )
    .unwrap()
}

fn point_sites(shape: &Shape) -> Vec<(f64, f64)> {
    let mut sites = match shape {
        Shape::Point(p) => vec![(p.x, p.y)],
        Shape::MultiPoint(ps) => ps.points().map(|p| (p.x, p.y)).collect(),
        Shape::LineString(_)
        | Shape::MultiLineString(_)
        | Shape::Polygon(_)
        | Shape::MultiPolygon(_)
        | Shape::GeometryCollection(_)
        | Shape::Empty(..) => panic!("expected point-only selection: {shape:?}"),
        Shape::Extended(_) => unreachable!("test fixtures hold simple features only"),
    };
    sites.sort_unstable_by(|a, b| a.0.total_cmp(&b.0).then(a.1.total_cmp(&b.1)));
    sites
}

#[test]
fn marked_points_reenter_their_retained_cap() {
    let [a, b, c] = caps();
    let draw = unit_grid();
    let marks = parse(
        "MULTIPOINT((30.25 74),(0.25 72.25),(90.25 76.25),(0.25 80.25),(0.25 84.25),(90.25 70.25))",
    );
    let intersection = OverlayOp::Intersection;
    let union = OverlayOp::Union;
    assert_eq!(point_sites(&ordinary(&[&a, &b, &marks], intersection)), [
        (0.25, 80.25),
        (0.25, 84.25),
        (30.25, 74.)
    ]);
    let exclusive = [(0.25, 72.25), (90.25, 76.25)];
    assert_eq!(set_area_locations(&a)(&exclusive), [
        Loc::Interior,
        Loc::Exterior
    ]);
    assert_eq!(set_area_locations(&b)(&exclusive), [
        Loc::Exterior,
        Loc::Interior
    ]);
    assert_eq!(set_area_locations(&c)(&[(0.25, 80.25), (0.25, 84.25)]), [
        Loc::Exterior,
        Loc::Interior
    ]);
    let hit = draw(vec![marks.clone(), b.clone(), a.clone()], intersection);
    assert_eq!(point_sites(&hit), [(0., 80.), (0., 84.), (30., 74.)]);
    let all = draw(vec![c, marks, a.clone(), b.clone()], union);
    let Shape::GeometryCollection(parts) = all else {
        panic!("expected cap and detached exterior point");
    };
    let mut polygon = None;
    let mut points = Vec::new();
    for part in &parts {
        if matches!(part, Shape::Polygon(_)) {
            assert!(polygon.replace(part).is_none());
        } else {
            points.extend(point_sites(part));
        }
    }
    assert_eq!(points, [(90., 70.)]);
    let retained_cap = draw(vec![a, b], intersection);
    assert_eq!(point_sites(&draw(vec![retained_cap, hit], intersection)), [
        (0., 80.),
        (0., 84.),
        (30., 74.)
    ]);
    assert_eq!(
        set_area_locations(polygon.unwrap())(&[(0., 72.), (90., 76.)]),
        [Loc::Interior; 2]
    );
}

#[test]
fn each_single_root_repairs_only_its_longitude_interval() {
    let [a, b, c] = caps();
    let draw = unit_grid();
    let union = OverlayOp::Union;
    // Without either root in the input, the unedited drawing would absorb both.
    let original_union = ordinary(&[&a, &b, &c], union);
    let drawn_union = draw(vec![a.clone(), b.clone(), c.clone()], union);
    assert_eq!(
        set_area_locations(&original_union)(&[(20.4, 71.99), (-110.4, 71.99)]),
        [Loc::Exterior; 2]
    );
    assert_eq!(
        set_area_locations(&drawn_union)(&PROBES),
        [Loc::Interior; 2]
    );
    // Each single repair leaves the other disjoint longitude interval unchanged.
    for (wkt, expected) in [
        ("POINT(20.4 71.99)", [Loc::Exterior, Loc::Interior]),
        ("POINT(-110.4 71.99)", [Loc::Interior, Loc::Exterior]),
    ] {
        let result = draw(vec![a.clone(), b.clone(), c.clone(), parse(wkt)], union);
        let Shape::GeometryCollection(parts) = result else {
            panic!("expected a cap and detached root for {wkt}");
        };
        let cap = parts
            .iter()
            .find(|p| matches!(p, Shape::Polygon(_)))
            .unwrap();
        assert_eq!(set_area_locations(cap)(&PROBES), expected);
    }
}

#[test]
fn closed_contact_keeps_the_measured_pin_for_both_cap_directions() {
    let [a, b, c] = caps();
    let draw = unit_grid();
    let intersection = OverlayOp::Intersection;
    let union = OverlayOp::Union;
    // The detached root snaps to B's boundary; Union alone would hide the contact.
    assert_eq!(set_area_locations(&b)(&[(24.25, 73.75), (24., 74.)]), [
        Loc::Exterior,
        Loc::Boundary
    ]);
    let root = parse("POINT(24.25 73.75)");
    let measured = parse("POINT ZM(24.25 73.75 201 303)");
    let measured_pin = parse("POINT ZM(24 74 201 303)");
    for (cap_a, cap_b) in [
        (a.clone(), b.clone()),
        (a.reverse().unwrap(), b.reverse().unwrap()),
    ] {
        let forced = draw(
            vec![measured.clone(), cap_b.clone(), cap_a.clone()],
            intersection,
        );
        assert_eq!(forced, measured_pin);
        let pin_probe = parse("POINT(24 74)");
        assert_eq!(ordinary(&[&forced, &pin_probe], intersection), measured_pin);
        assert!(draw(vec![measured.clone(), cap_b.clone()], OverlayOp::Difference).is_empty());
        let selected = draw(vec![cap_a, cap_b, c.clone(), root.clone()], union);
        assert_eq!(ordinary(&[&selected, &pin_probe], intersection), pin_probe);
    }
    assert!(draw(vec![a.clone(), b.clone(), c.clone(), root], intersection).is_empty());
    // The two A/B crossings keep their own positions; the scalar
    // supplies only an independent closed contact with the flat B rim.
    let fixed_a = parse("POLYGON((0 70,44 74,90 78,180 78,-134 74,-90 70,0 70))");
    let fixed_b = parse("POLYGON((0 74,24 74,44 74,90 74,180 74,-134 74,-90 74,0 74))");
    let pin = parse("POINT(24 74)");
    assert_eq!(set_area_locations(&a)(&[(24.25, 73.75)]), [Loc::Interior]);
    assert_eq!(set_area_locations(&c)(&[(24.25, 73.75)]), [Loc::Exterior]);
    assert_eq!(set_area_locations(&fixed_a)(&[(24., 74.)]), [Loc::Interior]);
    assert_eq!(set_area_locations(&fixed_b)(&[(24., 74.)]), [Loc::Boundary]);
    assert!(ordinary(&[b, parse("POINT(24.25 73.75)")], intersection).is_empty());
    assert_eq!(
        ordinary(&[fixed_a, fixed_b, pin.clone()], intersection),
        pin
    );
}

#[test]
fn joint_union_keeps_both_roots_exterior_on_reentry() {
    let draw = unit_grid();
    let rows_with_probe = joint_rows();
    let intersection = OverlayOp::Intersection;
    let union = OverlayOp::Union;
    let recovered = draw(rows_with_probe.clone(), union);
    let Shape::GeometryCollection(parts) = recovered else {
        panic!("the recovered union preserves the detached point");
    };
    let mut caps = parts.iter().filter(|p| matches!(p, Shape::Polygon(_)));
    let cap = caps.next().expect("one recovered cap");
    assert!(caps.next().is_none());
    let locate = set_area_locations(cap);
    assert_eq!(locate(&PROBES), [Loc::Exterior; 2]);
    // These are the first certified bends, not just bends on a compatible side.
    // A flat edit from the A/B crossing to (-129,74) also leaves the west
    // probe outside A, but would create a new shared interval on B's rim.
    assert_eq!(locate(&[(3., 71.), (-119., 73.), (-129., 74.)]), [
        Loc::Boundary,
        Loc::Boundary,
        Loc::Interior,
    ]);
    let points = parts
        .iter()
        .filter(|p| !matches!(p, Shape::Polygon(_)))
        .flat_map(point_sites)
        .collect::<Vec<_>>();
    assert_eq!(points.len(), 2);
    assert!(PROBES.iter().all(|probe| points.contains(probe)));
    let reuse = draw(
        vec![cap.clone(), parse("MULTIPOINT((20 72),(-110 72),(0 84))")],
        intersection,
    );
    assert_eq!(point_sites(&reuse), [(0., 84.)]);
    let error = ChartGridFixture::new("Chart moved periodic host refusal")
        .run(rows_with_probe, union, 40)
        .unwrap_err();
    assert!(matches!(
        error.kind(),
        crate::error::ErrorKind::Geometry(
            crate::geometry::GeometryErrorKind::GeographicGridWorkLimit { .. }
        )
    ));
}

#[test]
fn joint_intersection_selects_only_the_common_interior_point() {
    let draw = unit_grid();
    let rows = joint_rows();
    let intersection = OverlayOp::Intersection;
    assert_eq!(point_sites(&ordinary(&rows, intersection)), [(0., 84.)]);
    assert_eq!(point_sites(&draw(rows, intersection)), [(0., 84.)]);
}
