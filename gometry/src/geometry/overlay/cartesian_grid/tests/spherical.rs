//! Spherical grid reconstruction on original arcs and occupied regions.

use super::*;
use crate::geometry::topology::{spherical_overlay, spherical_relate, spherical_validity};
use crate::geometry::types::SurfaceSide;

#[test]
fn spherical_grid_held_periodic_point_alias_has_writable_site() {
    use crate::geographic::{AngularFactor, GeographicAxisOrientation, GeographicFrame};
    use crate::geometry::TopologyDomain;
    let frame = GeographicFrame::try_new_with_orientation(
        AngularFactor::try_new("grad", std::f64::consts::PI / 200.).unwrap(),
        AngularFactor::try_new("held latitude", 0.0156).unwrap(),
        std::f64::consts::FRAC_PI_4,
        GeographicAxisOrientation::from_axis_directions(false, true),
    )
    .unwrap();
    let context =
        SourceArcContext::<crate::crs::GeodesicMetric>::new(TopologyDomain::Spherical(frame), None);
    let a = parse("POINT ZM(410 4 12 7)");
    let b = parse("POINT ZM(10 4 24 7)");
    let expected = parse("POINT ZM(10 4 18 7)");
    let op = OverlayOp::Intersection;
    assert!(
        topology::spherical_relate(&a, &b, frame)
            .unwrap()
            .is_equal_topo()
    );
    assert_eq!(
        topology::spherical_overlay(&[&a, &b], op, false, &context).unwrap(),
        expected
    );
    let run = |input, origin| {
        let mut work = GridWork::new("held periodic point alias", 1_000_000);
        GeographicGrid {
            size: (3., 1.),
            origin,
            context: &context,
            work: &mut work,
        }
        .aggregate(&rows(input, &[]), op)
        .unwrap()
    };
    // 10 = 1 + 3*3 is writable; the authored 410 is not on this lattice.
    for pair in [vec![a.clone(), b.clone()], vec![b.clone(), a.clone()]] {
        assert_eq!(ready(run(pair, (1., 0.))), expected);
    }
    assert!(matches!(
        run(vec![a, b], (1.25, 0.)),
        GridOutcome::Unresolved(_)
    ));
}

#[test]
fn spherical_grid_held_boundaryless_quotient_points_keep_literal_fields() {
    use crate::geographic::{AngularFactor, GeographicAxisOrientation, GeographicFrame};
    use crate::geometry::TopologyDomain;
    let scale = AngularFactor::try_new("custom grad scale", 0.0156).unwrap();
    let grad = AngularFactor::try_new("grad", std::f64::consts::PI / 200.).unwrap();
    assert!(scale.recognized_period().is_none());
    for (longitude, polar) in [(scale, true), (grad, false)] {
        let frame = GeographicFrame::try_new_with_orientation(
            longitude,
            scale,
            std::f64::consts::FRAC_PI_4,
            GeographicAxisOrientation::from_axis_directions(false, true),
        )
        .unwrap();
        let context = SourceArcContext::<crate::crs::GeodesicMetric>::new(
            TopologyDomain::Spherical(frame),
            None,
        );
        let y = if polar { frame.pole() } else { 4. };
        let half = frame.longitude().half_period();
        let [a, b] = if polar { [1., 2.] } else { [-half, half] };
        let p = |x, z| parse(&format!("POINT ZM({x} {y} {z} 7)"));
        let (a, b) = (p(a, 12), p(b, 24));
        assert!(
            topology::spherical_relate(&a, &b, frame)
                .unwrap()
                .is_equal_topo()
        );
        let run = |input, origin, op| {
            let mut work = GridWork::new("held boundaryless quotient point", 1_000_000);
            GeographicGrid {
                size: (1., 1.),
                origin,
                context: &context,
                work: &mut work,
            }
            .aggregate(&rows(input, &[]), op)
            .unwrap()
        };
        let x = if polar {
            0.
        } else {
            frame
                .canonical_computed_point(crate::geometry::Point::new_raw_xy(half, y))
                .unwrap()
                .x
        };
        for pair in [vec![a.clone(), b.clone()], vec![b, a.clone()]] {
            assert_eq!(
                ready(run(pair.clone(), (0., y), OverlayOp::Intersection)),
                p(x, 18)
            );
            assert!(ready(run(pair, (0., y), OverlayOp::Difference)).is_empty());
        }
        let full = Shape::Polygon(crate::geometry::Polygon::full());
        assert_eq!(
            ready(run(vec![full, a.clone()], (0., y), OverlayOp::Intersection)),
            p(x, 12)
        );
        let unavailable = if polar { (0., y - 0.25) } else { (0.25, y) };
        assert!(matches!(
            run(vec![a], unavailable, OverlayOp::Union),
            GridOutcome::Unresolved(_)
        ));
        let open = parse("POINT ZM(10 4 12 7)");
        assert_eq!(
            ready(run(vec![open.clone()], (0., 0.), OverlayOp::Union)),
            open
        );
    }
}

#[test]
fn spherical_grid_selects_an_aligned_point_in_held_axes() {
    use crate::geographic::{AngularFactor, GeographicAxisOrientation, GeographicFrame};
    use crate::geometry::TopologyDomain;
    let grad = AngularFactor::try_new("grad", std::f64::consts::PI / 200.).unwrap();
    let grad_scale = AngularFactor::try_new("custom grad scale", 0.0156).unwrap();
    assert!(grad.recognized_period().is_some());
    assert!(grad_scale.recognized_period().is_none());
    let west_positive = |unit| {
        GeographicFrame::try_new_with_orientation(
            unit,
            unit,
            std::f64::consts::FRAC_PI_4,
            GeographicAxisOrientation::from_axis_directions(false, true),
        )
        .unwrap()
    };
    let held = west_positive(grad_scale);
    for frame in [GeographicFrame::crs84(), west_positive(grad), held] {
        let point = parse("POINT ZM(10 4 12 7)");
        let context = SourceArcContext::<crate::crs::GeodesicMetric>::new(
            TopologyDomain::Spherical(frame),
            None,
        );
        let mut work = GridWork::new("axis independent point", 100_000);
        let actual = GeographicGrid {
            size: (1., 1.),
            origin: (0., 0.),
            context: &context,
            work: &mut work,
        }
        .aggregate(&rows(vec![point.clone()], &[]), OverlayOp::Union)
        .unwrap();
        assert_eq!(ready(actual), point);
        let aggregate = |input: &ArrayRows, op| {
            let mut work = GridWork::new("axis independent point aggregate", 100_000);
            GeographicGrid {
                size: (1., 1.),
                origin: (0., 0.),
                context: &context,
                work: &mut work,
            }
            .aggregate(input, op)
        };
        let first = parse("POINT ZM(10.125 4.125 12 7)");
        let second = parse("POINT ZM(10.25 4.25 24 7)");
        let expected = parse("POINT ZM(10 4 18 7)");
        let full = Shape::Polygon(crate::geometry::Polygon::full());
        let empty = parse("POLYGON EMPTY");
        let [u, i, d, x] = [
            OverlayOp::Union,
            OverlayOp::Intersection,
            OverlayOp::Difference,
            OverlayOp::SymmetricDifference,
        ];
        for (left, right) in [
            (first.clone(), second.clone()),
            (second.clone(), first.clone()),
        ] {
            for op in [u, i, d, x] {
                let value =
                    ready(aggregate(&rows(vec![left.clone(), right.clone()], &[]), op).unwrap());
                if op == u || op == i {
                    assert_eq!(value, expected);
                } else {
                    assert!(value.is_empty());
                }
            }
        }
        assert!(
            matches!(ready(aggregate(&rows(vec![full.clone()],&[]),u).unwrap()), Shape::Polygon(p) if p.is_full())
        );
        assert!(ready(aggregate(&rows(vec![empty.clone()], &[]), u).unwrap()).is_empty());
        assert_eq!(
            ready(aggregate(&rows(vec![full.clone(), first.clone()], &[]), i).unwrap()),
            point
        );
        assert_eq!(
            ready(aggregate(&rows(vec![first.clone(), empty], &[]), x).unwrap()),
            point
        );
        assert!(ready(aggregate(&rows(vec![first.clone(), full], &[]), d).unwrap()).is_empty());
        let other = parse("POINT ZM(12 5 30 9)");
        let input = rows(
            vec![first, parse("POINT ZM(10 4 900 9)"), other.clone(), second],
            &[1],
        );
        let reordered = input.select([2, 1, 3, 0].into_iter()).unwrap();
        macro_rules! grid {
            ($work:expr) => {
                GeographicGrid {
                    size: (1., 1.),
                    origin: (0., 0.),
                    context: &context,
                    work: $work,
                }
            };
        }
        let mut work = GridWork::new("axis independent binary", 100_000);
        let binary = ready(
            grid!(&mut work)
                .binary(
                    Column::Scalar((&point).into()),
                    Column::Array(&reordered),
                    i,
                )
                .unwrap(),
        );
        assert!(binary[0].as_ref().unwrap().is_empty());
        assert!(binary[1].is_none());
        assert_eq!(binary[2], Some(expected.clone()));
        assert_eq!(binary[3], Some(point.clone()));
        let mut work = GridWork::new("axis independent groups", 100_000);
        assert_eq!(
            ready(grid!(&mut work).grouped(&reordered, &[9, 1, 4, 4]).unwrap()),
            vec![(9, other), (4, expected)]
        );
        let invalid = aggregate(&rows(vec![parse("POINT(10 150)")], &[]), u).unwrap_err();
        assert!(!matches!(
            invalid.kind(),
            crate::error::ErrorKind::Geometry(GeometryErrorKind::GeographicGridWorkLimit { .. })
        ));
        let mut work = GridWork::new("point admission budget", 0);
        assert!(matches!(
            grid!(&mut work)
                .aggregate(&rows(vec![point], &[]), u)
                .unwrap_err()
                .kind(),
            crate::error::ErrorKind::Geometry(GeometryErrorKind::GeographicGridWorkLimit { .. })
        ));
    }
}

#[test]
fn spherical_grid_retains_authored_grad_contact_in_a_rotated_west_positive_frame() {
    const LIMIT: u64 = 1_000_000;
    use crate::geographic::{AngularFactor, GeographicAxisOrientation, GeographicFrame};
    use crate::geometry::types::{SurfaceRing, SurfaceSide};
    use crate::geometry::{Polygon, TopologyDomain};
    let unit = AngularFactor::try_new("grad", std::f64::consts::PI / 200.).unwrap();
    let frame = GeographicFrame::try_new_with_orientation(
        unit,
        unit,
        std::f64::consts::FRAC_PI_4,
        GeographicAxisOrientation::from_axis_directions(false, true),
    )
    .unwrap();
    let context =
        SourceArcContext::<crate::crs::GeodesicMetric>::new(TopologyDomain::Spherical(frame), None);
    let Shape::Polygon(raw) = parse("POLYGON((185 0,195 0,195 10,185 10,185 0))") else {
        unreachable!()
    };
    let surface = |side| {
        Shape::Polygon(Polygon::surface(
            SurfaceRing::new(raw.shell().unwrap().clone(), side),
            vec![],
        ))
    };
    let disk = surface(SurfaceSide::Right);
    let complement = surface(SurfaceSide::Left);
    let relate = |shape: &Shape, point: &str| {
        let m = topology::spherical_relate(shape, &parse(point), frame)
            .unwrap()
            .0;
        [m[0], m[3], m[6]]
    };
    for (point, a, b) in [
        ("POINT(190 0)", *b"F0F", *b"F0F"),
        ("POINT(190 5)", *b"0FF", *b"FF0"),
        ("POINT(190 -5)", *b"FF0", *b"0FF"),
    ] {
        assert_eq!(relate(&disk, point), a);
        assert_eq!(relate(&complement, point), b);
    }
    let run = |shapes, op, limit| {
        let mut work = GridWork::new("native spherical grad lattice", limit);
        GeographicGrid {
            size: (1., 1.),
            origin: (0.25, 0.25),
            context: &context,
            work: &mut work,
        }
        .aggregate(&rows(shapes, &[]), op)
    };
    let u = OverlayOp::Union;
    let i = OverlayOp::Intersection;
    let root = parse("POINT(190 0)");
    let literal = parse("POINT(190.25 0.25)");
    assert_eq!(
        relate(
            &parse("LINESTRING(185.25 0.25,195.25 0.25)"),
            "POINT(190.25 0.25)"
        ),
        *b"FF0"
    );
    for (shape, expected) in [
        (disk.clone(), "MULTIPOINT((190.25 0.25),(190.25 5.25))"),
        (complement, "MULTIPOINT((190.25 0.25),(190.25 -4.75))"),
    ] {
        assert_eq!(
            ready(run(vec![shape.clone(), root.clone()], i, LIMIT).unwrap()),
            literal
        );
        let result = ready(run(vec![shape, root.clone()], u, LIMIT).unwrap());
        assert_eq!(relate(&result, "POINT(190.25 0.25)"), *b"F0F");
        let picked = ready(
            run(
                vec![
                    result,
                    parse("MULTIPOINT((190.25 0.25),(190.25 5.25),(190.25 -4.75))"),
                ],
                i,
                LIMIT,
            )
            .unwrap(),
        );
        assert_eq!(
            picked.normalize().unwrap(),
            parse(expected).normalize().unwrap()
        );
    }
    assert_eq!(relate(&disk, "POINT(590 0)"), *b"F0F");
    // On the shifted grad grid the pole's mandatory slot is 100.25,
    // outside the latitude domain, regardless of longitude spelling.
    assert!(matches!(
        run(
            vec![disk.clone(), root.clone(), parse("POINT(0 100)")],
            u,
            LIMIT
        )
        .unwrap(),
        GridOutcome::Incompatible(_)
    ));
    for unsupported in ["POINT(590 0)", "POINT(190 -0.125)"] {
        assert!(matches!(
            run(
                vec![disk.clone(), root.clone(), parse(unsupported)],
                u,
                LIMIT
            )
            .unwrap(),
            GridOutcome::Unresolved(_)
        ));
    }
    assert!(matches!(
        run(vec![disk, root], i, 20).unwrap_err().kind(),
        crate::error::ErrorKind::Geometry(GeometryErrorKind::GeographicGridWorkLimit { .. })
    ));
}

#[test]
fn spherical_grid_wrapped_grad_arc_distinguishes_contact_from_cut() {
    const LIMIT: u64 = 1_000_000;
    use crate::geographic::{AngularFactor, GeographicAxisOrientation, GeographicFrame};
    use crate::geometry::TopologyDomain;
    let unit = AngularFactor::try_new("grad", std::f64::consts::PI / 200.).unwrap();
    let frame = GeographicFrame::try_new_with_orientation(
        unit,
        unit,
        std::f64::consts::FRAC_PI_4,
        GeographicAxisOrientation::from_axis_directions(false, true),
    )
    .unwrap();
    let sphere = geographiclib_rs::Geodesic::new(6_371_000., 0.);
    let metric = crate::crs::EllipsoidMetric::for_geodesic_at_frame(&sphere, 0, frame);
    let access = || Ok(&metric);
    let context = SourceArcContext::new(TopologyDomain::Spherical(frame), Some(&access));
    let run = |shapes, op, spacing, origin, limit| {
        let mut work = GridWork::new("native signed windows", limit);
        GeographicGrid {
            size: (spacing, 1.),
            origin: (origin, 0.),
            context: &context,
            work: &mut work,
        }
        .aggregate(&rows(shapes, &[]), op)
    };
    let [u, i] = [OverlayOp::Union, OverlayOp::Intersection];
    let positive = parse("POINT Z(200 0 100)");
    let negative = parse("POINT Z(-200 0 100)");
    let check = |value, z: f64| {
        let Shape::Point(p) = value else {
            panic!("expected a seam point")
        };
        assert_eq!([p.x, p.y], [-200., 0.]);
        assert!((p.z().unwrap() - z).abs() < 1e-8);
    };
    for (wkt, root) in [
        ("LINESTRING Z(190 0 20,-190 0 60)", positive.clone()),
        ("LINESTRING Z(-190 0 60,190 0 20)", negative.clone()),
    ] {
        let line = parse(wkt);
        assert_eq!(
            topology::spherical_relate(&line, &root, frame).unwrap().0[0],
            b'0'
        );
        let unmarked = ready(run(vec![line.clone()], u, 1., 0., LIMIT).unwrap());
        assert!(matches!(&unmarked,Shape::LineString(ls) if ls.points().count()==2));
        assert!(!unmarked.any_point(|p| p.x.abs() == 200.));
        let contact = ready(run(vec![root.clone(), unmarked], i, 1., 0., LIMIT).unwrap());
        check(contact.clone(), 70.);
        check(
            ready(run(vec![contact, root], i, 1., 0., LIMIT).unwrap()),
            85.,
        );
        // Both drawn children can use the sole writable spelling +200.
        // The original authored root, not the cut, supplies the clock.
        let asym =
            |op| ready(run(vec![line.clone(), positive.clone()], op, 7., 4., LIMIT).unwrap());
        let hit = asym(i);
        let Shape::Point(p) = hit else {
            panic!("{hit:?}");
        };
        assert_eq!([p.x, p.y], [200., 0.]);
        assert!((p.z().unwrap() - 70.).abs() < 1e-8);
        let union = asym(u);
        let expected = parse("LINESTRING(193 0,200 0,-192 0)");
        assert!(
            topology::spherical_relate(&union, &expected, frame)
                .unwrap()
                .is_equal_topo()
        );
        assert!(union.any_point(|p| p.x == 200. && p.z().is_some_and(|z| (z - 70.).abs() < 1e-8)));
        assert!(!union.any_point(|p| p.x == -200.));
        let reread =
            topology::spherical_overlay(&[&union, &parse("POINT(-200 0)")], i, false, &context)
                .unwrap();
        check(reread, 70.);
        assert!(matches!(
            run(
                vec![line.clone(), parse("POINT Z(200 0.125 100)")],
                i,
                1.,
                0.,
                LIMIT
            )
            .unwrap(),
            GridOutcome::Unresolved(_)
        ));
        assert!(matches!(
            run(vec![line, negative.clone()], i, 1., 0., 20)
                .unwrap_err()
                .kind(),
            crate::error::ErrorKind::Geometry(GeometryErrorKind::GeographicGridWorkLimit { .. })
        ));
    }
    let endpoint = parse("LINESTRING Z(190 0 20,200 0 60)");
    check(
        ready(run(vec![endpoint, negative], i, 1., 0., LIMIT).unwrap()),
        80.,
    );
}

#[test]
fn spherical_grid_uses_owned_equatorial_wall_for_generated_crossing() {
    const LIMIT: u64 = 1_000_000;
    use crate::geometry::TopologyDomain;
    let frame = crate::geographic::GeographicFrame::crs84();
    let sphere = geographiclib_rs::Geodesic::new(6_371_000., 0.);
    let metric = crate::crs::EllipsoidMetric::for_geodesic_at_frame(&sphere, 0, frame);
    let access = || Ok(&metric);
    let context = SourceArcContext::new(TopologyDomain::Spherical(frame), Some(&access));
    let run = |input, op, limit| {
        let mut work = GridWork::new("spherical inverse wall", limit);
        GeographicGrid {
            size: (1., 1.),
            origin: (0., 0.5),
            context: &context,
            work: &mut work,
        }
        .aggregate(&rows(input, &[]), op)
    };
    for input in [
        [
            "LINESTRING ZM(-5 0 0 10,5 0 100 110)",
            "LINESTRING Z(0 -2 90,0 2 90)",
        ],
        [
            "LINESTRING Z(0 2 90,0 -2 90)",
            "LINESTRING ZM(5 0 100 110,-5 0 0 10)",
        ],
    ] {
        let input = input.map(parse).to_vec();
        let point = ready(run(input.clone(), OverlayOp::Intersection, LIMIT).unwrap());
        let Shape::Point(p) = point else {
            panic!("expected the generated crossing, got {point:?}")
        };
        assert_eq!([p.x, p.y], [0., -0.5]);
        assert!((p.z().unwrap() - 70.).abs() < 1e-8 && (p.m().unwrap() - 60.).abs() < 1e-8);
        let line = input
            .iter()
            .find(|shape| shape.any_point(|p| p.x == 5.))
            .unwrap()
            .clone();
        let outside = parse("POINT(0 0.5)");
        let inside = parse("POINT(0 -0.5)");
        assert!(
            ready(run(vec![line.clone(), outside], OverlayOp::Intersection, LIMIT).unwrap())
                .is_empty()
        );
        let hit = ready(run(vec![line, inside], OverlayOp::Intersection, LIMIT).unwrap());
        assert!(
            matches!(hit,Shape::Point(q) if q.x==0. && q.y == -0.5 && (q.m().unwrap()-60.).abs()<1e-8)
        );
    }
}

#[test]
fn spherical_grid_reuses_a_mixed_inventory_beyond_eight_original_edges() {
    const LIMIT: u64 = 1_000_000;
    use crate::geometry::TopologyDomain;
    let frame = crate::geographic::GeographicFrame::crs84();
    let sphere = geographiclib_rs::Geodesic::new(6_371_000., 0.);
    let metric = crate::crs::EllipsoidMetric::for_geodesic_at_frame(&sphere, 0, frame);
    let access = || Ok(&metric);
    let context = SourceArcContext::new(TopologyDomain::Spherical(frame), Some(&access));
    macro_rules! operation {
        ($work:expr) => {
            GeographicGrid {
                size: (1., 1.),
                origin: (0., 0.),
                context: &context,
                work: $work,
            }
        };
    }
    let mut input = vec![
        parse("LINESTRING Z(0 0 10,2 0 30)"),
        parse("LINESTRING Z(1.2 -2 100,1.2 2 100)"),
        parse("POINT Z(0 5 900)"),
    ];
    for x in (10..40).step_by(3) {
        input.push(parse(&format!("LINESTRING Z({x} 0 20,{} 0 40)", x + 2)));
    }
    let original = rows(input.clone(), &[]);
    let mut work = GridWork::new("ringless occurrence ledger", LIMIT);
    let union = ready(
        operation!(&mut work)
            .aggregate(&original, OverlayOp::Union)
            .unwrap(),
    );
    assert!(matches!(&union, Shape::GeometryCollection(_)));
    assert!(union.any_point(|p| p.x == 1. && p.y == 0. && (p.z().unwrap() - 61.).abs() < 1e-8));
    let probes = parse("MULTIPOINT((1 0),(11 0),(0 5),(0 8))");
    let mut work = GridWork::new("ringless occurrence reuse", LIMIT);
    let selected = ready(
        operation!(&mut work)
            .binary(
                Column::Scalar((&union).into()),
                Column::Scalar((&probes).into()),
                OverlayOp::Intersection,
            )
            .unwrap(),
    )
    .pop()
    .unwrap()
    .unwrap();
    assert!(matches!(&selected, Shape::MultiPoint(points) if points.iter().count()==3));
    for (x, y, z) in [(1., 0., 61.), (11., 0., 30.), (0., 5., 900.)] {
        assert!(selected.any_point(|p| p.x == x && p.y == y && (p.z().unwrap() - z).abs() < 1e-8));
    }
    input.reverse();
    input.push(parse("POINT(0 8)"));
    let mut keys = vec![7; input.len()];
    *keys.last_mut().unwrap() = 9;
    let mut work = GridWork::new("ringless occurrence groups", LIMIT);
    let grouped = ready(
        operation!(&mut work)
            .grouped(&rows(input, &[]), &keys)
            .unwrap(),
    );
    assert_eq!(
        grouped.iter().map(|(key, _)| *key).collect::<Vec<_>>(),
        vec![7, 9]
    );
    assert_eq!(
        topology::spherical_relate(&grouped[0].1, &union, frame)
            .unwrap()
            .0,
        *b"1FFF0FFF2"
    );
    let mut work = GridWork::new("forced shared occurrence group", LIMIT);
    let forced = ready(
        operation!(&mut work)
            .aggregate(
                &rows(
                    vec![
                        parse("LINESTRING Z(60 -0.2 10,61 -0.2 10)"),
                        parse("LINESTRING Z(61 0.2 30,60 0.2 30)"),
                    ],
                    &[],
                ),
                OverlayOp::Intersection,
            )
            .unwrap(),
    );
    assert_eq!(
        forced.normalize().unwrap(),
        parse("LINESTRING Z(60 0 20,61 0 20)").normalize().unwrap()
    );
    let mut work = GridWork::new("mixed inventory with incidental overlap", LIMIT);
    let repaired = ready(
        operation!(&mut work)
            .aggregate(
                &rows(
                    vec![
                        union,
                        parse("LINESTRING(-66 0.4,66 0.4)"),
                        parse("LINESTRING(-66 0,66 0)"),
                    ],
                    &[],
                ),
                OverlayOp::Union,
            )
            .unwrap(),
    );
    // The reused vertical carrier supplies another mandatory crossing.
    // Its routed station need not use the isolated pair’s midpoint.
    assert!(repaired.any_point(|p| p.y == 1. && p.x.abs() < 5.));
    assert!(repaired.any_point(|p| p.x == 0. && p.y == 5. && p.z() == Some(900.)));
    let mut work = GridWork::new("insufficient occurrence work", 20);
    assert!(matches!(
        operation!(&mut work)
            .aggregate(&original, OverlayOp::Union)
            .unwrap_err()
            .kind(),
        crate::error::ErrorKind::Geometry(GeometryErrorKind::GeographicGridWorkLimit { .. })
    ));
}

#[test]
fn spherical_grid_oblique_corner_induces_only_the_closed_contact() {
    const LIMIT: u64 = 5_000_000;

    let frame = crate::geographic::GeographicFrame::crs84();
    let sphere = geographiclib_rs::Geodesic::new(6_371_000., 0.);
    let metric = crate::crs::EllipsoidMetric::for_geodesic_at_frame(&sphere, 0, frame);
    let access = || Ok(&metric);
    let context = SourceArcContext::new(
        crate::geometry::TopologyDomain::Spherical(frame),
        Some(&access),
    );
    let [a, ar, root, remote] = [
        "LINESTRING M(-30 -30 0,60 45 100)",
        "LINESTRING M(60 45 100,-30 -30 0)",
        "POINT(-0.5 0.5)",
        "LINESTRING(110 10,120 10)",
    ]
    .map(parse);
    let run = |input, op, x, limit| {
        let mut work = GridWork::new("closed/open exact corner", limit);
        GeographicGrid {
            size: (1., 1.),
            origin: (x, -0.5),
            context: &context,
            work: &mut work,
        }
        .aggregate(&rows(input, &[]), op)
    };
    let obstruction = parse("LINESTRING M(-0.25 1.5 200,0.75 1.5 200)");
    let trial = parse("LINESTRING(-0.5 0.5,60.5 45.5)");
    let drawn_obstruction = parse("LINESTRING(-0.5 1.5,0.5 1.5)");
    assert!(
        topology::spherical_relate(&trial, &drawn_obstruction, frame)
            .unwrap()
            .is_intersects()
    );
    let expected = 100. * 0.75_f64.acos() / (0.75_f64.acos() + (2_f64.sqrt() / 4.).acos());
    let [u, i] = [OverlayOp::Union, OverlayOp::Intersection];
    for source in [a, ar] {
        for x in [0.5, -0.5] {
            let shape = ready(
                run(
                    vec![source.clone(), root.clone(), remote.clone()],
                    u,
                    x,
                    LIMIT,
                )
                .unwrap(),
            );
            if x < 0. {
                // A fresh grid operation on the output may acquire a new
                // contact: it sees the drawn curve, not the original arc.
                // Inspect this operation's point member directly.
                let Shape::GeometryCollection(parts) = &shape else {
                    panic!("open corner: {shape:?}");
                };
                assert!(parts.iter().any(|part| part == &root), "{shape:?}");
                for part in parts.iter().filter(|part| *part != &root) {
                    assert!(
                        !topology::spherical_relate(part, &root, frame)
                            .unwrap()
                            .is_intersects()
                    );
                }
                continue;
            }
            let selected = ready(run(vec![shape, root.clone()], i, x, LIMIT).unwrap());
            let Shape::Point(p) = selected else {
                panic!("{selected:?}");
            };
            assert_eq!([p.x, p.y], [-0.5, 0.5]);
            assert!(p.m().is_some_and(|m| (m - expected).abs() < 1e-8), "{p:?}");
        }
        assert!(
            !topology::spherical_relate(&source, &obstruction, frame)
                .unwrap()
                .is_intersects()
        );
        let repaired = ready(
            run(
                vec![source.clone(), root.clone(), obstruction.clone()],
                u,
                0.5,
                LIMIT,
            )
            .unwrap(),
        );
        assert!(
            repaired.any_point(|p| p.x > 0.
                && p.x < 60.
                && p.m().is_some_and(|m| m > expected && m < 100.)),
            "{repaired:?}"
        );
        let contact = ready(run(vec![repaired, root.clone()], i, 0.5, LIMIT).unwrap());
        assert!(
            matches!(contact, Shape::Point(p) if p.m().is_some_and(|m| (m-expected).abs()<1e-8))
        );
        assert!(matches!(
            run(vec![source, root.clone(), remote.clone()], u, 0.5, 20)
                .unwrap_err()
                .kind(),
            crate::error::ErrorKind::Geometry(GeometryErrorKind::GeographicGridWorkLimit { .. })
        ));
    }
}

#[test]
fn spherical_grid_meridian_wall_binds_the_owned_nonpolar_cell() {
    const LIMIT: u64 = 1_000_000;
    use crate::geographic::{AngularFactor, GeographicAxisOrientation, GeographicFrame};
    let grad = AngularFactor::try_new("grad", std::f64::consts::PI / 200.).unwrap();
    let frame = GeographicFrame::try_new_with_orientation(
        grad,
        grad,
        std::f64::consts::FRAC_PI_4,
        GeographicAxisOrientation::from_axis_directions(false, true),
    )
    .unwrap();
    let sphere = geographiclib_rs::Geodesic::new(6_371_000., 0.);
    let metric = crate::crs::EllipsoidMetric::for_geodesic_at_frame(&sphere, 0, frame);
    let access = || Ok(&metric);
    let context = SourceArcContext::new(
        crate::geometry::TopologyDomain::Spherical(frame),
        Some(&access),
    );
    let [a, b, owned, open, remote, reused] = [
        "LINESTRING ZM(20.75 -4 0 7,20.75 4 20 7)",
        "LINESTRING ZM(20.75 4 20 7,20.75 -4 0 7)",
        "POINT ZM(21.25 0 30 7)",
        "POINT ZM(20.25 0 90 19)",
        "LINESTRING(30.25 -10,31.25 -10)",
        "POINT(21.25 0)",
    ]
    .map(parse);
    let run = |input, op, limit| {
        let mut work = GridWork::new("literal meridian wall", limit);
        GeographicGrid {
            size: (1., 1.),
            origin: (0.25, 0.),
            context: &context,
            work: &mut work,
        }
        .aggregate(&rows(input, &[]), op)
    };
    let [i, u] = [OverlayOp::Intersection, OverlayOp::Union];
    for line in [a, b] {
        assert!(
            !topology::spherical_relate(&line, &owned, frame)
                .unwrap()
                .is_intersects()
        );
        let hit = ready(run(vec![line.clone(), owned.clone()], i, LIMIT).unwrap());
        let check = |shape| {
            assert!(
                matches!(shape, Shape::Point(p) if p.x==21.25 && p.y==0. && p.z().is_some_and(|z|(z-20.).abs()<1e-9) && p.m()==Some(7.))
            );
        };
        check(hit);
        let input = vec![open.clone(), line, remote.clone(), owned.clone()];
        assert!(matches!(
            run(input.clone(), u, 20).unwrap_err().kind(),
            crate::error::ErrorKind::Geometry(GeometryErrorKind::GeographicGridWorkLimit { .. })
        ));
        let joint = ready(run(input, u, LIMIT).unwrap());
        check(ready(
            run(vec![joint.clone(), reused.clone()], i, LIMIT).unwrap(),
        ));
        assert_eq!(
            ready(run(vec![joint, parse("POINT(20.25 0)")], i, LIMIT).unwrap()),
            open
        );
    }
}

#[test]
fn spherical_grid_induced_shared_atom_partitions_both_original_occurrences() {
    let frame = crate::geographic::GeographicFrame::crs84();
    let sphere = geographiclib_rs::Geodesic::new(6_371_000., 0.);
    let metric = crate::crs::EllipsoidMetric::for_geodesic_at_frame(&sphere, 0, frame);
    let access = || Ok(&metric);
    let context = SourceArcContext::new(
        crate::geometry::TopologyDomain::Spherical(frame),
        Some(&access),
    );
    let [a, b, ar, br, c, cr, root, check] = [
        "LINESTRING ZM(-60 0 0 7,60 0 20 7)",
        "LINESTRING ZM(-30 0 30 7,60 0 48 7)",
        "LINESTRING ZM(60 0 20 7,-60 0 0 7)",
        "LINESTRING ZM(60 0 48 7,-30 0 30 7)",
        "LINESTRING ZM(-60 0.4 100 7,60 0.4 100 7)",
        "LINESTRING ZM(60 0.4 100 7,-60 0.4 100 7)",
        "POINT ZM(0 0.2 60 7)",
        "POINT(0 0)",
    ]
    .map(parse);
    let run = |input, op| {
        let mut work = GridWork::new("induced shared atom", 8_000_000);
        GeographicGrid {
            size: (1., 1.),
            origin: (0., 0.),
            context: &context,
            work: &mut work,
        }
        .aggregate(&rows(input, &[]), op)
    };
    let [u, i] = [OverlayOp::Union, OverlayOp::Intersection];
    let mut work = GridWork::new("binary shared run", 1_000_000);
    let covered = ready(
        GeographicGrid {
            size: (1., 1.),
            origin: (0., 0.),
            context: &context,
            work: &mut work,
        }
        .binary(Column::Scalar((&a).into()), Column::Scalar((&b).into()), i)
        .unwrap(),
    );
    assert_eq!(
        topology::spherical_relate(covered[0].as_ref().unwrap(), &b, frame)
            .unwrap()
            .0,
        *b"1FFF0FFF2"
    );
    let assert_point = |shape: Shape| {
        let Shape::Point(p) = shape else {
            panic!("{shape:?}");
        };
        assert_eq!([p.x, p.y], [0., 0.]);
        // Each witness lies within half a degree of zero, but the
        // original occurrences have different lengths/field slopes.
        assert!(
            (p.z().unwrap() - (10. + 36. + 60.) / 3.).abs() < 0.07,
            "{p:?}"
        );
        assert_eq!(p.m(), Some(7.));
    };
    for (a, b, c, input_root) in [(a, b, c, root.clone()), (ar, br, cr, root)] {
        let all = vec![c, a, b, input_root];
        assert!(ready(run(all.clone(), i).unwrap()).is_empty());
        let union = ready(run(all, u).unwrap());
        assert!(union.any_point(|p| p.y > 0. && p.z().is_some_and(|z| (z - 100.).abs() < 1e-9)));
        assert_point(ready(run(vec![union, check.clone()], i).unwrap()));
    }
}

#[test]
fn spherical_grid_induced_nonpolar_point_rejects_the_other_chord_and_reuses_the_union() {
    let frame = crate::geographic::GeographicFrame::crs84();
    let sphere = geographiclib_rs::Geodesic::new(6_371_000., 0.);
    let metric = crate::crs::EllipsoidMetric::for_geodesic_at_frame(&sphere, 0, frame);
    let access = || Ok(&metric);
    let context = SourceArcContext::new(
        crate::geometry::TopologyDomain::Spherical(frame),
        Some(&access),
    );
    let [shallow, bowed, shallow_rev, bowed_rev, root, probe, chord] = [
        "LINESTRING ZM(-60 0.2 10 7,60 0.2 10 7)",
        "LINESTRING ZM(-60 0.4 100 7,60 0.4 100 7)",
        "LINESTRING ZM(60 0.2 10 7,-60 0.2 10 7)",
        "LINESTRING ZM(60 0.4 100 7,-60 0.4 100 7)",
        "POINT ZM(0 0 30 7)",
        "POINT(0 0)",
        "LINESTRING(-60 0,60 0)",
    ]
    .map(parse);
    let hits = |line| {
        topology::spherical_relate(line, &root, frame)
            .unwrap()
            .is_intersects()
    };
    assert!(!hits(&shallow) && !hits(&bowed) && hits(&chord));
    let run = |input, op| {
        let mut work = GridWork::new("induced nonpolar contact", 5_000_000);
        GeographicGrid {
            size: (1., 1.),
            origin: (0., 0.),
            context: &context,
            work: &mut work,
        }
        .aggregate(&rows(input, &[]), op)
    };
    let [u, i] = [OverlayOp::Union, OverlayOp::Intersection];
    let expected = parse("POINT ZM(0 0 20 7)");
    assert_eq!(
        ready(run(vec![shallow.clone(), root.clone()], i).unwrap()),
        expected
    );
    assert!(ready(run(vec![bowed.clone(), root.clone()], i).unwrap()).is_empty());
    for input in [vec![shallow, bowed, root.clone()], vec![
        root,
        bowed_rev,
        shallow_rev,
    ]] {
        assert!(ready(run(input.clone(), i).unwrap()).is_empty());
        let selected = ready(run(input, u).unwrap());
        // Any valid source-backed detour is allowed. Only the bowed
        // occurrence may donate at a positive-latitude detour knot.
        assert!(
            selected.any_point(|p| p.y > 0.
                && p.z().is_some_and(|z| (z - 100.).abs() < 1e-9)
                && p.m().is_some_and(|m| (m - 7.).abs() < 1e-9)),
            "{selected:?}"
        );
        assert_eq!(
            ready(run(vec![selected, probe.clone()], i).unwrap()),
            expected
        );
    }
}

#[test]
fn spherical_grid_detached_polar_root_locates_a_repairable_false_fold() {
    let frame = crate::geographic::GeographicFrame::crs84();
    let sphere = geographiclib_rs::Geodesic::new(6_371_000., 0.);
    let metric = crate::crs::EllipsoidMetric::for_geodesic_at_frame(&sphere, 0, frame);
    let access = || Ok(&metric);
    let context = SourceArcContext::new(
        crate::geometry::TopologyDomain::Spherical(frame),
        Some(&access),
    );
    let [near, remote, pole, drawn] = [
        "LINESTRING M(-101 1.55 0,68 -1.45 169)",
        "LINESTRING(0 -30,45 -30)",
        "POINT(0 90)",
        "LINESTRING(-90 2,90 -1)",
    ]
    .map(parse);
    let touches = |line: &Shape| {
        topology::spherical_relate(line, &pole, frame)
            .unwrap()
            .is_intersects()
    };
    assert!(!touches(&near));
    assert!(touches(&drawn));
    let run = |input, operation| {
        let mut work = GridWork::new("ordinary branch repair", 5_000_000);
        ready(
            GeographicGrid {
                size: (45., 1.),
                origin: (0., 0.),
                context: &context,
                work: &mut work,
            }
            .aggregate(&rows(input, &[]), operation)
            .unwrap(),
        )
    };
    let repaired = run(vec![near.clone()], OverlayOp::Union);
    assert!(!touches(&repaired));
    assert!(repaired.any_point(|p| p.m().is_some_and(|m| m > 0. && m < 169.)));
    let reuse = run(vec![repaired.clone()], OverlayOp::Union);
    assert_eq!(repaired, reuse);
    for input in [vec![near.clone(), remote.clone()], vec![
        near,
        remote,
        pole.clone(),
    ]] {
        let has_root = input.len() == 3;
        let result = run(input, OverlayOp::Union);
        let parts = if let Shape::GeometryCollection(parts) = &result {
            parts.as_slice()
        } else {
            std::slice::from_ref(&result)
        };
        assert_eq!(
            result.any_point(|p| p.y == 90. && p.m().is_none()),
            has_root
        );
        let line = parts
            .iter()
            .find(|part| part.any_point(|p| p.m() == Some(0.)))
            .expect("repaired original carrier");
        assert!(!touches(line));
        assert!(line.any_point(|p| p.m().is_some_and(|m| m > 0. && m < 169.)));
    }
}

#[test]
fn spherical_grid_opposite_pins_use_a_required_nonpolar_subdivision() {
    let frame = crate::geographic::GeographicFrame::crs84();
    let sphere = geographiclib_rs::Geodesic::new(6_371_000., 0.);
    let metric = crate::crs::EllipsoidMetric::for_geodesic_at_frame(&sphere, 0, frame);
    let access = || Ok(&metric);
    let context = SourceArcContext::new(
        crate::geometry::TopologyDomain::Spherical(frame),
        Some(&access),
    );
    let [a, b, mark, pole] = [
        "LINESTRING M(-101 0 0,68 0 169)",
        "LINESTRING M(68 0 169,-101 0 0)",
        "POINT(0 0)",
        "POINT(0 90)",
    ]
    .map(parse);
    let run = |input| {
        let mut work = GridWork::new("required nonpolar subdivision", 1_000_000);
        GeographicGrid {
            size: (45., 1.),
            origin: (0., 0.),
            context: &context,
            work: &mut work,
        }
        .aggregate(&rows(input, &[]), OverlayOp::Union)
    };
    // The two pins by themselves are antipodes, but the authored mark
    // owns a source visit at longitude zero and each sublink is defined.
    for line in [a, b] {
        let output = ready(run(vec![line, mark.clone(), pole.clone()]).unwrap());
        assert!(
            output.any_point(|p| p.x == 0. && p.y == 0. && p.m().is_some()),
            "{output:?}"
        );
        assert!(output.any_point(|p| p.y == 90. && p.m().is_none()));
    }
}

#[test]
fn spherical_grid_half_turn_keeps_both_exact_sides_of_a_rounded_tie() {
    use crate::geographic::{AngularFactor, GeographicAxisOrientation, GeographicFrame};
    use crate::geometry::TopologyDomain;
    let grad = AngularFactor::try_new("grad", std::f64::consts::PI / 200.).unwrap();
    let frame = GeographicFrame::try_new_with_orientation(
        grad,
        grad,
        std::f64::consts::FRAC_PI_4,
        GeographicAxisOrientation::from_axis_directions(false, true),
    )
    .unwrap();
    let sphere = geographiclib_rs::Geodesic::new(6_371_000., 0.);
    let metric = crate::crs::EllipsoidMetric::for_geodesic_at_frame(&sphere, 0, frame);
    let access = || Ok(&metric);
    let context = SourceArcContext::new(TopologyDomain::Spherical(frame), Some(&access));
    let run = |input, x_origin, operation| {
        let mut work = GridWork::new("half-turn longitude residual", 5_000_000);
        GeographicGrid {
            size: (1., 1.),
            origin: (x_origin, 0.),
            context: &context,
            work: &mut work,
        }
        .aggregate(&rows(input, &[]), operation)
    };
    let [union, intersection] = [OverlayOp::Union, OverlayOp::Intersection];
    let pole = parse("POINT(0 100)");
    let opposite = parse("LINESTRING(-64 70,136 80)");
    let antipodal = parse("LINESTRING(-64 -80,136 80)");
    assert_eq!(
        ready(run(vec![opposite, pole.clone()], 0., intersection).unwrap()),
        pole
    );
    let ordinary = topology::spherical_overlay(&[&antipodal, &pole], intersection, false, &context)
        .unwrap_err();
    assert!(matches!(
        ordinary.kind(),
        crate::error::ErrorKind::Geometry(GeometryErrorKind::AntipodalSphericalEdge)
    ));
    assert!(matches!(
        run(vec![antipodal, pole.clone()], 0., intersection)
            .unwrap_err()
            .kind(),
        crate::error::ErrorKind::Geometry(GeometryErrorKind::AntipodalSphericalEdge)
    ));
    let detached = parse("LINESTRING(-20 -60,20 -60)");
    for x in [(-64.0_f64).next_up(), (-64.0_f64).next_down()] {
        assert_eq!(136. - x, 200.);
        let a = parse(&format!("LINESTRING({x} 70,136 80)"));
        let reversed = parse(&format!("LINESTRING(136 80,{x} 70)"));
        // The carrier can pass through the pole's latitude bin without
        // reaching the physical pole. Test branch admission independently
        // of the detached root's conservative inverse-cell obligations.
        for input in [vec![a.clone(), detached.clone()], vec![
            detached.clone(),
            reversed,
        ]] {
            let outcome = run(input, x + 64.0, union).unwrap();
            assert!(
                matches!(outcome, GridOutcome::Ready(_)),
                "near longitude {x:?}"
            );
            let result = ready(outcome);
            assert!(result.any_point(|p| p.x == x && p.y == 70.));
            assert!(result.any_point(|p| p.x == 136. && p.y == 80.));
            assert!(!result.any_point(|p| p.y.abs() == 100.));
        }
        assert!(
            !topology::spherical_relate(&a, &pole, frame)
                .unwrap()
                .is_intersects()
        );
        let rejoined = run(
            vec![a.clone(), pole.clone(), detached.clone()],
            x + 64.0,
            union,
        )
        .unwrap();
        let kept = ready(rejoined);
        assert!(kept.any_point(|p| p.y == 100.));
        assert!(
            ready(
                run(
                    vec![a, pole.clone(), detached.clone()],
                    x + 64.0,
                    intersection
                )
                .unwrap()
            )
            .is_empty()
        );
    }
}

#[test]
fn spherical_grid_pole_crossing_requires_exact_original_and_drawn_branches() {
    const LIMIT: u64 = 5_000_000;

    let frame = crate::geographic::GeographicFrame::crs84();
    let sphere = geographiclib_rs::Geodesic::new(6_371_000., 0.);
    let metric = crate::crs::EllipsoidMetric::for_geodesic_at_frame(&sphere, 0, frame);
    let access = || Ok(&metric);
    let context = SourceArcContext::new(
        crate::geometry::TopologyDomain::Spherical(frame),
        Some(&access),
    );
    let [a, ar, b, p, alias, antipodal, two_poles] = [
        "LINESTRING ZM(-30 70 10 7,150 80 40 7)",
        "LINESTRING ZM(150 80 40 7,-30 70 10 7)",
        "LINESTRING ZM(-120 82 52 7,60 78 72 7)",
        "POINT ZM(87 90 10 7)",
        "POINT(-88 90)",
        "LINESTRING(-30 -80,150 80)",
        "LINESTRING(-30 -90,150 90)",
    ]
    .map(parse);
    let [u, i] = [OverlayOp::Union, OverlayOp::Intersection];
    let run = |shapes, op, y_origin, limit| {
        let mut work = GridWork::new("through pole", limit);
        GeographicGrid {
            size: (1., 1.),
            origin: (0., y_origin),
            context: &context,
            work: &mut work,
        }
        .aggregate(&rows(shapes, &[]), op)
    };
    let verify = |shape: Shape, z: f64| {
        let Shape::Point(p) = shape else {
            panic!("expected a physical pole: {shape:?}");
        };
        assert_eq!([p.x, p.y], [0., 90.]);
        assert!((p.z().unwrap() - z).abs() < 1e-9, "{p:?}");
        assert_eq!(p.m(), Some(7.));
    };
    let mut work = GridWork::new("through pole binary", LIMIT);
    let mut grid = GeographicGrid {
        size: (1., 1.),
        origin: (0., 0.),
        context: &context,
        work: &mut work,
    };
    let pair = ready(
        grid.binary(Column::Scalar((&a).into()), Column::Scalar((&p).into()), i)
            .unwrap(),
    );
    verify(pair[0].clone().unwrap(), 20.);
    for source in [&a, &ar] {
        // A real geometric pole fold does not by itself create an output vertex.
        let bare = ready(run(vec![source.clone()], u, -0.25, LIMIT).unwrap());
        assert!(!bare.any_point(|p| p.y.abs() == 90.));
        verify(
            ready(run(vec![source.clone(), b.clone()], i, 0., LIMIT).unwrap()),
            45.,
        );
        verify(
            ready(run(vec![b.clone(), p.clone(), source.clone()], i, 0., LIMIT).unwrap()),
            100. / 3.,
        );
        let joined = ready(run(vec![source.clone(), b.clone()], u, 0., LIMIT).unwrap());
        verify(
            ready(run(vec![joined, alias.clone()], i, 0., LIMIT).unwrap()),
            45.,
        );
    }
    let angular = |x: f64, y: f64| {
        let (x, y) = (x.to_radians(), y.to_radians());
        [x.cos() * y.cos(), x.sin() * y.cos(), y.sin()]
    };
    let [first, last] = [angular(-30., 70.), angular(149.75, 80.)];
    let extent = first
        .into_iter()
        .zip(last)
        .map(|(a, b)| a * b)
        .sum::<f64>()
        .acos();
    let expected = parse("LINESTRING(-30 70,0 90,150 80)");
    for raw in [
        "LINESTRING ZM(-30 70 0 7,149.75 80 90 7)",
        "LINESTRING ZM(149.75 80 90 7,-30 70 0 7)",
    ] {
        let line = parse(raw);
        assert!(
            !topology::spherical_relate(&line, &p, frame)
                .unwrap()
                .is_intersects()
        );
        let Shape::Point(hit) = ready(run(vec![line.clone(), p.clone()], i, 0., LIMIT).unwrap())
        else {
            panic!("missing induced polar station");
        };
        assert_eq!((hit.x, hit.y, hit.m()), (0., 90., Some(7.)));
        let t = (2. * hit.z().unwrap() - 10.) / 90.;
        let [x, y, z] = std::array::from_fn(|k| {
            first[k] * ((1. - t) * extent).sin() + last[k] * (t * extent).sin()
        });
        assert!(z.atan2(x.hypot(y)).to_degrees() > 89.5);
        let union = ready(run(vec![line, p.clone()], u, 0., LIMIT).unwrap());
        assert!(
            topology::spherical_relate(&union, &expected, frame)
                .unwrap()
                .is_equal_topo()
        );
        assert_eq!(
            topology::spherical_overlay(&[&union, &alias], i, false, &context).unwrap(),
            Shape::Point(hit)
        );
    }
    assert!(matches!(
        run(vec![a.clone(), b.clone()], i, -0.25, LIMIT).unwrap(),
        GridOutcome::Unresolved(_)
    ));
    for ambiguous in [antipodal, two_poles] {
        let error = topology::spherical_overlay(&[&ambiguous], u, false, &context).unwrap_err();
        assert!(matches!(
            error.kind(),
            crate::error::ErrorKind::Geometry(GeometryErrorKind::AntipodalSphericalEdge)
        ));
        assert!(matches!(
            run(vec![ambiguous], u, 0., LIMIT).unwrap_err().kind(),
            crate::error::ErrorKind::Geometry(GeometryErrorKind::AntipodalSphericalEdge)
        ));
    }
    assert!(matches!(
        run(vec![a, b], i, 0., 20).unwrap_err().kind(),
        crate::error::ErrorKind::Geometry(GeometryErrorKind::GeographicGridWorkLimit { .. })
    ));
}

#[test]
fn spherical_grid_pole_meridian_subdivides_required_original_stations() {
    use crate::geographic::{AngularFactor, GeographicAxisOrientation, GeographicFrame};
    use crate::geometry::TopologyDomain;
    let grad = AngularFactor::try_new("grad", std::f64::consts::PI / 200.).unwrap();
    let frame = GeographicFrame::try_new_with_orientation(
        grad,
        grad,
        std::f64::consts::FRAC_PI_4,
        GeographicAxisOrientation::from_axis_directions(false, true),
    )
    .unwrap();
    let sphere = geographiclib_rs::Geodesic::new(6_371_000., 0.);
    let metric = crate::crs::EllipsoidMetric::for_geodesic_at_frame(&sphere, 0, frame);
    let access = || Ok(&metric);
    let context = SourceArcContext::new(TopologyDomain::Spherical(frame), Some(&access));
    let mut work = GridWork::new("required meridian stations", 5_000_000);
    let mut grid = GeographicGrid {
        size: (1., 1.),
        origin: (0.25, 0.),
        context: &context,
        work: &mut work,
    };
    let [a, b, ar, br, p, alias, foreign, near] = [
        "LINESTRING ZM(50 70 0 7,17 100 300 7)",
        "LINESTRING ZM(-88 100 320 7,50 79.8 118 7)",
        "LINESTRING ZM(17 100 300 7,50 70 0 7)",
        "LINESTRING ZM(50 79.8 118 7,-88 100 320 7)",
        "POINT ZM(50 89.8 0 7)",
        "POINT(-158 100)",
        "LINESTRING(60 80,17 100)",
        "POINT(50 99.75)",
    ]
    .map(parse);
    let [u, i] = [OverlayOp::Union, OverlayOp::Intersection];
    let expect_point = |shape: &Shape, xy: [f64; 2], z: f64| {
        let Shape::Point(p) = shape else {
            panic!("expected point: {shape:?}")
        };
        assert_eq!([p.x, p.y], xy);
        assert!((p.z().unwrap() - z).abs() < 1e-8, "{p:?}");
        assert_eq!(p.m(), Some(7.));
    };
    let pair = ready(
        grid.binary(Column::Scalar((&a).into()), Column::Scalar((&p).into()), i)
            .unwrap(),
    );
    expect_point(pair[0].as_ref().unwrap(), [50.25, 90.], 99.);
    for (a, b, p) in [(a.clone(), b, p.clone()), (ar, br, p)] {
        let both = ready(
            grid.aggregate(&rows(vec![a.clone(), b.clone()], &[]), i)
                .unwrap(),
        );
        let known = parse("LINESTRING(50.25 80,0.25 100)");
        assert_eq!(
            topology::spherical_relate(&both, &known, frame).unwrap().0,
            *b"1FFF0FFF2"
        );
        let selected = ready(
            grid.aggregate(&rows(vec![b.clone(), p.clone(), a.clone()], &[]), i)
                .unwrap(),
        );
        expect_point(&selected, [50.25, 90.], 416. / 3.);
        let shared_start = parse("POINT(50.25 80)");
        let selected = ready(
            grid.aggregate(&rows(vec![both, shared_start], &[]), i)
                .unwrap(),
        );
        expect_point(&selected, [50.25, 80.], 108.);
        let union = ready(grid.aggregate(&rows(vec![a, p, b], &[]), u).unwrap());
        let reused = ready(
            grid.aggregate(&rows(vec![union.clone(), alias.clone()], &[]), i)
                .unwrap(),
        );
        expect_point(&reused, [0.25, 100.], 310.);
        let reused = ready(
            grid.aggregate(&rows(vec![union, parse("POINT(50.25 90)")], &[]), i)
                .unwrap(),
        );
        expect_point(&reused, [50.25, 90.], 416. / 3.);
    }
    let at_pole = ready(
        grid.aggregate(&rows(vec![a.clone(), foreign], &[]), i)
            .unwrap(),
    );
    expect_point(&at_pole, [0.25, 100.], 300.);
    assert!(matches!(
        grid.aggregate(&rows(vec![a.clone(), near], &[]), i)
            .unwrap(),
        GridOutcome::Unresolved(_)
    ));
    let mut low = GridWork::new("required meridian stations", 20);
    grid.work = &mut low;
    assert!(matches!(
        grid.aggregate(&rows(vec![a, parse("POINT(50 89.8)")], &[]), i)
            .unwrap_err()
            .kind(),
        crate::error::ErrorKind::Geometry(GeometryErrorKind::GeographicGridWorkLimit { .. })
    ));
}

#[test]
fn spherical_grid_pole_incidence_uses_physical_identity_and_retains_each_meridian() {
    const LIMIT: u64 = 1_000_000;
    use crate::geographic::{AngularFactor, GeographicAxisOrientation, GeographicFrame};
    use crate::geometry::TopologyDomain;
    let grad = AngularFactor::try_new("grad", std::f64::consts::PI / 200.).unwrap();
    let frame = GeographicFrame::try_new_with_orientation(
        grad,
        grad,
        std::f64::consts::FRAC_PI_4,
        GeographicAxisOrientation::from_axis_directions(false, true),
    )
    .unwrap();
    let sphere = geographiclib_rs::Geodesic::new(6_371_000., 0.);
    let metric = crate::crs::EllipsoidMetric::for_geodesic_at_frame(&sphere, 0, frame);
    let access = || Ok(&metric);
    let context = SourceArcContext::new(TopologyDomain::Spherical(frame), Some(&access));
    let run = |input, op, y_origin, limit| {
        let mut work = GridWork::new("authored physical pole", limit);
        GeographicGrid {
            size: (1., 1.),
            origin: (0.25, y_origin),
            context: &context,
            work: &mut work,
        }
        .aggregate(&rows(input, &[]), op)
    };
    let [u, i] = [OverlayOp::Union, OverlayOp::Intersection];
    let [a, b, ar, br, p, alias] = [
        "LINESTRING ZM(50.25 70 0 1,17 100 10 20)",
        "LINESTRING ZM(-88 100 30 20,-70.75 80 50 40)",
        "LINESTRING ZM(17 100 10 20,50.25 70 0 1)",
        "LINESTRING ZM(-70.75 80 50 40,-88 100 30 20)",
        "POINT ZM(177 100 80 20)",
        "POINT(-158 100)",
    ]
    .map(parse);
    let relate = |a: &Shape, b: &Shape| topology::spherical_relate(a, b, frame).unwrap().0;
    assert_eq!(relate(&a, &b)[4], b'0');
    assert_eq!(relate(&a, &b)[0], b'F');
    let expected = parse("POINT ZM(0.25 100 40 20)");
    let pair = ready(run(vec![a.clone(), p.clone()], i, 0., LIMIT).unwrap());
    assert_eq!(pair, parse("POINT ZM(0.25 100 45 20)"));
    for input in [vec![a.clone(), b.clone(), p.clone()], vec![
        p.clone(),
        br,
        ar,
    ]] {
        assert_eq!(ready(run(input.clone(), i, 0., LIMIT).unwrap()), expected);
        let union = ready(run(input.clone(), u, 0., LIMIT).unwrap());
        let known = parse("LINESTRING(50.25 70,0.25 100,-70.75 80)");
        assert_eq!(relate(&union, &known), *b"1FFF0FFF2");
        assert_eq!(
            ready(run(vec![union, alias.clone()], i, 0., LIMIT).unwrap()),
            expected
        );
        assert!(matches!(
            run(input, u, 0., 20).unwrap_err().kind(),
            crate::error::ErrorKind::Geometry(GeometryErrorKind::GeographicGridWorkLimit { .. })
        ));
    }
    let near = parse("LINESTRING(50.25 70,50.25 99.75)");
    assert_eq!(relate(&near, &alias)[4], b'F');
    assert!(matches!(
        run(vec![near, b.clone(), p.clone()], u, 0., LIMIT).unwrap(),
        GridOutcome::Unresolved(_)
    ));
    assert!(matches!(
        run(vec![a.clone(), b.clone(), p.clone()], i, 0.25, LIMIT).unwrap(),
        GridOutcome::Incompatible(_)
    ));
    assert!(matches!(
        run(vec![a, b, p], i, -0.25, LIMIT).unwrap(),
        GridOutcome::Unresolved(_)
    ));
}

#[test]
fn spherical_grid_uses_a_seam_cell_visit_only_when_the_drawing_needs_it() {
    const LIMIT: u64 = 1_000_000;
    use crate::geometry::TopologyDomain;
    let frame = crate::geographic::GeographicFrame::crs84();
    let sphere = geographiclib_rs::Geodesic::new(6_371_000., 0.);
    let metric = crate::crs::EllipsoidMetric::for_geodesic_at_frame(&sphere, 0, frame);
    let access = || Ok(&metric);
    let context = SourceArcContext::new(TopologyDomain::Spherical(frame), Some(&access));
    let run = |input, op, step, origin, limit| {
        let mut work = GridWork::new("optional signed seam knot", limit);
        GeographicGrid {
            size: (step, 1.),
            origin: (origin, 0.),
            context: &context,
            work: &mut work,
        }
        .aggregate(&rows(input, &[]), op)
    };
    let [u, i] = [OverlayOp::Union, OverlayOp::Intersection];
    let [bow, rev, chord, root] = [
        "LINESTRING M(109 0.17 0,-109 0.17 100)",
        "LINESTRING M(-109 0.17 100,109 0.17 0)",
        "LINESTRING M(144 0 200,-144 0 200)",
        "POINT M(72 3 800)",
    ]
    .map(parse);
    let relation = |a: &Shape, b: &Shape| topology::spherical_relate(a, b, frame).unwrap().0;
    assert_eq!(relation(&bow, &chord), *b"FF1FF0102");
    assert_eq!(
        relation(&parse("LINESTRING(108 0,-108 0)"), &chord)[0],
        b'1'
    );
    // The positive latitude row is visited, but only within the two
    // closed signed seam cells: at either x=±162 wall the original
    // latitude is already below 0.5 and decreases away from the seam.
    let y = 0.17_f64.to_radians();
    let width = 71_f64.to_radians();
    let crest = (y.tan() / width.cos()).atan();
    assert!(crest.to_degrees() > 0.5);
    assert!(
        (crest.tan() * 18_f64.to_radians().cos())
            .atan()
            .to_degrees()
            < 0.5
    );
    let direct = ready(run(vec![bow.clone(), root.clone()], u, 36., 0., LIMIT).unwrap());
    assert!(!direct.any_point(|p| p.x.abs() == 180.));
    for input in [vec![bow.clone(), chord.clone(), root.clone()], vec![
        root.clone(),
        chord.clone(),
        rev,
    ]] {
        let union = ready(run(input.clone(), u, 36., 0., LIMIT).unwrap());
        let expected = parse(
            "GEOMETRYCOLLECTION(LINESTRING(108 0,-180 1,-108 0),LINESTRING(144 0,-144 0),POINT(72 3))",
        );
        assert_eq!(relation(&union, &expected), *b"1FFF0FFF2");
        let tip = ready(run(vec![union, parse("POINT(180 1)")], i, 36., 0., LIMIT).unwrap());
        let Shape::Point(p) = tip else {
            panic!("expected the reused seam knot: {tip:?}")
        };
        assert_eq!([p.x, p.y], [-180., 1.]);
        let half_angle = (width.sin() * y.cos()).asin();
        let latitude = (crest.sin() * ((2. * p.m().unwrap() / 100. - 1.) * half_angle).cos())
            .asin()
            .to_degrees();
        assert!(
            (0.5..1.5).contains(&latitude),
            "original visit: {p:?}, {latitude}"
        );
        assert!(ready(run(input.clone(), i, 36., 0., LIMIT).unwrap()).is_empty());
        assert!(matches!(
            run(input, u, 36., 0., 20).unwrap_err().kind(),
            crate::error::ErrorKind::Geometry(GeometryErrorKind::GeographicGridWorkLimit { .. })
        ));
    }
    // +180 is a literal, but its negative publication alias is absent.
    assert!(matches!(
        run(vec![bow, chord, root], u, 37., 180., LIMIT).unwrap(),
        GridOutcome::Unresolved(_)
    ));
}

#[test]
fn spherical_grid_detours_across_the_cut_without_an_authored_seam_station() {
    // Exact grad directions are metered in the trial noder as well.
    const LIMIT: u64 = 4_000_000;

    use crate::geographic::{AngularFactor, GeographicAxisOrientation, GeographicFrame};
    use crate::geometry::TopologyDomain;
    let unit = AngularFactor::try_new("grad", std::f64::consts::PI / 200.).unwrap();
    let frame = GeographicFrame::try_new_with_orientation(
        unit,
        unit,
        std::f64::consts::FRAC_PI_4,
        GeographicAxisOrientation::from_axis_directions(false, true),
    )
    .unwrap();
    let sphere = geographiclib_rs::Geodesic::new(6_371_000., 0.);
    let metric = crate::crs::EllipsoidMetric::for_geodesic_at_frame(&sphere, 0, frame);
    let access = || Ok(&metric);
    let context = SourceArcContext::new(TopologyDomain::Spherical(frame), Some(&access));
    let run = |input, op, step, origin, limit| {
        let mut work = GridWork::new("wrapped spherical detour", limit);
        GeographicGrid {
            size: (step, 1.),
            origin: (origin, 0.),
            context: &context,
            work: &mut work,
        }
        .aggregate(&rows(input, &[]), op)
    };
    let [u, i] = [OverlayOp::Union, OverlayOp::Intersection];
    let relate = |a: &Shape, b: &Shape| topology::spherical_relate(a, b, frame).unwrap().0;
    let [a, b, ar, br, root] = [
        "LINESTRING M(116 0.42 0,-116 0.42 100)",
        "LINESTRING M(198.125 -2 200,199.125 0.75 200)",
        "LINESTRING M(-116 0.42 100,116 0.42 0)",
        "LINESTRING M(199.125 0.75 200,198.125 -2 200)",
        "POINT M(140 6 900)",
    ]
    .map(parse);
    assert_eq!(relate(&a, &b), *b"FF1FF0102");
    assert!(matches!(
        run(vec![a.clone(), b.clone(), root.clone()], u, 1., 0., 200_000)
            .unwrap_err()
            .kind(),
        crate::error::ErrorKind::Geometry(GeometryErrorKind::GeographicGridWorkLimit { .. })
    ));
    let rounded = parse("LINESTRING(198 -2,199 1)");
    assert_eq!(
        relate(&parse("LINESTRING(116 0,-116 0)"), &rounded)[0],
        b'0'
    );
    // Native longitude orientation and prime meridian cancel when
    // recovering unit directions in the frame's own rotated basis.
    let unit_ray = |x: f64, y: f64| {
        let (sx, cx) = (x * std::f64::consts::PI / 200.).sin_cos();
        let (sy, cy) = (y * std::f64::consts::PI / 200.).sin_cos();
        [cy * cx, cy * sx, sy]
    };
    let [aa, bb] = [unit_ray(116., 0.42), unit_ray(-116., 0.42)];
    let angle = aa
        .into_iter()
        .zip(bb)
        .map(|(x, y)| x * y)
        .sum::<f64>()
        .acos();
    for input in [vec![a.clone(), b, root.clone()], vec![root, br, ar]] {
        let union = ready(run(input.clone(), u, 1., 0., LIMIT).unwrap());
        assert!(!union.any_point(|p| p.x.abs() == 200.));
        let mut bend = None;
        union.any_point(|p| {
            if p.y == 2. && p.m().is_some_and(|m| (0. ..100.).contains(&m)) {
                bend = Some(p);
                true
            } else {
                false
            }
        });
        let p = bend.expect("source-backed nonseam bend");
        let t = p.m().unwrap() / 100.;
        let [x, y, z] =
            std::array::from_fn(|i| ((1. - t) * angle).sin() * aa[i] + (t * angle).sin() * bb[i]);
        assert_eq!([p.x, p.y], [
            (y.atan2(x) * 200. / std::f64::consts::PI).round(),
            (z.atan2(x.hypot(y)) * 200. / std::f64::consts::PI).round()
        ]);
        let expected = parse(&format!(
            "GEOMETRYCOLLECTION(LINESTRING(116 0,{} {},-116 0),LINESTRING(198 -2,199 1),POINT(140 6))",
            p.x, p.y
        ));
        assert_eq!(relate(&union, &expected), *b"1FFF0FFF2");
        let probe = parse(&format!("POINT({} {})", p.x, p.y));
        assert_eq!(
            ready(run(vec![union, probe], i, 1., 0., LIMIT).unwrap()),
            Shape::Point(p)
        );
        assert!(ready(run(input.clone(), i, 1., 0., LIMIT).unwrap()).is_empty());
        assert!(matches!(
            run(input, u, 1., 0., 20).unwrap_err().kind(),
            crate::error::ErrorKind::Geometry(GeometryErrorKind::GeographicGridWorkLimit { .. })
        ));
    }
    let seam = parse("LINESTRING(200 -3,200 3)");
    assert_eq!(relate(&a, &seam)[0], b'0');
    let contact = ready(run(vec![a.clone(), seam.clone()], i, 1., 0., LIMIT).unwrap());
    assert!(matches!(contact,Shape::Point(p) if p.x == -200. && p.y ==2.));
    // Step 7/origin 4 retains +200 but cannot publish the other alias.
    assert!(matches!(
        run(vec![a, seam], i, 7., 4., LIMIT).unwrap(),
        GridOutcome::Unresolved(_)
    ));
}

#[test]
fn spherical_grid_repairs_a_native_crossing_between_grid_stations() {
    const LIMIT: u64 = 1_000_000;
    use crate::geometry::TopologyDomain;
    let frame = crate::geographic::GeographicFrame::crs84();
    let sphere = geographiclib_rs::Geodesic::new(6_371_000., 0.);
    let metric = crate::crs::EllipsoidMetric::for_geodesic_at_frame(&sphere, 0, frame);
    let access = || Ok(&metric);
    let context = SourceArcContext::new(TopologyDomain::Spherical(frame), Some(&access));
    let run = |input, op, limit| {
        let mut work = GridWork::new("nonliteral native trial crossing", limit);
        GeographicGrid {
            size: (1., 1.),
            origin: (0., 0.),
            context: &context,
            work: &mut work,
        }
        .aggregate(&rows(input, &[]), op)
    };
    let [u, i] = [OverlayOp::Union, OverlayOp::Intersection];
    let [a, b, root] = [
        "LINESTRING M(-75 0.42 0,75 0.42 150)",
        "LINESTRING M(0.125 -2 200,1.125 0.75 200)",
        "POINT M(20 5 900)",
    ]
    .map(parse);
    let relation = |a: &Shape, b: &Shape| topology::spherical_relate(a, b, frame).unwrap().0;
    assert_eq!(relation(&a, &b), *b"FF1FF0102");
    let chord = parse("LINESTRING(-75 0,75 0)");
    let drawn = parse("LINESTRING(0 -2,1 1)");
    // The drawn contact is strictly inside both links. The drawn
    // slant's longitude there is strictly between 0 and 1, so no grid
    // literal names this candidate crossing.
    assert_eq!(relation(&chord, &drawn)[0], b'0');
    for endpoint_longitude in ["POINT(0 0)", "POINT(1 0)"] {
        assert_eq!(relation(&drawn, &parse(endpoint_longitude))[0], b'F');
    }
    let expected =
        parse("GEOMETRYCOLLECTION(LINESTRING(-75 0,0 2,75 0),LINESTRING(0 -2,1 1),POINT(20 5))");
    for input in [vec![a.clone(), b.clone(), root.clone()], vec![
        root,
        b.clone(),
        a.clone(),
    ]] {
        let repaired = ready(run(input.clone(), u, LIMIT).unwrap());
        assert_eq!(relation(&repaired, &expected), *b"1FFF0FFF2");
        let probe = parse("POINT(0 2)");
        let result = ready(run(vec![repaired, probe], i, LIMIT).unwrap());
        assert!(
            matches!(result,Shape::Point(p) if p.x==0. && p.y==2. && p.m().is_some_and(|m|(m-75.).abs()<1e-8))
        );
        assert!(ready(run(input.clone(), i, LIMIT).unwrap()).is_empty());
        assert!(matches!(
            run(input, u, 20).unwrap_err().kind(),
            crate::error::ErrorKind::Geometry(GeometryErrorKind::GeographicGridWorkLimit { .. })
        ));
    }
    // The actual source crest visits this cell, although the explicit
    // point is not itself on the original arc. The opposed slant ends
    // below the entire cell, so it cannot donate its measure of 200.
    let probe = parse("POINT(0 2)");
    let crest = (0.42_f64.to_radians().tan() / 75_f64.to_radians().cos())
        .atan()
        .to_degrees();
    assert!((1.5..2.).contains(&crest));
    assert!(
        !topology::spherical_relate(&a, &probe, frame)
            .unwrap()
            .is_intersects()
    );
    assert!(
        !topology::spherical_relate(&drawn, &probe, frame)
            .unwrap()
            .is_intersects()
    );
    let induced = ready(run(vec![a.clone(), b.clone(), probe.clone()], u, LIMIT).unwrap());
    let expected_induced = parse("MULTILINESTRING((-75 0,0 2,75 0),(0 -2,1 1))");
    assert_eq!(relation(&induced, &expected_induced), *b"1FFF0FFF2");
    let contact = ready(run(vec![induced, probe], i, LIMIT).unwrap());
    assert!(
        matches!(contact, Shape::Point(p) if p.x == 0. && p.y == 2. && p.m().is_some_and(|m| (m - 75.).abs() < 1e-8))
    );
    let negative = parse("POINT(0 0)");
    assert_eq!(relation(&chord, &negative)[0], b'0');
    // The source misses the cell of (0,0); the tempting direct-chord
    // hit cannot become a selected point or a field donor.
    let detached = ready(run(vec![a, b, negative.clone()], u, LIMIT).unwrap());
    let expected_detached =
        parse("GEOMETRYCOLLECTION(LINESTRING(-75 0,0 2,75 0),LINESTRING(0 -2,1 1),POINT(0 0))");
    assert_eq!(relation(&detached, &expected_detached), *b"1FFF0FFF2");
    let point = ready(run(vec![detached, negative.clone()], i, LIMIT).unwrap());
    assert_eq!(point, negative);
}

#[test]
fn spherical_grid_backtracks_from_a_conflicting_turnaround() {
    const LIMIT: u64 = 1_000_000;
    use crate::geometry::TopologyDomain;
    let frame = crate::geographic::GeographicFrame::crs84();
    let sphere = geographiclib_rs::Geodesic::new(6_371_000., 0.);
    let metric = crate::crs::EllipsoidMetric::for_geodesic_at_frame(&sphere, 0, frame);
    let access = || Ok(&metric);
    let context = SourceArcContext::new(TopologyDomain::Spherical(frame), Some(&access));
    let run = |input, op, limit| {
        let mut work = GridWork::new("reversible turnaround", limit);
        GeographicGrid {
            size: (160., 1.),
            origin: (0., 0.),
            context: &context,
            work: &mut work,
        }
        .aggregate(&rows(input, &[]), op)
    };
    let [u, i] = [OverlayOp::Union, OverlayOp::Intersection];
    let bow = parse("LINESTRING Z(-75 0.4 0,75 0.4 100)");
    let other = parse("LINESTRING Z(-76 2 200,-76 3 200)");
    let root = parse("POINT Z(160 4 900)");
    let relation = |a: &Shape, b: &Shape| topology::spherical_relate(a, b, frame).unwrap().0;
    assert_eq!(relation(&bow, &other), *b"FF1FF0102");
    let first = ready(run(vec![bow.clone(), root.clone()], u, LIMIT).unwrap());
    assert!(
        first
            .any_point(|p| p.x == 0. && p.y == 2. && p.z().is_some_and(|z| (z - 50.).abs() < 1e-8)),
        "unblocked drawing: {first:?}"
    );
    assert_eq!(relation(&first, &parse("LINESTRING(0 2,0 3)"))[4], b'0');
    for input in [vec![bow.clone(), other.clone(), root.clone()], vec![
        root.clone(),
        other,
        bow,
    ]] {
        let union = ready(run(input.clone(), u, LIMIT).unwrap());
        let support =
            parse("GEOMETRYCOLLECTION(LINESTRING(0 0,0 1),LINESTRING(0 2,0 3),POINT(160 4))");
        assert_eq!(relation(&union, &support), *b"1FFF0FFF2");
        // Invert the published original interpolated Z on the minor arc, using
        // symmetry about the source midpoint to recover latitude.
        let width = 75_f64.to_radians();
        let y = 0.4_f64.to_radians();
        let half_angle = (width.sin() * y.cos()).asin();
        let crest = (y.tan() / width.cos()).atan();
        let tip = ready(run(vec![union, parse("POINT(0 1)")], i, LIMIT).unwrap());
        let Shape::Point(p) = tip else {
            panic!("expected a reused turnaround: {tip:?}")
        };
        let z = p.z().unwrap();
        let latitude = (crest.sin() * ((2. * z / 100. - 1.) * half_angle).cos())
            .asin()
            .to_degrees();
        assert!((0.5..1.5).contains(&latitude), "{p:?} at {latitude}");
        assert!(ready(run(input.clone(), i, LIMIT).unwrap()).is_empty());
        assert!(matches!(
            run(input, u, 20).unwrap_err().kind(),
            crate::error::ErrorKind::Geometry(GeometryErrorKind::GeographicGridWorkLimit { .. })
        ));
    }
    // With a lower crest the other carrier blocks the only qualified
    // turn. Exhaustion must not publish a contact, Empty or a prefix.
    let two = parse("LINESTRING(-59 0.4,59 0.4)");
    let blocks = parse("LINESTRING(61 1,61 2)");
    // 61 is outside the source and still snaps to the central column.
    assert_eq!(relation(&two, &blocks), *b"FF1FF0102");
    assert!(matches!(
        run(vec![two, blocks, root], u, LIMIT).unwrap(),
        GridOutcome::Unresolved(_)
    ));
}

#[test]
fn held_radian_grid_transports_a_moved_ring_side_and_original_rim_clock() {
    use crate::geographic::{AngularFactor, GeographicAxisOrientation};
    use crate::geometry::types::{SurfaceRing, SurfaceSide};
    use crate::geometry::{Polygon, TopologyDomain};
    let radians = AngularFactor::try_new("radian", 1.).unwrap();
    let frame = crate::geographic::GeographicFrame::try_new_with_orientation(
        radians,
        radians,
        0.27,
        GeographicAxisOrientation::from_axis_directions(false, false),
    )
    .unwrap();
    let sphere = geographiclib_rs::Geodesic::new(6_371_000., 0.);
    let metric = crate::crs::EllipsoidMetric::for_geodesic_at_frame(&sphere, 0, frame);
    let access = || Ok(&metric);
    let context = SourceArcContext::new(TopologyDomain::Spherical(frame), Some(&access));
    let surface = |wkt, side| {
        let Shape::Polygon(raw) = parse(wkt) else {
            unreachable!()
        };
        Shape::Polygon(Polygon::surface(
            SurfaceRing::new(raw.shell().unwrap().clone(), side),
            vec![],
        ))
    };
    let run = |operands, op| {
        let mut work = GridWork::new("held radian area", 1_000_000);
        GeographicGrid {
            size: (0.125, 0.125),
            origin: (0., 0.),
            context: &context,
            work: &mut work,
        }
        .aggregate(&rows(operands, &[]), op)
        .unwrap()
    };
    let relate = |a: &Shape, b: &Shape| topology::spherical_relate(a, b, frame).unwrap();
    let contact = parse("POINT ZM(-0.39 0 90 7)");
    let sample = parse("POINT(-0.375 0)");
    let inside = parse("POINT(0 0)");
    let outside = parse("POINT(0.75 0)");
    let expected = "POLYGON((-0.375 -0.375,0.375 -0.375,0.375 0.375,-0.375 0.375,-0.375 -0.375))";
    for (side, occupied, excluded) in [
        (SurfaceSide::Left, &inside, &outside),
        (SurfaceSide::Right, &outside, &inside),
    ] {
        let original = surface(
            "POLYGON ZM((-0.39 -0.39 10 7,0.39 -0.39 20 7,0.39 0.39 30 7,-0.39 0.39 70 7,-0.39 -0.39 10 7))",
            side,
        );
        assert!(relate(&original, occupied).is_intersects());
        assert!(!relate(&original, excluded).is_intersects());
        assert!(relate(&original, &contact).is_intersects());
        let result = run(vec![original.clone(), contact.clone()], OverlayOp::Union);
        let GridOutcome::Ready(union) = result else {
            panic!("{side:?}: {result:?}");
        };
        assert!(relate(&union, &surface(expected, side)).is_equal_topo());
        assert!(relate(&union, occupied).is_intersects());
        assert!(!relate(&union, excluded).is_intersects());
        let read = topology::spherical_overlay(
            &[&union, &sample],
            OverlayOp::Intersection,
            false,
            &context,
        )
        .unwrap();
        let Shape::Point(p) = read else {
            panic!("{read:?}");
        };
        assert!(
            (p.z().unwrap() - 65.).abs() < 1e-8 && p.m() == Some(7.),
            "{p:?}"
        );
        let result = run(vec![contact.clone(), original], OverlayOp::Intersection);
        let GridOutcome::Ready(Shape::Point(p)) = result else {
            panic!("{side:?}: {result:?}");
        };
        assert_eq!([p.x, p.y], [-0.375, 0.]);
        assert!(
            (p.z().unwrap() - 65.).abs() < 1e-8 && p.m() == Some(7.),
            "{p:?}"
        );
    }
}

#[test]
fn held_radian_grid_locates_a_transverse_rim_event_on_its_original_cell() {
    use crate::geographic::{AngularFactor, GeographicAxisOrientation};
    use crate::geometry::types::{SurfaceRing, SurfaceSide};
    use crate::geometry::{Polygon, TopologyDomain};
    let radians = AngularFactor::try_new("radian", 1.).unwrap();
    let frame = crate::geographic::GeographicFrame::try_new_with_orientation(
        radians,
        radians,
        0.27,
        GeographicAxisOrientation::from_axis_directions(false, false),
    )
    .unwrap();
    let sphere = geographiclib_rs::Geodesic::new(6_371_000., 0.);
    let metric = crate::crs::EllipsoidMetric::for_geodesic_at_frame(&sphere, 0, frame);
    let access = || Ok(&metric);
    let context = SourceArcContext::new(TopologyDomain::Spherical(frame), Some(&access));
    let Shape::Polygon(raw) = parse(
        "POLYGON ZM((-0.39 -0.39 10 7,0.39 -0.39 10 7,0.39 0.39 10 7,-0.39 0.39 10 7,-0.39 -0.39 10 7))",
    ) else {
        unreachable!()
    };
    let area = Shape::Polygon(Polygon::surface(
        SurfaceRing::new(raw.shell().unwrap().clone(), SurfaceSide::Left),
        vec![],
    ));
    // The original great-circle rim bends south. The meridian meets it
    // at the independently determined original latitude, not at the
    // native grid row that will carry this crossing.
    let latitude = -(0.39_f64.tan() * 0.2_f64.cos() / 0.39_f64.cos()).atan();
    assert!((-0.4375..-0.3125).contains(&latitude));
    let expected = parse("LINESTRING(0.25 -0.375,0.25 0)");
    let contact = parse("POINT(0.25 -0.375)");
    for (i, raw) in [
        "LINESTRING ZM(0.2 -0.75 0 7,0.2 0 75 7)",
        "LINESTRING ZM(0.2 0 75 7,0.2 -0.75 0 7)",
    ]
    .into_iter()
    .enumerate()
    {
        let line = parse(raw);
        let mut inputs = vec![area.clone(), line];
        if i == 1 {
            inputs.reverse();
        }
        let mut work = GridWork::new("held radian original transverse rim", 1_000_000);
        let selected = GeographicGrid {
            size: (0.125, 0.125),
            origin: (0., 0.),
            context: &context,
            work: &mut work,
        }
        .aggregate(&rows(inputs, &[]), OverlayOp::Intersection)
        .unwrap();
        let GridOutcome::Ready(shape) = selected else {
            panic!("{selected:?}");
        };
        assert!(
            topology::spherical_relate(&shape, &expected, frame)
                .unwrap()
                .is_equal_topo()
        );
        let sample = topology::spherical_overlay(
            &[&shape, &contact],
            OverlayOp::Intersection,
            false,
            &context,
        )
        .unwrap();
        let Shape::Point(p) = sample else {
            panic!("{sample:?}");
        };
        assert!(
            (p.z().unwrap() - f64::midpoint(10., 100. * (latitude + 0.75))).abs() < 1e-8
                && p.m() == Some(7.),
            "{p:?}"
        );
    }
}

#[test]
fn spherical_grid_reconstructs_a_positive_length_same_pin_excursion() {
    const LIMIT: u64 = 1_000_000;
    use crate::geometry::TopologyDomain;
    let frame = crate::geographic::GeographicFrame::crs84();
    let sphere = geographiclib_rs::Geodesic::new(6_371_000., 0.);
    let metric = crate::crs::EllipsoidMetric::for_geodesic_at_frame(&sphere, 0, frame);
    let access = || Ok(&metric);
    let context = SourceArcContext::new(TopologyDomain::Spherical(frame), Some(&access));
    let aggregate = |input, op, limit| {
        let mut work = GridWork::new("same-pin excursion", limit);
        GeographicGrid {
            size: (120., 1.),
            origin: (0., 0.),
            context: &context,
            work: &mut work,
        }
        .aggregate(&rows(input, &[]), op)
    };
    let binary = |a: &Shape, b: &Shape, op| {
        let mut work = GridWork::new("same-pin excursion", LIMIT);
        ready(
            GeographicGrid {
                size: (120., 1.),
                origin: (0., 0.),
                context: &context,
                work: &mut work,
            }
            .binary(Column::Scalar(a.into()), Column::Scalar(b.into()), op)
            .unwrap(),
        )
        .pop()
        .unwrap()
        .unwrap()
    };
    let [u, i] = [OverlayOp::Union, OverlayOp::Intersection];
    let root = parse("POINT ZM(0 0 90 20)");
    let remote = parse("POINT ZM(120 3 800 70)");
    for (word, reverse) in [
        ("LINESTRING ZM(-59 0.4 10 20,59 0.4 110 20)", false),
        ("LINESTRING ZM(59 0.4 110 20,-59 0.4 10 20)", true),
    ] {
        let line = parse(word);
        assert_eq!(
            topology::spherical_relate(&line, &root, frame).unwrap().0[0],
            b'F'
        );
        // The complete longitude range snaps to x=0; the crest is
        // strictly inside the only other occupied latitude bin. The
        // two directed uses form one selected segment, not two donors.
        let crest = (0.4_f64.to_radians().tan() / 59_f64.to_radians().cos())
            .atan()
            .to_degrees();
        assert!((0.5..1.5).contains(&crest));
        assert_eq!(binary(&line, &root, i), parse("POINT ZM(0 0 70 20)"));
        let mixed = parse(&format!(
            "GEOMETRYCOLLECTION ZM({word},POINT ZM(120 3 800 70))"
        ));
        let mut input = vec![mixed, root.clone()];
        if reverse {
            input.reverse();
        }
        assert_eq!(
            ready(aggregate(input.clone(), i, LIMIT).unwrap()),
            parse("POINT ZM(0 0 70 20)")
        );
        let union = ready(aggregate(input.clone(), u, LIMIT).unwrap());
        let support = parse("GEOMETRYCOLLECTION(LINESTRING(0 0,0 1),POINT(120 3))");
        assert_eq!(
            topology::spherical_relate(&union, &support, frame)
                .unwrap()
                .0,
            *b"1FFF0FFF2"
        );
        assert_eq!(binary(&union, &remote, i), remote);
        assert_eq!(
            binary(&union, &parse("POINT(0 0)"), i),
            parse("POINT ZM(0 0 70 20)")
        );
        let Shape::Point(tip) = binary(&union, &parse("POINT(0 1)"), i) else {
            panic!("missing original turn")
        };
        assert_eq!([tip.x, tip.y], [0., 1.]);
        assert!((tip.z().unwrap() - 60.).abs() < 1e-8 && tip.m() == Some(20.));
        assert!(matches!(
            aggregate(input, u, 20).unwrap_err().kind(),
            crate::error::ErrorKind::Geometry(GeometryErrorKind::GeographicGridWorkLimit { .. })
        ));
    }
    // Both endpoints are strictly inside the only longitude cell
    // visited by the monotone original minor arc. Its latitude is
    // positive and attains the crest checked above at longitude zero:
    // the complete image vocabulary is {(0,0), (0,1)}. Any live
    // return must reach the tip, hence meet the independently snapped
    // Point there even though the original Point is outside the arc.
    let off_arc = parse("POINT ZM(59.25 1 90 20)");
    let tip = parse("POINT ZM(0 1 75 20)");
    let full_support = parse("LINESTRING(0 0,0 1)");
    for (word, reverse) in [
        ("LINESTRING ZM(-59 0.4 10 20,59 0.4 110 20)", false),
        ("LINESTRING ZM(59 0.4 110 20,-59 0.4 10 20)", true),
    ] {
        let line = parse(word);
        assert_eq!(
            topology::spherical_relate(&line, &off_arc, frame)
                .unwrap()
                .0[0],
            b'F'
        );
        let mut input = vec![line, off_arc.clone()];
        if reverse {
            input.reverse();
        }
        let hit = ready(aggregate(input.clone(), i, LIMIT).unwrap());
        let Shape::Point(p) = hit else {
            panic!("{hit:?}");
        };
        // The original midpoint owns row 1 and votes Z60 once; the
        // independent stored Point votes Z90, not a second line pass.
        assert_eq!([p.x, p.y], [0., 1.]);
        assert!((p.z().unwrap() - 75.).abs() < 1e-8 && p.m() == Some(20.));
        let union = ready(aggregate(input, u, LIMIT).unwrap());
        assert!(
            topology::spherical_relate(&union, &full_support, frame)
                .unwrap()
                .is_equal_topo(),
            "{union:?}"
        );
        let readback =
            topology::spherical_overlay(&[&union, &parse("POINT(0 1)")], i, false, &context)
                .unwrap();
        let Shape::Point(p) = readback else {
            panic!("{readback:?}");
        };
        let Shape::Point(expected) = &tip else {
            unreachable!()
        };
        assert_eq!([p.x, p.y], [expected.x, expected.y]);
        assert!((p.z().unwrap() - expected.z().unwrap()).abs() < 1e-8 && p.m() == expected.m());
    }
    let bow = parse("LINESTRING(-59 0.4,59 0.4)");
    // A different line can share the mandatory pin without sharing a run.
    let detached = parse("LINESTRING(0 -1,0 -0.125)");
    assert_eq!(
        topology::spherical_relate(&bow, &detached, frame)
            .unwrap()
            .0[0],
        b'F'
    );
    let selected = ready(aggregate(vec![bow, detached], i, LIMIT).unwrap());
    assert_eq!(selected, parse("POINT(0 0)"));
}

#[test]
fn spherical_grid_keeps_original_vertices_of_a_confined_run_in_a_live_path() {
    const LIMIT: u64 = 1_000_000;
    use crate::geometry::TopologyDomain;
    let frame = crate::geographic::GeographicFrame::crs84();
    let sphere = geographiclib_rs::Geodesic::new(6_371_000., 0.);
    let metric = crate::crs::EllipsoidMetric::for_geodesic_at_frame(&sphere, 0, frame);
    let access = || Ok(&metric);
    let context = SourceArcContext::new(TopologyDomain::Spherical(frame), Some(&access));
    let aggregate = |input, op, size, limit| {
        let mut work = GridWork::new("confined original spans", limit);
        GeographicGrid {
            size,
            origin: (0., 0.),
            context: &context,
            work: &mut work,
        }
        .aggregate(&rows(input, &[]), op)
    };
    let binary = |a: &Shape, b: &Shape, op| {
        let mut work = GridWork::new("confined original spans", LIMIT);
        ready(
            GeographicGrid {
                size: (1., 1.),
                origin: (0., 0.),
                context: &context,
                work: &mut work,
            }
            .binary(Column::Scalar(a.into()), Column::Scalar(b.into()), op)
            .unwrap(),
        )
        .pop()
        .unwrap()
        .unwrap()
    };
    let [u, i] = [OverlayOp::Union, OverlayOp::Intersection];
    for (line, reverse) in [
        (
            "LINESTRING ZM(-2 0 0 20,-0.25 0 30 20,0 0 80 20,0.25 0 50 20,2 0 120 70)",
            false,
        ),
        (
            "LINESTRING ZM(2 0 120 70,0.25 0 50 20,0 0 80 20,-0.25 0 30 20,-2 0 0 20)",
            true,
        ),
    ] {
        let source = parse(&format!(
            "GEOMETRYCOLLECTION ZM({line},POINT ZM(5 2 800 90))"
        ));
        let probes = parse("GEOMETRYCOLLECTION(POINT ZM(0 0 100 20),POINT(1.125 0))");
        // The two joins around the middle stored vertex are confined.
        // The middle vertex votes once, and 1.125 is halfway along the
        // original edge from 0.25 to 2 (not the drawn edge from 0 to 2).
        let check = |shape: Shape, reuse: bool| {
            let Shape::MultiPoint(points) = shape else {
                panic!("expected the selected points: {shape:?}");
            };
            assert_eq!(points.iter().count(), if reuse { 3 } else { 2 });
            for p in &points {
                match (p.x, p.y) {
                    (0., 0.) => assert_eq!((p.z(), p.m()), (Some(65.), Some(20.))),
                    (1., 0.) => {
                        assert!((p.z().unwrap() - 85.).abs() < 1e-10);
                        assert!((p.m().unwrap() - 45.).abs() < 1e-10);
                    },
                    (5., 2.) if reuse => assert_eq!((p.z(), p.m()), (Some(800.), Some(90.))),
                    _ => panic!("unexpected selected point: {p:?}"),
                }
            }
            assert!(points.iter().any(|p| p.x == 0.) && points.iter().any(|p| p.x == 1.));
            assert_eq!(points.iter().any(|p| p.x == 5.), reuse);
        };
        check(binary(&source, &probes, i), false);
        let mut input = vec![source, probes];
        if reverse {
            input.reverse();
        }
        check(
            ready(aggregate(input.clone(), i, (1., 1.), LIMIT).unwrap()),
            false,
        );
        let union = ready(aggregate(input.clone(), u, (1., 1.), LIMIT).unwrap());
        check(
            binary(&union, &parse("MULTIPOINT((0 0),(1 0),(5 2),(5 3))"), i),
            true,
        );
        assert!(matches!(
            aggregate(input, u, (1., 1.), 20).unwrap_err().kind(),
            crate::error::ErrorKind::Geometry(GeometryErrorKind::GeographicGridWorkLimit { .. })
        ));
    }
    let outward = parse("LINESTRING(-120 0.4,-59 0.4,59 0.4,120 0.4)");
    let recovered =
        ready(aggregate(vec![outward, parse("POINT(120 2)")], u, (120., 1.), LIMIT).unwrap());
    assert!(recovered.any_point(|p| [p.x, p.y] == [0., 1.]));
}

#[test]
fn spherical_grid_drops_only_whole_confined_line_members() {
    const LIMIT: u64 = 1_000_000;
    use crate::geometry::TopologyDomain;
    let frame = crate::geographic::GeographicFrame::crs84();
    let sphere = geographiclib_rs::Geodesic::new(6_371_000., 0.);
    let metric = crate::crs::EllipsoidMetric::for_geodesic_at_frame(&sphere, 0, frame);
    let access = || Ok(&metric);
    let context = SourceArcContext::new(TopologyDomain::Spherical(frame), Some(&access));
    let aggregate = |input, op, spacing, limit| {
        let mut work = GridWork::new("whole spherical line member", limit);
        GeographicGrid {
            size: (spacing, 1.),
            origin: (0., 0.),
            context: &context,
            work: &mut work,
        }
        .aggregate(&rows(input, &[]), op)
    };
    let binary = |a: &Shape, b: &Shape, op| {
        let mut work = GridWork::new("whole spherical line member", LIMIT);
        ready(
            GeographicGrid {
                size: (1., 1.),
                origin: (0., 0.),
                context: &context,
                work: &mut work,
            }
            .binary(Column::Scalar(a.into()), Column::Scalar(b.into()), op)
            .unwrap(),
        )
        .pop()
        .unwrap()
        .unwrap()
    };
    let [u, i] = [OverlayOp::Union, OverlayOp::Intersection];
    let dead_wkt = "LINESTRING ZM(0.125 -0.125 800 801,0.25 0.125 900 901,0.375 0.25 1000 1001)";
    let dead = parse(dead_wkt);
    let mix = parse(&format!(
        "GEOMETRYCOLLECTION ZM({dead_wkt},LINESTRING ZM(4 2 60 40,6 2 70 40),POINT ZM(0 0 50 23),POINT ZM(8 3 80 80))"
    ));
    let line = parse("LINESTRING ZM(-3 0 10 23,3 0 10 23)");
    assert_eq!(
        topology::spherical_relate(&dead, &line, frame).unwrap().0[0],
        b'0'
    );
    let expected = parse("POINT ZM(0 0 30 23)");
    assert_eq!(binary(&line, &mix, i), expected);
    assert_eq!(binary(&mix, &line, i), expected);
    assert!(matches!(
        ready(aggregate(vec![dead.clone()], u, 1., LIMIT).unwrap()),
        Shape::Empty(crate::geometry::GeometryKind::LineString, _)
    ));
    for input in [vec![dead.clone(), mix.clone(), line.clone()], vec![
        line,
        mix,
        dead.clone(),
    ]] {
        assert!(ready(aggregate(input.clone(), i, 1., LIMIT).unwrap()).is_empty());
        let combined = ready(aggregate(input.clone(), u, 1., LIMIT).unwrap());
        let probes = parse("MULTIPOINT((0 0),(4 2),(8 3),(9 9))");
        assert_eq!(
            binary(&combined, &probes, i).normalize().unwrap(),
            parse("MULTIPOINT ZM((0 0 30 23),(4 2 60 40),(8 3 80 80))")
                .normalize()
                .unwrap()
        );
        assert!(matches!(
            aggregate(input, u, 1., 20).unwrap_err().kind(),
            crate::error::ErrorKind::Geometry(GeometryErrorKind::GeographicGridWorkLimit { .. })
        ));
    }
    // With width 120, both ends select (0,0), but the true great-circle
    // midpoint is north of latitude 0.5 and therefore outside that cell.
    let midpoint_lat = (0.4_f64.to_radians().tan() / 59_f64.to_radians().cos())
        .atan()
        .to_degrees();
    assert!((0.5..1.5).contains(&midpoint_lat));
    let bow = parse("LINESTRING(-59 0.4,59 0.4)");
    let live = parse("LINESTRING(120 -2,120 2)");
    let point = parse("POINT(0 0)");
    let otherwise = ready(aggregate(vec![live.clone(), point.clone()], u, 120., LIMIT).unwrap());
    assert!(!otherwise.is_empty());
    let recovered = ready(aggregate(vec![dead, live, bow, point], u, 120., LIMIT).unwrap());
    assert!(recovered.any_point(|p| [p.x, p.y] == [0., 1.]));
}

#[test]
fn spherical_grid_coalesces_independent_endpoint_and_point_occurrences() {
    use crate::geometry::TopologyDomain;
    let frame = crate::geographic::GeographicFrame::crs84();
    let domain = TopologyDomain::Spherical(frame);
    let context = SourceArcContext::<crate::crs::GeodesicMetric>::new(domain, None);
    let run = |input, op, limit| {
        let mut work = GridWork::new("spherical mandatory station groups", limit);
        GeographicGrid {
            size: (1., 1.),
            origin: (0., 0.),
            context: &context,
            work: &mut work,
        }
        .aggregate(&rows(input, &[]), op)
    };
    let binary = |a: &Shape, b: &Shape, op| {
        let mut work = GridWork::new("spherical mandatory station groups", 100_000);
        ready(
            GeographicGrid {
                size: (1., 1.),
                origin: (0., 0.),
                context: &context,
                work: &mut work,
            }
            .binary(Column::Scalar(a.into()), Column::Scalar(b.into()), op)
            .unwrap(),
        )
        .pop()
        .unwrap()
        .unwrap()
    };
    let groups = [
        [
            "LINESTRING ZM(-2 0.25 0 1,-0.25 0.25 10 20)",
            "LINESTRING ZM(0.25 -0.25 30 20,2 -2 50 60)",
            "POINT ZM(0 0 80 20)",
            "POINT ZM(0.125 0 120 20)",
        ],
        [
            "LINESTRING ZM(-0.25 0.25 10 20,-2 0.25 0 1)",
            "LINESTRING ZM(2 -2 50 60,0.25 -0.25 30 20)",
            "POINT ZM(0 0 80 20)",
            "POINT ZM(0.125 0 120 20)",
        ],
    ];
    for (i, input) in groups.into_iter().enumerate() {
        let [a, b, p, q] = input.map(parse);
        assert_eq!(
            topology::spherical_relate(&a, &b, frame).unwrap().0,
            *b"FF1FF0102"
        );
        let mixed = parse(&format!(
            "GEOMETRYCOLLECTION ZM({},{},{})",
            input[1], input[2], input[3]
        ));
        let expected = parse("POINT ZM(0 0 60 20)");
        assert_eq!(binary(&a, &mixed, OverlayOp::Intersection), expected);
        assert_eq!(binary(&mixed, &a, OverlayOp::Intersection), expected);
        let mut rows = vec![a, b, p, q];
        if i == 1 {
            rows.reverse();
        }
        assert_eq!(
            ready(run(rows.clone(), OverlayOp::Intersection, 100_000).unwrap()),
            expected
        );
        let union = ready(run(rows.clone(), OverlayOp::Union, 100_000).unwrap());
        let mut conflicting = rows.clone();
        conflicting.push(parse("POINT ZM(0 0 60 40)"));
        assert_eq!(
            ready(run(conflicting, OverlayOp::Intersection, 100_000).unwrap()),
            parse("POINT Z(0 0 60)")
        );
        assert_eq!(
            binary(
                &union,
                &parse("MULTIPOINT((0 0),(0 1))"),
                OverlayOp::Intersection
            ),
            expected
        );
        assert!(matches!(
            run(rows, OverlayOp::Union, 20).unwrap_err().kind(),
            crate::error::ErrorKind::Geometry(GeometryErrorKind::GeographicGridWorkLimit { .. })
        ));
    }
}

#[test]
fn spherical_grid_joint_retry_removes_an_avoidable_shared_chord() {
    const LIMIT: u64 = 1_000_000;
    use crate::geographic::{AngularFactor, GeographicAxisOrientation, GeographicFrame};
    use crate::geometry::TopologyDomain;
    let unit = AngularFactor::try_new("grad", std::f64::consts::PI / 200.).unwrap();
    let frame = GeographicFrame::try_new_with_orientation(
        unit,
        unit,
        std::f64::consts::FRAC_PI_4,
        GeographicAxisOrientation::from_axis_directions(false, true),
    )
    .unwrap();
    let sphere = geographiclib_rs::Geodesic::new(6_371_000., 0.);
    let metric = crate::crs::EllipsoidMetric::for_geodesic_at_frame(&sphere, 0, frame);
    let access = || Ok(&metric);
    let context = SourceArcContext::new(TopologyDomain::Spherical(frame), Some(&access));
    let run = |shapes, op, limit| {
        let mut work = GridWork::new("joint supported chord detour", limit);
        GeographicGrid {
            size: (1., 1.),
            origin: (0., 0.),
            context: &context,
            work: &mut work,
        }
        .aggregate(&rows(shapes, &[]), op)
    };
    let [u, i] = [OverlayOp::Union, OverlayOp::Intersection];
    for (bowed, chord, reverse) in [
        (
            "LINESTRING ZM(-66 0.4 0 0,66 0.4 132 132)",
            "LINESTRING Z(-40 0 900,40 0 900)",
            false,
        ),
        (
            "LINESTRING ZM(66 0.4 132 132,-66 0.4 0 0)",
            "LINESTRING Z(40 0 900,-40 0 900)",
            true,
        ),
    ] {
        let [bowed, chord] = [bowed, chord].map(parse);
        assert_eq!(
            topology::spherical_relate(&bowed, &chord, frame).unwrap().0[0],
            b'F'
        );
        let collapsed_chord = parse("LINESTRING(-66 0,66 0)");
        assert_eq!(
            topology::spherical_relate(&collapsed_chord, &chord, frame)
                .unwrap()
                .0[0],
            b'1'
        );
        let operands = || {
            if reverse {
                vec![chord.clone(), bowed.clone()]
            } else {
                vec![bowed.clone(), chord.clone()]
            }
        };
        assert!(ready(run(operands(), i, LIMIT).unwrap()).is_empty());
        let union = ready(run(operands(), u, LIMIT).unwrap());
        assert!(union.any_point(|p| p.x == 0.
            && p.y == 1.
            && (p.z().unwrap() - 66.).abs() < 1e-8
            && (p.m().unwrap() - 66.).abs() < 1e-8));
        let reuse = ready(run(vec![union, parse("POINT(0 1)")], i, LIMIT).unwrap());
        let Shape::Point(p) = reuse else {
            panic!("expected reused bend")
        };
        assert_eq!([p.x, p.y], [0., 1.]);
        assert!((p.z().unwrap() - 66.).abs() < 1e-8 && (p.m().unwrap() - 66.).abs() < 1e-8);
        assert!(matches!(
            run(operands(), u, 20).unwrap_err().kind(),
            crate::error::ErrorKind::Geometry(GeometryErrorKind::GeographicGridWorkLimit { .. })
        ));
        // Coalesced endpoints are mandatory; the coincident chord is not.
        let hit = ready(run(vec![bowed, collapsed_chord], i, LIMIT).unwrap());
        assert_eq!(
            hit.normalize().unwrap(),
            parse("MULTIPOINT ZM((-66 0 0 0),(66 0 132 132))")
                .normalize()
                .unwrap()
        );
    }
}

#[test]
fn spherical_grid_joint_slot_cursor_finds_a_bend_outside_the_fast_set() {
    const LIMIT: u64 = 1_000_000;
    use crate::geometry::TopologyDomain;
    let frame = crate::geographic::GeographicFrame::crs84();
    let sphere = geographiclib_rs::Geodesic::new(6_371_000., 0.);
    let metric = crate::crs::EllipsoidMetric::for_geodesic_at_frame(&sphere, 0, frame);
    let access = || Ok(&metric);
    let context = SourceArcContext::new(TopologyDomain::Spherical(frame), Some(&access));
    let run = |input, op, limit| {
        let mut work = GridWork::new("lazy joint slot domains", limit);
        GeographicGrid {
            size: (1., 1.),
            origin: (0., 0.),
            context: &context,
            work: &mut work,
        }
        .aggregate(&rows(input, &[]), op)
    };
    let [a, b, c] = [
        "LINESTRING M(-60 0.26 0,60 0.26 120)",
        "LINESTRING M(-40 0 500,40 0 500)",
        "LINESTRING M(0 1 900,0 3 900)",
    ]
    .map(parse);
    let relation = |a: &Shape, b: &Shape| topology::spherical_relate(a, b, frame).unwrap().0;
    for (p, q) in [(&a, &b), (&a, &c), (&b, &c)] {
        assert_eq!(relation(p, q)[0], b'F');
    }
    let old = ready(run(vec![a.clone(), b.clone()], OverlayOp::Union, LIMIT).unwrap());
    assert!(old.any_point(|p| p.x == 0. && p.y == 1. && p.m() == Some(60.)));
    // The customary midpoint is blocked by C. The source is below 0.5
    // in both ±40 longitude cells, so those conflict columns cannot
    // supply a bend above the equatorial chord.
    let cusp = parse("LINESTRING(-60 0,0 1,60 0)");
    assert_eq!(relation(&cusp, &c)[1], b'0');
    let union = ready(
        run(
            vec![a.clone(), b.clone(), c.clone()],
            OverlayOp::Union,
            LIMIT,
        )
        .unwrap(),
    );
    let Shape::MultiLineString(lines) = union else {
        panic!("expected disjoint output: {union:?}")
    };
    let parts = lines
        .iter()
        .map(|line| Shape::LineString(line.clone()))
        .collect::<Vec<_>>();
    assert_eq!(parts.len(), 3);
    for (i, p) in parts.iter().enumerate() {
        for q in &parts[..i] {
            assert_eq!(relation(p, q)[0], b'F');
        }
    }
    assert!(
        parts.iter().any(|s| s.any_point(|p| p.x != 0.
            && p.x.abs() != 40.
            && p.y == 1.
            && p.m().is_some_and(|m| (m - 60. - p.x).abs() < 0.55))),
        "{parts:?}"
    );
    assert!(
        ready(
            run(
                vec![c.clone(), b.clone(), a.clone()],
                OverlayOp::Intersection,
                LIMIT
            )
            .unwrap()
        )
        .is_empty()
    );
    assert!(matches!(
        run(vec![a, b, c], OverlayOp::Union, 20).unwrap_err().kind(),
        crate::error::ErrorKind::Geometry(GeometryErrorKind::GeographicGridWorkLimit { .. })
    ));
}

#[test]
fn spherical_grid_joint_keeps_an_edit_that_moves_the_only_conflict() {
    const LIMIT: u64 = 1_000_000;
    use crate::geometry::TopologyDomain;
    let frame = crate::geographic::GeographicFrame::crs84();
    let sphere = geographiclib_rs::Geodesic::new(6_371_000., 0.);
    let metric = crate::crs::EllipsoidMetric::for_geodesic_at_frame(&sphere, 0, frame);
    let access = || Ok(&metric);
    let context = SourceArcContext::new(TopologyDomain::Spherical(frame), Some(&access));
    let run = |input, op, limit| {
        let mut work = GridWork::new("coupled choices", limit);
        GeographicGrid {
            size: (10., 1.),
            origin: (0., 0.),
            context: &context,
            work: &mut work,
        }
        .aggregate(&rows(input, &[]), op)
    };
    let [a, b, p, q] = [
        "LINESTRING M(-84.8 -0.77 0,84.8 0.51 100)",
        "LINESTRING M(-100 10 400,-100 20 401)",
        "POINT M(0 0 500)",
        "POINT M(40 0 600)",
    ]
    .map(parse);
    let hits = |a: &Shape, b: &Shape| topology::spherical_relate(a, b, frame).unwrap().0[0] == b'0';
    assert!(!hits(&a, &p) && !hits(&a, &q));
    let direct = parse("LINESTRING(-80 -1,80 1)");
    let first = parse("LINESTRING(-80 -1,0 -1,80 1)");
    let second = parse("LINESTRING(-80 -1,0 -1,40 -1,80 1)");
    assert!(hits(&direct, &p) && !hits(&direct, &q));
    assert!(!hits(&first, &p) && hits(&first, &q));
    assert!(!hits(&second, &p) && !hits(&second, &q));
    let operands = vec![a, b, p.clone(), q.clone()];
    for input in [operands.clone(), operands.into_iter().rev().collect()] {
        let union = ready(run(input.clone(), OverlayOp::Union, LIMIT).unwrap());
        // Verify both accepted measures by independently mapping them back to
        // the minor arc and applying the native affine grid to that ray.
        let unit = |x: f64, y: f64| {
            let (sx, cx) = x.to_radians().sin_cos();
            let (sy, cy) = y.to_radians().sin_cos();
            [cy * cx, cy * sx, sy]
        };
        let [aa, bb] = [unit(-84.8, -0.77), unit(84.8, 0.51)];
        let angle = aa
            .into_iter()
            .zip(bb)
            .map(|(x, y)| x * y)
            .sum::<f64>()
            .acos();
        for site in [0., 40.] {
            assert!(
                union.any_point(|k| {
                    let Some(m) = k.m() else {
                        return false;
                    };
                    if k.x != site || k.y != -1. || !(0. < m && m < 100.) {
                        return false;
                    }
                    let t = m / 100.;
                    let [x, y, z] = std::array::from_fn(|i| {
                        ((1. - t) * angle).sin() * aa[i] + (t * angle).sin() * bb[i]
                    });
                    k.x == (y.atan2(x).to_degrees() / 10.).round() * 10.
                        && k.y == z.atan2(x.hypot(y)).to_degrees().round()
                }),
                "accepted drawing: {union:?}"
            );
        }
        assert!(ready(run(input.clone(), OverlayOp::Intersection, LIMIT).unwrap()).is_empty());
        for pin in [&p, &q] {
            assert_eq!(
                ready(
                    run(
                        vec![union.clone(), pin.clone()],
                        OverlayOp::Intersection,
                        LIMIT
                    )
                    .unwrap()
                ),
                *pin
            );
        }
        assert!(matches!(
            run(input, OverlayOp::Union, 20).unwrap_err().kind(),
            crate::error::ErrorKind::Geometry(GeometryErrorKind::GeographicGridWorkLimit { .. })
        ));
    }
}

#[test]
fn spherical_grid_joint_retry_retracts_a_locally_valid_lower_bend() {
    const LIMIT: u64 = 1_000_000;
    use crate::geometry::TopologyDomain;
    let frame = crate::geographic::GeographicFrame::crs84();
    let sphere = geographiclib_rs::Geodesic::new(6_371_000., 0.);
    let metric = crate::crs::EllipsoidMetric::for_geodesic_at_frame(&sphere, 0, frame);
    let access = || Ok(&metric);
    let context = SourceArcContext::new(TopologyDomain::Spherical(frame), Some(&access));
    let run = |shapes, op, limit| {
        let mut work = GridWork::new("coupled spherical chords", limit);
        GeographicGrid {
            size: (1., 1.),
            origin: (0., 0.),
            context: &context,
            work: &mut work,
        }
        .aggregate(&rows(shapes, &[]), op)
    };
    let [a, b, c] = [
        "LINESTRING M(-60 0.4 100,60 0.4 100)",
        "LINESTRING M(-72 0.45362 0,72 0.47362 100)",
        "LINESTRING M(0 0 900,40 0 900)",
    ]
    .map(parse);
    let [u, i] = [OverlayOp::Union, OverlayOp::Intersection];
    // B alone can clear C with the lower bend. With A present that
    // first route blocks A: A's source can reach y=1 but not y=2, and
    // a y=1 cusp on A then touches or crosses B's lower roof.
    let local = ready(run(vec![b.clone(), c.clone()], u, LIMIT).unwrap());
    assert!(
        local.any_point(|p| p.x == 0.
            && p.y == 1.
            && p.m().is_some_and(|m| 49. < m && m <= 50.00001))
    );
    let relate = |p: &Shape, q: &Shape| topology::spherical_relate(p, q, frame).unwrap().0;
    for (p, q) in [(&a, &b), (&a, &c), (&b, &c)] {
        assert_eq!(relate(p, q)[0], b'F');
    }
    for input in [
        vec![a, b, c],
        [
            "LINESTRING M(40 0 900,0 0 900)",
            "LINESTRING M(72 0.47362 100,-72 0.45362 0)",
            "LINESTRING M(60 0.4 100,-60 0.4 100)",
        ]
        .map(parse)
        .to_vec(),
    ] {
        GridWork::take_joint_retractions();
        let selected = ready(run(input.clone(), u, LIMIT).unwrap());
        assert!(
            GridWork::take_joint_retractions() > 0,
            "aggregate must retract a previously retained edit"
        );
        let Shape::MultiLineString(lines) = selected else {
            panic!("expected disjoint routed lines: {selected:?}")
        };
        let shapes = lines
            .iter()
            .map(|l| Shape::LineString(l.clone()))
            .collect::<Vec<_>>();
        assert_eq!(shapes.len(), 3);
        for (j, p) in shapes.iter().enumerate() {
            for q in &shapes[..j] {
                assert_eq!(relate(p, q)[0], b'F');
            }
        }
        assert!(
            shapes
                .iter()
                .any(|s| s.any_point(|p| p.x == 0. && p.y == 1. && p.m() == Some(100.)))
        );
        // The blocked central cusp can be replaced by a sideways bend
        // as well as by a higher one. Independently map the published M
        // back along the original spherical arc and check its slot.
        let unit = |longitude: f64, latitude: f64| {
            let (sl, cl) = longitude.to_radians().sin_cos();
            let (sp, cp) = latitude.to_radians().sin_cos();
            [cp * cl, cp * sl, sp]
        };
        let a_ray = unit(-72., 0.45362);
        let b_ray = unit(72., 0.47362);
        let arc = a_ray
            .into_iter()
            .zip(b_ray)
            .map(|(a, b)| a * b)
            .sum::<f64>()
            .acos();
        assert!(
            shapes.iter().any(|s| s.any_point(|p| {
                let Some(m) = p.m() else {
                    return false;
                };
                if !(0. < m && m < 100.) || (p.x == 0. && p.y == 1.) {
                    return false;
                }
                let t = m / 100.;
                let [x, y, z] = std::array::from_fn(|i| {
                    ((1. - t) * arc).sin() * a_ray[i] + (t * arc).sin() * b_ray[i]
                });
                p.x == y.atan2(x).to_degrees().round()
                    && p.y == z.atan2(x.hypot(y)).to_degrees().round()
            })),
            "accepted routes: {shapes:?}"
        );
        assert!(ready(run(input.clone(), i, LIMIT).unwrap()).is_empty());
        assert!(matches!(
            run(input, u, 20).unwrap_err().kind(),
            crate::error::ErrorKind::Geometry(GeometryErrorKind::GeographicGridWorkLimit { .. })
        ));
    }
}

#[test]
fn spherical_grid_joint_retry_keeps_progress_across_independent_chords() {
    const LIMIT: u64 = 1_000_000;
    use crate::geographic::{AngularFactor, GeographicAxisOrientation, GeographicFrame};
    use crate::geometry::TopologyDomain;
    let unit = AngularFactor::try_new("grad", std::f64::consts::PI / 200.).unwrap();
    let frame = GeographicFrame::try_new_with_orientation(
        unit,
        unit,
        std::f64::consts::FRAC_PI_4,
        GeographicAxisOrientation::from_axis_directions(false, true),
    )
    .unwrap();
    let sphere = geographiclib_rs::Geodesic::new(6_371_000., 0.);
    let metric = crate::crs::EllipsoidMetric::for_geodesic_at_frame(&sphere, 0, frame);
    let access = || Ok(&metric);
    let context = SourceArcContext::new(TopologyDomain::Spherical(frame), Some(&access));
    let run = |shapes, op, limit| {
        let mut work = GridWork::new("independent joint chord repairs", limit);
        GeographicGrid {
            size: (1., 1.),
            origin: (0., 0.),
            context: &context,
            work: &mut work,
        }
        .aggregate(&rows(shapes, &[]), op)
    };
    let [u, i] = [OverlayOp::Union, OverlayOp::Intersection];
    let relation = |a: &Shape, b: &Shape| topology::spherical_relate(a, b, frame).unwrap().0[0];
    let [north, south, chord, north_pin, south_pin] = [
        "LINESTRING ZM(-66 0.4 0 0,66 0.4 132 132)",
        "LINESTRING ZM(-65 -0.4 200 10,65 -0.4 330 140)",
        "LINESTRING ZM(-40 0 900 900,40 0 900 900)",
        "LINESTRING(-66 0,66 0)",
        "LINESTRING(-65 0,65 0)",
    ]
    .map(parse);
    // Repairing either bowed carrier alone leaves the other straight
    // snapped chord still sharing positive length with the equator.
    for (source, naive, bend, z, m) in [
        (&north, &north_pin, 1., 66., 66.),
        (&south, &south_pin, -1., 265., 75.),
    ] {
        assert_eq!(relation(source, &chord), b'F');
        assert_eq!(relation(naive, &chord), b'1');
        let repaired = ready(run(vec![source.clone(), chord.clone()], u, LIMIT).unwrap());
        assert!(repaired.any_point(|p| p.x == 0.
            && p.y == bend
            && (p.z().unwrap() - z).abs() < 1e-8
            && (p.m().unwrap() - m).abs() < 1e-8));
    }
    assert_eq!(relation(&north, &south), b'F');
    let rev = [
        "LINESTRING ZM(40 0 900 900,-40 0 900 900)",
        "LINESTRING ZM(65 -0.4 330 140,-65 -0.4 200 10)",
        "LINESTRING ZM(66 0.4 132 132,-66 0.4 0 0)",
    ]
    .map(parse)
    .to_vec();
    for operands in [vec![north, south, chord], rev] {
        assert!(ready(run(operands.clone(), i, LIMIT).unwrap()).is_empty());
        let selected = ready(run(operands.clone(), u, LIMIT).unwrap());
        let Shape::MultiLineString(lines) = selected else {
            panic!("expected three independent routed lines, got {selected:?}")
        };
        let line_shapes = lines
            .iter()
            .map(|line| Shape::LineString(line.clone()))
            .collect::<Vec<_>>();
        assert_eq!(line_shapes.len(), 3);
        for (j, a) in line_shapes.iter().enumerate() {
            for b in &line_shapes[..j] {
                assert_eq!(relation(a, b), b'F');
            }
        }
        for (y, z, m) in [(1., 66., 66.), (-1., 265., 75.)] {
            assert!(line_shapes.iter().any(|line| line.any_point(|p| p.x == 0.
                && p.y == y
                && (p.z().unwrap() - z).abs() < 1e-8
                && (p.m().unwrap() - m).abs() < 1e-8)));
        }
        assert!(matches!(
            run(operands, u, 20).unwrap_err().kind(),
            crate::error::ErrorKind::Geometry(GeometryErrorKind::GeographicGridWorkLimit { .. })
        ));
    }
}

#[test]
fn spherical_grid_native_shared_runs_keep_membership_and_original_fields() {
    const LIMIT: u64 = 1_000_000;
    use crate::geographic::{AngularFactor, GeographicAxisOrientation, GeographicFrame};
    use crate::geometry::TopologyDomain;
    let unit = AngularFactor::try_new("grad", std::f64::consts::PI / 200.).unwrap();
    let frame = GeographicFrame::try_new_with_orientation(
        unit,
        unit,
        std::f64::consts::FRAC_PI_4,
        GeographicAxisOrientation::from_axis_directions(false, true),
    )
    .unwrap();
    let sphere = geographiclib_rs::Geodesic::new(6_371_000., 0.);
    let metric = crate::crs::EllipsoidMetric::for_geodesic_at_frame(&sphere, 0, frame);
    let access = || Ok(&metric);
    let context = SourceArcContext::new(TopologyDomain::Spherical(frame), Some(&access));
    let run = |shapes, op, spacing, origin, limit| {
        let mut work = GridWork::new("native shared signed runs", limit);
        GeographicGrid {
            size: (spacing, 1.),
            origin: (origin, 0.),
            context: &context,
            work: &mut work,
        }
        .aggregate(&rows(shapes, &[]), op)
    };
    let [u, i, d] = [
        OverlayOp::Union,
        OverlayOp::Intersection,
        OverlayOp::Difference,
    ];
    let location = |shape: &Shape, probe: &str| {
        topology::spherical_relate(shape, &parse(probe), frame)
            .unwrap()
            .0[0]
    };
    for (a, b, x, reverse_rows) in [
        (
            "LINESTRING ZM(185.2 0 10.4 55.6,-185 0 70 145)",
            "LINESTRING Z(193.2 0 100,-178.2 0 100)",
            200.,
            false,
        ),
        (
            "LINESTRING ZM(-185 0 70 145,185.2 0 10.4 55.6)",
            "LINESTRING Z(-178.2 0 100,193.2 0 100)",
            -200.,
            true,
        ),
    ] {
        let [a, b] = [a, b].map(parse);
        let operands = || {
            if reverse_rows {
                vec![b.clone(), a.clone()]
            } else {
                vec![a.clone(), b.clone()]
            }
        };
        let mark = parse(&format!("POINT Z({x} 0 130)"));
        let mut marked_rows = operands();
        marked_rows.push(mark.clone());
        let Shape::Point(p) = ready(run(marked_rows, i, 1., 0., LIMIT).unwrap()) else {
            panic!("expected seam station")
        };
        assert_eq!([p.x, p.y], [-200., 0.]);
        assert!(
            (p.z().unwrap() - 90.).abs() < 1e-8 && (p.m().unwrap() - 100.).abs() < 1e-8,
            "{p:?}"
        );
        let common = ready(run(operands(), i, 1., 0., LIMIT).unwrap());
        assert!(matches!(&common, Shape::LineString(line) if line.points().count()==2));
        assert!(common.any_point(|p| p.x == 193.
            && (p.z().unwrap() - 63.2).abs() < 1e-8
            && (p.m().unwrap() - 79.6).abs() < 1e-8));
        let union = ready(run(operands(), u, 1., 0., LIMIT).unwrap());
        let rest = ready(run(vec![a.clone(), b.clone()], d, 1., 0., LIMIT).unwrap());
        for (probe, aa, bb) in [
            ("POINT(190 0)", b'0', b'F'),
            ("POINT(197 0)", b'0', b'0'),
            ("POINT(-180 0)", b'F', b'0'),
        ] {
            assert_eq!(location(&a, probe), aa);
            assert_eq!(location(&b, probe), bb);
            assert_eq!(location(&union, probe), b'0');
            assert_eq!(
                location(&common, probe),
                if aa == b'0' && bb == b'0' { b'0' } else { b'F' }
            );
            assert_eq!(
                location(&rest, probe),
                if aa == b'0' && bb == b'F' { b'0' } else { b'F' }
            );
        }
        let marked = ready(run(vec![a.clone(), mark], u, 1., 0., LIMIT).unwrap());
        assert!(matches!(&marked, Shape::LineString(line) if line.points().count()==3));
        let reused = ready(run(vec![marked, b.clone()], i, 1., 0., LIMIT).unwrap());
        assert_eq!(location(&reused, "POINT(197 0)"), b'0');
        assert_eq!(location(&reused, "POINT(190 0)"), b'F');
        assert!(reused.any_point(|p| p.x == -200.
            && (p.z().unwrap() - 92.5).abs() < 1e-8
            && (p.m().unwrap() - 100.).abs() < 1e-8));
        assert!(matches!(
            run(operands(), i, 7., 4., LIMIT).unwrap(),
            GridOutcome::Unresolved(_)
        ));
        assert!(matches!(
            run(
                vec![a, b, parse(&format!("POINT Z({x} 0.125 130)"))],
                i,
                1.,
                0.,
                LIMIT
            )
            .unwrap(),
            GridOutcome::Unresolved(_)
        ));
    }
    let bowed = parse("LINESTRING(-66 0.4,66 0.4)");
    let chord = parse("LINESTRING(-66 0,66 0)");
    assert_eq!(
        topology::spherical_relate(&bowed, &chord, frame).unwrap().0[0],
        b'F'
    );
    // The bowed source visits (0,1), so sharing its naive equatorial
    // chord is avoidable and is not authorized by the axial proof.
    let repair = ready(run(vec![bowed.clone(), parse("POINT(0 0)")], u, 1., 0., LIMIT).unwrap());
    assert!(repair.any_point(|p| p.x == 0. && p.y == 1.));
    let contact = ready(run(vec![bowed, chord], i, 1., 0., LIMIT).unwrap());
    assert_eq!(
        contact.normalize().unwrap(),
        parse("MULTIPOINT((-66 0),(66 0))").normalize().unwrap()
    );
    assert!(matches!(
        run(
            vec![
                parse("LINESTRING(185 0,-185 0)"),
                parse("LINESTRING(193 0,-178 0)")
            ],
            i,
            1.,
            0.,
            20
        )
        .unwrap_err()
        .kind(),
        crate::error::ErrorKind::Geometry(GeometryErrorKind::GeographicGridWorkLimit { .. })
    ));
}

#[test]
fn spherical_grid_coalesces_authored_endpoints_on_both_grad_seam_ports() {
    const LIMIT: u64 = 1_000_000;
    use crate::geographic::{AngularFactor, GeographicAxisOrientation, GeographicFrame};
    use crate::geometry::TopologyDomain;
    let unit = AngularFactor::try_new("grad", std::f64::consts::PI / 200.).unwrap();
    let frame = GeographicFrame::try_new_with_orientation(
        unit,
        unit,
        std::f64::consts::FRAC_PI_4,
        GeographicAxisOrientation::from_axis_directions(false, true),
    )
    .unwrap();
    let sphere = geographiclib_rs::Geodesic::new(6_371_000., 0.);
    let metric = crate::crs::EllipsoidMetric::for_geodesic_at_frame(&sphere, 0, frame);
    let access = || Ok(&metric);
    let context = SourceArcContext::new(TopologyDomain::Spherical(frame), Some(&access));
    let run = |input, op, spacing, origin, limit| {
        let mut work = GridWork::new("adjacent signed endpoint groups", limit);
        GeographicGrid {
            size: (spacing, 1.),
            origin: (origin, 0.),
            context: &context,
            work: &mut work,
        }
        .aggregate(&rows(input, &[]), op)
    };
    let binary = |a: &Shape, b: &Shape, op| {
        let mut work = GridWork::new("binary signed endpoint groups", LIMIT);
        ready(
            GeographicGrid {
                size: (1., 1.),
                origin: (0., 0.),
                context: &context,
                work: &mut work,
            }
            .binary(Column::Scalar(a.into()), Column::Scalar(b.into()), op)
            .unwrap(),
        )
        .pop()
        .unwrap()
        .unwrap()
    };
    let [u, i] = [OverlayOp::Union, OverlayOp::Intersection];
    let [p, q] = ["POINT ZM(200 0 80 20)", "POINT ZM(-200 0.125 120 20)"].map(parse);
    let expected = parse("POINT ZM(-200 0 60 20)");
    let hits = |a: &Shape, b: &Shape| topology::spherical_relate(a, b, frame).unwrap().0;
    for (aw, bw, reverse) in [
        (
            "LINESTRING ZM(190 0.25 0 1,200 0.25 10 20)",
            "LINESTRING ZM(-200 -0.25 30 20,-190 -2 50 60)",
            false,
        ),
        (
            "LINESTRING ZM(200 0.25 10 20,190 0.25 0 1)",
            "LINESTRING ZM(-190 -2 50 60,-200 -0.25 30 20)",
            true,
        ),
    ] {
        let [a, b] = [aw, bw].map(parse);
        assert_eq!(hits(&a, &b), *b"FF1FF0102");
        let mixed = parse(&format!(
            "GEOMETRYCOLLECTION ZM({bw},POINT ZM(200 0 80 20),POINT ZM(-200 0.125 120 20))"
        ));
        let result = if reverse {
            binary(&mixed, &a, i)
        } else {
            binary(&a, &mixed, i)
        };
        assert_eq!(result, expected);
        let mut input = vec![a, b, p.clone(), q.clone()];
        if reverse {
            input.reverse();
        }
        assert_eq!(
            ready(run(input.clone(), i, 1., 0., LIMIT).unwrap()),
            expected
        );
        let union = ready(run(input.clone(), u, 1., 0., LIMIT).unwrap());
        assert!(!union.any_point(|p| p.x == 200.));
        assert_eq!(
            binary(&union, &parse("MULTIPOINT((200 0),(-200 1))"), i),
            expected
        );
        // With origin -200 and step 7, -200 is a literal and +200 is
        // not: the latter rounds to +199, so the ports cannot compose.
        assert!(matches!(
            run(input.clone(), u, 7., -200., LIMIT).unwrap(),
            GridOutcome::Unresolved(_)
        ));
        assert!(matches!(
            run(input, u, 1., 0., 20).unwrap_err().kind(),
            crate::error::ErrorKind::Geometry(GeometryErrorKind::GeographicGridWorkLimit { .. })
        ));
    }
    // Both lines are independently pinned at the two common sites, but
    // the north-bowing source visits a lane above the equatorial chord.
    // Both original seam spellings here have the same *adjacent* sheet.
    let [bow, chord] = [
        "LINESTRING Z(68 0.4 10,200 0.4 10)",
        "LINESTRING Z(-200 0 30,68 0 30)",
    ]
    .map(parse);
    assert_eq!(hits(&bow, &chord), *b"FF1FF0102");
    let contact = ready(run(vec![bow.clone(), chord.clone()], i, 1., 0., LIMIT).unwrap());
    assert_eq!(
        contact.normalize().unwrap(),
        parse("MULTIPOINT Z((-200 0 20),(68 0 20))")
            .normalize()
            .unwrap()
    );
    let union = ready(run(vec![chord, bow], u, 1., 0., LIMIT).unwrap());
    assert!(union.any_point(|p| p.y == 1. && p.x > 68. && p.x < 200. && p.z() == Some(10.)));
    assert_eq!(
        binary(&union, &parse("POINT(200 0)"), i),
        parse("POINT Z(-200 0 20)")
    );
}

#[test]
fn spherical_grid_uses_joint_grad_seam_stations_and_reingests_a_marked_line() {
    const LIMIT: u64 = 1_000_000;
    use crate::geographic::{AngularFactor, GeographicAxisOrientation, GeographicFrame};
    use crate::geometry::TopologyDomain;
    let unit = AngularFactor::try_new("grad", std::f64::consts::PI / 200.).unwrap();
    let frame = GeographicFrame::try_new_with_orientation(
        unit,
        unit,
        std::f64::consts::FRAC_PI_4,
        GeographicAxisOrientation::from_axis_directions(false, true),
    )
    .unwrap();
    let sphere = geographiclib_rs::Geodesic::new(6_371_000., 0.);
    let metric = crate::crs::EllipsoidMetric::for_geodesic_at_frame(&sphere, 0, frame);
    let access = || Ok(&metric);
    let context = SourceArcContext::new(TopologyDomain::Spherical(frame), Some(&access));
    let run = |shapes, op, spacing, origin| {
        let mut work = GridWork::new("native joint signed windows", LIMIT);
        GeographicGrid {
            size: (spacing, 1.),
            origin: (origin, 0.),
            context: &context,
            work: &mut work,
        }
        .aggregate(&rows(shapes, &[]), op)
    };
    let [u, i] = [OverlayOp::Union, OverlayOp::Intersection];
    let check = |value, z: f64| {
        let Shape::Point(p) = value else {
            panic!("expected a seam point: {value:?}")
        };
        assert_eq!([p.x, p.y], [-200., 0.]);
        assert!((p.z().unwrap() - z).abs() < 1e-8, "{p:?}");
    };
    for (x, a, b) in [
        (
            200.,
            "LINESTRING Z(190 0 20,-190 0 60)",
            "LINESTRING Z(200 -3 100,200 3 140)",
        ),
        (
            -200.,
            "LINESTRING Z(-190 0 60,190 0 20)",
            "LINESTRING Z(-200 3 140,-200 -3 100)",
        ),
    ] {
        let [a, b] = [a, b].map(parse);
        let root = parse(&format!("POINT Z({x} 0 100)"));
        assert_eq!(
            topology::spherical_relate(&a, &b, frame).unwrap().0[0],
            b'0'
        );
        check(
            ready(run(vec![a.clone(), b.clone()], i, 1., 0.).unwrap()),
            80.,
        );
        let marked = ready(run(vec![a.clone(), root], u, 1., 0.).unwrap());
        assert!(matches!(&marked, Shape::LineString(line) if line.points().count() == 3));
        assert!(
            marked.any_point(|p| p.x == -200. && p.y == 0. && (p.z().unwrap() - 70.).abs() < 1e-8)
        );
        check(ready(run(vec![b.clone(), marked], i, 1., 0.).unwrap()), 95.);
        let selected = ready(run(vec![a.clone(), b.clone()], u, 1., 0.).unwrap());
        assert!(
            selected
                .any_point(|p| p.x == -200. && p.y == 0. && (p.z().unwrap() - 80.).abs() < 1e-8)
        );
        let disjoint = parse("LINESTRING Z(185 -3 0,185 3 0)");
        let unmarked = ready(run(vec![a.clone(), disjoint], u, 1., 0.).unwrap());
        assert!(!unmarked.any_point(|p| p.x.abs() == 200.));
        assert!(matches!(
            run(vec![a.clone(), b.clone()], i, 7., 4.).unwrap(),
            GridOutcome::Unresolved(_)
        ));
        assert!(matches!(
            run(
                vec![a, b, parse(&format!("POINT Z({x} 0.125 10)"))],
                u,
                1.,
                0.
            )
            .unwrap(),
            GridOutcome::Unresolved(_)
        ));
    }
}

#[test]
fn spherical_grid_ringless_grad_crossing_keeps_original_fields_and_detached_roots() {
    const LIMIT: u64 = 1_000_000;
    use crate::geographic::{AngularFactor, GeographicAxisOrientation, GeographicFrame};
    use crate::geometry::TopologyDomain;
    let unit = AngularFactor::try_new("grad", std::f64::consts::PI / 200.).unwrap();
    let frame = GeographicFrame::try_new_with_orientation(
        unit,
        unit,
        std::f64::consts::FRAC_PI_4,
        GeographicAxisOrientation::from_axis_directions(false, true),
    )
    .unwrap();
    let sphere = geographiclib_rs::Geodesic::new(6_371_000.0, 0.0);
    let metric = crate::crs::EllipsoidMetric::for_geodesic_at_frame(&sphere, 0, frame);
    let access = || Ok(&metric);
    let context = SourceArcContext::new(TopologyDomain::Spherical(frame), Some(&access));
    let run = |shapes, op, limit| {
        let mut work = GridWork::new("native ringless grad grid", limit);
        GeographicGrid {
            size: (1., 1.),
            origin: (0.25, 0.25),
            context: &context,
            work: &mut work,
        }
        .aggregate(&rows(shapes, &[]), op)
    };
    let [u, i] = [OverlayOp::Union, OverlayOp::Intersection];
    let a = parse("LINESTRING Z(170 0 0,190 0 200)");
    let b = parse("LINESTRING Z(174.3 -3 100,175.3 3 100)");
    let ar = parse("LINESTRING Z(190 0 200,170 0 0)");
    let br = parse("LINESTRING Z(175.3 3 100,174.3 -3 100)");
    for operands in [vec![a.clone(), b.clone()], vec![br, ar]] {
        let selected = ready(run(operands.clone(), i, LIMIT).unwrap());
        let Shape::Point(p) = selected else {
            panic!("expected transverse point")
        };
        assert_eq!([p.x, p.y], [175.25, 0.25]);
        // The reflection symmetry of the slant about its midpoint longitude
        // puts the original equator crossing at 174.8 grad: angular clock .24.
        // A clock taken from the new 175.25 station instead gives a different Z.
        assert!((p.z().unwrap() - 74.0).abs() < 1e-8, "{p:?}");
        assert_eq!(
            ready(run(vec![selected.clone(), selected.clone()], i, LIMIT).unwrap()),
            selected
        );
        let union = ready(run(operands, u, LIMIT).unwrap());
        assert!(
            union.any_point(|q| q.x == p.x && q.y == p.y && (q.z().unwrap() - 74.).abs() < 1e-8)
        );
    }
    assert!(matches!(
        run(
            vec![a.clone(), b.clone(), parse("POINT Z(575.25 0.25 10)")],
            u,
            LIMIT
        )
        .unwrap(),
        GridOutcome::Unresolved(_)
    ));
    assert!(matches!(
        run(
            vec![a.clone(), b.clone(), parse("POINT Z(180 100 10)")],
            u,
            LIMIT
        )
        .unwrap(),
        GridOutcome::Incompatible(_)
    ));
    let new_root = parse("POINT Z(175.25 0.25 10)");
    for edge in [&a, &b] {
        assert_eq!(
            topology::spherical_relate(edge, &new_root, frame)
                .unwrap()
                .0[0],
            b'F'
        );
    }
    let hit = ready(run(vec![a.clone(), b.clone(), new_root], i, LIMIT).unwrap());
    assert!(
        matches!(hit,Shape::Point(p) if [p.x,p.y] == [175.25,0.25] && (p.z().unwrap() - 158./3.).abs()<1e-8)
    );
    assert!(matches!(
        run(vec![a, b], i, 20).unwrap_err().kind(),
        crate::error::ErrorKind::Geometry(GeometryErrorKind::GeographicGridWorkLimit { .. })
    ));
    // Endpoints round onto the same near-equatorial chord, whereas the
    // original minor arc bows above the point's entire inverse cell.
    let equatorial = |shapes, op| {
        let mut work = GridWork::new("native detached grad grid", LIMIT);
        GeographicGrid {
            size: (1., 1.),
            origin: (0.25, 0.),
            context: &context,
            work: &mut work,
        }
        .aggregate(&rows(shapes, &[]), op)
    };
    let line = parse("LINESTRING(-65.75 0.4,66.25 0.4)");
    let root = parse("POINT(0.25 0)");
    let straight = parse("LINESTRING(-65.75 0,66.25 0)");
    let incidence = |shape| topology::spherical_relate(shape, &root, frame).unwrap().0[0];
    assert_eq!(incidence(&line), b'F');
    assert_eq!(incidence(&straight), b'0');
    assert!(ready(equatorial(vec![line.clone(), root.clone()], i).unwrap()).is_empty());
    let union = ready(equatorial(vec![line, root.clone()], u).unwrap());
    assert!(union.any_point(|p| p.x == 0.25 && p.y == 1.0));
    assert_eq!(
        ready(equatorial(vec![union, root.clone()], i).unwrap()),
        root
    );
}

#[test]
fn spherical_grid_generates_grad_crossings_on_a_shifted_native_lattice() {
    const LIMIT: u64 = 1_000_000;
    use crate::geographic::{AngularFactor, GeographicAxisOrientation, GeographicFrame};
    use crate::geometry::types::{SurfaceRing, SurfaceSide};
    use crate::geometry::{Polygon, TopologyDomain};
    let unit = AngularFactor::try_new("grad", std::f64::consts::PI / 200.).unwrap();
    let frame = GeographicFrame::try_new_with_orientation(
        unit,
        unit,
        std::f64::consts::FRAC_PI_4,
        GeographicAxisOrientation::from_axis_directions(false, true),
    )
    .unwrap();
    let context =
        SourceArcContext::<crate::crs::GeodesicMetric>::new(TopologyDomain::Spherical(frame), None);
    let region = |wkt, side| {
        let Shape::Polygon(p) = parse(wkt) else {
            unreachable!()
        };
        Shape::Polygon(Polygon::surface(
            SurfaceRing::new(p.shell().unwrap().clone(), side),
            vec![],
        ))
    };
    let a = region("POLYGON((170 0,190 0,170 20.25,170 0))", SurfaceSide::Right);
    let b = region(
        "POLYGON((174.3 -3,178 -3,178 3,175.3 3,174.3 -3))",
        SurfaceSide::Right,
    );
    let ar = region("POLYGON((170 0,170 20.25,190 0,170 0))", SurfaceSide::Left);
    let br = region(
        "POLYGON((174.3 -3,175.3 3,178 3,178 -3,174.3 -3))",
        SurfaceSide::Left,
    );
    let location = |shape: &Shape, probe: &str| {
        let m = topology::spherical_relate(shape, &parse(probe), frame)
            .unwrap()
            .0;
        [m[0], m[3], m[6]]
    };
    let [inside, on, out] = [*b"0FF", *b"F0F", *b"FF0"];
    for (probe, first, second) in [
        ("POINT(172.25 2.25)", inside, out),
        ("POINT(176.25 1.25)", inside, inside),
        ("POINT(176.25 -0.75)", out, inside),
    ] {
        assert_eq!(location(&a, probe), first);
        assert_eq!(location(&b, probe), second);
    }
    let probe = "POINT(175.25 0.25)";
    for carrier in [
        "LINESTRING(170 0,190 0)",
        "LINESTRING(170.25 0.25,190.25 0.25)",
        "LINESTRING(174.3 -3,175.3 3)",
        "LINESTRING(174.25 -2.75,175.25 3.25)",
    ] {
        assert_eq!(location(&parse(carrier), probe), out);
    }
    let run = |shapes, op, limit| {
        let mut work = GridWork::new("generated grad windows", limit);
        GeographicGrid {
            size: (1., 1.),
            origin: (0.25, 0.25),
            context: &context,
            work: &mut work,
        }
        .aggregate(&rows(shapes, &[]), op)
    };
    let [u, i, d] = [
        OverlayOp::Union,
        OverlayOp::Intersection,
        OverlayOp::Difference,
    ];
    let probes =
        parse("MULTIPOINT((172.25 2.25),(176.25 1.25),(176.25 -0.75),(175.25 0.25),(195.25 5.25))");
    for (op, expected) in [
        (
            u,
            "MULTIPOINT((172.25 2.25),(176.25 1.25),(176.25 -0.75),(175.25 0.25))",
        ),
        (i, "MULTIPOINT((176.25 1.25),(175.25 0.25))"),
        (d, "MULTIPOINT((172.25 2.25),(175.25 0.25))"),
    ] {
        for rows in [
            vec![a.clone(), b.clone()],
            if op == d {
                vec![ar.clone(), br.clone()]
            } else {
                vec![br.clone(), ar.clone()]
            },
        ] {
            let selected = ready(run(rows, op, LIMIT).unwrap());
            assert_eq!(location(&selected, probe), on);
            let picked = ready(run(vec![selected, probes.clone()], i, LIMIT).unwrap());
            assert_eq!(
                picked.normalize().unwrap(),
                parse(expected).normalize().unwrap()
            );
        }
    }
    assert!(matches!(
        run(
            vec![a.clone(), b.clone(), parse("POINT(575.25 0.25)")],
            u,
            LIMIT
        )
        .unwrap(),
        GridOutcome::Unresolved(_)
    ));
    assert!(matches!(
        run(vec![a, b], i, 20).unwrap_err().kind(),
        crate::error::ErrorKind::Geometry(GeometryErrorKind::GeographicGridWorkLimit { .. })
    ));
}

#[test]
fn spherical_grid_fielded_triangle_preserves_original_vertex_votes() {
    use crate::geometry::types::{SurfaceRing, SurfaceSide};
    use crate::geometry::{Coordinates as _, Polygon, TopologyDomain};

    let frame = crate::geographic::GeographicFrame::crs84();
    let context =
        SourceArcContext::<crate::crs::GeodesicMetric>::new(TopologyDomain::Spherical(frame), None);
    let make = |wkt| {
        let Shape::Polygon(p) = parse(wkt) else {
            unreachable!()
        };
        Shape::Polygon(Polygon::surface(
            SurfaceRing::new(p.shell().unwrap().clone(), SurfaceSide::Left),
            vec![],
        ))
    };
    let a = make("POLYGON Z((0.25 0.25 2,6.25 0.25 3,0.25 6.25 4,0.25 0.25 2))");
    let b = make("POLYGON Z((0.25 0.25 12,6.25 0.25 13,0.25 6.25 14,0.25 0.25 12))");
    let mut work = GridWork::new("spherical fielded rim", 1_000_000);
    let mut grid = GeographicGrid {
        size: (1., 1.),
        origin: (0., 0.),
        context: &context,
        work: &mut work,
    };
    let union = OverlayOp::Union;
    let expected = make("POLYGON Z((0 0 2,6 0 3,0 6 4,0 0 2))");
    let check = |shape: &Shape, z: [f64; 3]| {
        let relation = topology::spherical_relate(shape, &expected, frame)
            .unwrap()
            .0;
        assert_eq!(relation, *b"2FFF1FFF2");
        let Shape::Polygon(p) = shape else {
            panic!("selected triangle: {shape:?}")
        };
        let ring = p.shell().unwrap();
        for ((x, y), z) in [(0., 0.), (6., 0.), (0., 6.)].into_iter().zip(z) {
            let found = (0..ring.coord_count())
                .map(|i| ring.point_at(i))
                .find(|p| p.x == x && p.y == y)
                .unwrap();
            assert_eq!(found.z(), Some(z));
        }
    };
    let mut pair = ready(
        grid.binary(
            Column::Scalar((&a).into()),
            Column::Scalar((&a).into()),
            union,
        )
        .unwrap(),
    );
    let selected = pair.pop().unwrap().unwrap();
    check(&selected, [2., 3., 4.]);
    let grouped = ready(grid.grouped(&rows(vec![a.clone()], &[]), &[7]).unwrap());
    assert_eq!(grouped.len(), 1);
    assert_eq!(grouped[0].0, 7);
    check(&grouped[0].1, [2., 3., 4.]);
    let both = ready(grid.aggregate(&rows(vec![a, b], &[]), union).unwrap());
    check(&both, [7., 8., 9.]);
    let reused = ready(
        grid.aggregate(&rows(vec![selected, grouped[0].1.clone()], &[]), union)
            .unwrap(),
    );
    check(&reused, [2., 3., 4.]);
}

#[test]
fn spherical_grid_mixed_refinement_recovers_a_source_backed_detour() {
    use crate::geometry::types::{SurfaceRing, SurfaceSide};
    use crate::geometry::{Coordinates as _, Polygon, TopologyDomain};
    let frame = crate::geographic::GeographicFrame::crs84();
    let sphere = geographiclib_rs::Geodesic::new(6_371_000., 0.);
    let metric = crate::crs::EllipsoidMetric::for_geodesic_at_frame(&sphere, 0, frame);
    let access = || Ok(&metric);
    let context = SourceArcContext::new(TopologyDomain::Spherical(frame), Some(&access));
    let area = |wkt| {
        let Shape::Polygon(p) = parse(wkt) else {
            unreachable!()
        };
        Shape::Polygon(Polygon::surface(
            SurfaceRing::new(p.shell().unwrap().clone(), SurfaceSide::Left),
            vec![],
        ))
    };
    let original = area("POLYGON((-2 -2,2 -2,0 1.125,-2 -2))");
    let drawn = area("POLYGON((-2 -2,2 -2,0 1,-2 -2))");
    let bow = parse("LINESTRING M(-75 0.42 0,75 0.42 150)");
    let direct = parse("LINESTRING(-75 0,75 0)");
    let detour = parse("LINESTRING(-75 0,0 2,75 0)");
    let relation = |a: &Shape, b: &Shape| topology::spherical_relate(a, b, frame).unwrap().0;
    assert_eq!(relation(&original, &bow), *b"FF2FF1102");
    assert_eq!(relation(&drawn, &direct)[0], b'1');
    assert_eq!(relation(&drawn, &detour), *b"FF2FF1102");
    let run = |input, op, limit| {
        let mut work = GridWork::new("mixed spherical refinement", limit);
        GeographicGrid {
            size: (1., 1.),
            origin: (0., 0.),
            context: &context,
            work: &mut work,
        }
        .aggregate(&rows(input, &[]), op)
    };
    let i = OverlayOp::Intersection;
    let u = OverlayOp::Union;
    let reverse = parse("LINESTRING M(75 0.42 150,-75 0.42 0)");
    for input in [vec![original.clone(), bow], vec![reverse, original]] {
        assert!(ready(run(input.clone(), i, 1_000_000).unwrap()).is_empty());
        let selected = ready(run(input.clone(), u, 1_000_000).unwrap());
        assert_eq!(relation(&selected, &parse("POINT(0 2)"))[0], b'0');
        let readback = ready(run(vec![selected, parse("POINT(0 2)")], i, 1_000_000).unwrap());
        let Shape::Point(knot) = readback else {
            panic!("{readback:?}")
        };
        assert!((knot.m().unwrap() - 75.).abs() < 1e-9, "{knot:?}");
        assert!(matches!(
            run(input, i, 20).unwrap_err().kind(),
            crate::error::ErrorKind::Geometry(GeometryErrorKind::GeographicGridWorkLimit { .. })
        ));
    }
    // A true crossing at x=73 bounds the editable first bow span. Its
    // rounded crossing is at y=0, but its original ray is not.
    let area = area("POLYGON((-2 -2,2 -2,0 1.125,-2 -2))");
    let meridian = parse("LINESTRING(73 -3,73 3)");
    let latitude = (0.42_f64.to_radians().tan() * 73_f64.to_radians().cos()
        / 75_f64.to_radians().cos())
    .atan();
    let distance = |delta: f64, last: f64| {
        let first = 0.42_f64.to_radians();
        (first.sin() * last.sin() + first.cos() * last.cos() * delta.to_radians().cos()).acos()
    };
    let crossing_m = 150. * distance(148., latitude) / distance(150., 0.42_f64.to_radians());
    let mut previous_m: Option<f64> = None;
    for input in [
        vec![
            area.clone(),
            parse("LINESTRING M(-75 0.42 0,75 0.42 150)"),
            meridian.clone(),
        ],
        vec![
            meridian,
            parse("LINESTRING M(75 0.42 150,-75 0.42 0)"),
            area,
        ],
    ] {
        assert!(ready(run(input.clone(), i, 1_000_000).unwrap()).is_empty());
        let selected = ready(run(input, u, 1_000_000).unwrap());
        let reused = ready(
            run(
                vec![selected, parse("MULTIPOINT((0 2),(73 0))")],
                i,
                1_000_000,
            )
            .unwrap(),
        );
        let Shape::MultiPoint(points) = reused else {
            panic!("{reused:?}")
        };
        assert_eq!(points.coord_count(), 2);
        let at = |x, y| {
            (0..2)
                .map(|k| points.point_at(k))
                .find(|p| p.x == x && p.y == y)
                .unwrap()
        };
        assert!((at(73., 0.).m().unwrap() - crossing_m).abs() < 1e-8);
        let m = at(0., 2.).m().unwrap();
        // Invert the published M on the original spherical arc. The
        // interval cursor need not select the symmetric midpoint.
        let angle = distance(150., 0.42_f64.to_radians());
        let fraction = m / 150.;
        let [left, right] = [((1. - fraction) * angle).sin(), (fraction * angle).sin()];
        let lon = (75_f64.to_radians().sin() * (right - left))
            .atan2(75_f64.to_radians().cos() * (left + right));
        let lat = (0.42_f64.to_radians().tan() * lon.cos() / 75_f64.to_radians().cos()).atan();
        assert!(0. < m && m < crossing_m && lon.to_degrees().abs() < 0.5);
        assert!((1.5..2.5).contains(&lat.to_degrees()));
        if let Some(previous) = previous_m {
            assert!((m - previous).abs() < 1e-8, "{m} vs {previous}");
        }
        previous_m = Some(m);
    }
    // Two independent false crossings require a retained first edit
    // while the shared planner repairs the second original span.
    let pair_rims = [
        "POLYGON((-92 -2,-88 -2,-90 1.125,-92 -2))",
        "POLYGON((88 -2,92 -2,90 1.125,88 -2))",
    ];
    let make_disk = |wkt| {
        let Shape::Polygon(p) = parse(wkt) else {
            unreachable!()
        };
        Shape::Polygon(Polygon::surface(
            SurfaceRing::new(p.shell().unwrap().clone(), SurfaceSide::Left),
            vec![],
        ))
    };
    let mut input = pair_rims.map(make_disk).to_vec();
    input.push(parse(
        "MULTILINESTRING M((-165 0.42 0,-15 0.42 150),(15 0.42 100,165 0.42 250))",
    ));
    let selected = ready(run(input, u, 1_000_000).unwrap());
    let reused = ready(
        run(
            vec![selected, parse("MULTIPOINT((-90 2),(90 2))")],
            i,
            1_000_000,
        )
        .unwrap(),
    );
    let Shape::MultiPoint(knots) = reused else {
        panic!("{reused:?}")
    };
    assert_eq!(knots.coord_count(), 2);
    for (x, m) in [(-90., 75.), (90., 175.)] {
        let p = (0..2)
            .map(|k| knots.point_at(k))
            .find(|p| p.x == x && p.y == 2.)
            .unwrap();
        assert!((p.m().unwrap() - m).abs() < 1e-8, "{p:?}");
    }
}

#[test]
fn spherical_grid_rechecks_independent_occupied_piece_losses_after_each_edit() {
    use crate::geometry::types::{SurfaceRing, SurfaceSide};
    use crate::geometry::{Coordinates as _, Polygon, TopologyDomain};
    let frame = crate::geographic::GeographicFrame::crs84();
    let sphere = geographiclib_rs::Geodesic::new(6_371_000., 0.);
    let metric = crate::crs::EllipsoidMetric::for_geodesic_at_frame(&sphere, 0, frame);
    let access = || Ok(&metric);
    let context = SourceArcContext::new(TopologyDomain::Spherical(frame), Some(&access));
    let disk = |wkt| {
        let Shape::Polygon(p) = parse(wkt) else {
            unreachable!()
        };
        Shape::Polygon(Polygon::surface(
            SurfaceRing::new(p.shell().unwrap().clone(), SurfaceSide::Left),
            vec![],
        ))
    };
    let left = disk("POLYGON ZM((-100 0.4 0 7,-60 0.05 90 7,-20 0.4 150 7,-100 0.4 0 7))");
    let right = disk("POLYGON ZM((20 0.4 100 7,60 0.05 190 7,100 0.4 250 7,20 0.4 100 7))");
    let run = |input, op| {
        let mut work = GridWork::new("two independent occupied spherical pieces", 1_000_000);
        GeographicGrid {
            size: (40., 1.),
            origin: (20., 0.),
            context: &context,
            work: &mut work,
        }
        .aggregate(&rows(input, &[]), op)
    };
    for region in [&left, &right] {
        assert!(
            topology::spherical_validity(region, frame)
                .unwrap()
                .is_none()
        );
    }
    let result = ready(run(vec![left, right], OverlayOp::Union).unwrap());
    assert!(matches!(&result, Shape::MultiPolygon(_)), "{result:?}");
    let check = ready(
        run(
            vec![result, parse("MULTIPOINT((-60 1),(60 1),(-60 -1),(60 -1))")],
            OverlayOp::Intersection,
        )
        .unwrap(),
    );
    let Shape::MultiPoint(points) = check else {
        panic!("{check:?}")
    };
    assert_eq!(points.coord_count(), 2);
    for i in 0..2 {
        let p = points.point_at(i);
        assert_eq!((p.x.abs(), p.y, p.m()), (60., 1., Some(7.)));
        let expected = if p.x < 0. { 75. } else { 175. };
        assert!((p.z().unwrap() - expected).abs() < 1e-9, "{p:?}");
    }
}

#[test]
fn spherical_grid_fallback_finds_a_bend_outside_the_mandatory_midpoint() {
    use crate::geometry::types::{SurfaceRing, SurfaceSide};
    use crate::geometry::{Polygon, TopologyDomain};
    let frame = crate::geographic::GeographicFrame::crs84();
    let context =
        SourceArcContext::<crate::crs::GeodesicMetric>::new(TopologyDomain::Spherical(frame), None);
    let Shape::Polygon(p) = parse("POLYGON((-75 0.42,75 0.42,0 10,-75 0.42))") else {
        unreachable!()
    };
    let shell = Shape::Polygon(Polygon::surface(
        SurfaceRing::new(p.shell().unwrap().clone(), SurfaceSide::Left),
        vec![],
    ));
    let guest = parse("LINESTRING(0 -1,0 1)");
    let marker = parse("POINT(0 2)");
    let group = Shape::geometry_collection(vec![guest, marker]).unwrap();
    let input = rows(vec![shell, group], &[]);
    let mut work = GridWork::new("exact route fallback at an occupied site", 1_000_000);
    let outcome = GeographicGrid {
        size: (1., 1.),
        origin: (0., 0.),
        context: &context,
        work: &mut work,
    }
    .aggregate(&input, OverlayOp::Intersection)
    .unwrap();
    assert_eq!(ready(outcome), parse("POINT(0 2)"));
}

#[test]
fn spherical_grid_shared_rim_requires_an_atomic_detour_discriminator() {
    use crate::geometry::types::{SurfaceRing, SurfaceSide};
    use crate::geometry::{Coordinates as _, Polygon, TopologyDomain};
    let frame = crate::geographic::GeographicFrame::crs84();
    let sphere = geographiclib_rs::Geodesic::new(6_371_000., 0.);
    let metric = crate::crs::EllipsoidMetric::for_geodesic_at_frame(&sphere, 0, frame);
    let access = || Ok(&metric);
    let context = SourceArcContext::new(TopologyDomain::Spherical(frame), Some(&access));
    let disk = |wkt| {
        let Shape::Polygon(p) = parse(wkt) else {
            unreachable!()
        };
        Shape::Polygon(Polygon::surface(
            SurfaceRing::new(p.shell().unwrap().clone(), SurfaceSide::Left),
            vec![],
        ))
    };
    let a = disk("POLYGON ZM((-75 0.42 0 7,75 0.42 60 7,0 10 500 7,-75 0.42 0 7))");
    let b = disk("POLYGON ZM((75 0.42 140 7,-75 0.42 100 7,0 -10 900 7,75 0.42 140 7))");
    let line = parse("LINESTRING ZM(0 -1 800 99,0 1 800 99)");
    let same_drawing = [
        disk("POLYGON((-75 0,75 0,0 10,-75 0))"),
        disk("POLYGON((75 0,-75 0,0 -10,75 0))"),
    ];
    let bent = [
        disk("POLYGON((-75 0,0 2,75 0,0 10,-75 0))"),
        disk("POLYGON((75 0,0 2,-75 0,0 -10,75 0))"),
    ];
    let run = |input, limit| {
        let mut work = GridWork::new("atomic shared rim discriminator", limit);
        GeographicGrid {
            size: (1., 1.),
            origin: (0., 0.),
            context: &context,
            work: &mut work,
        }
        .aggregate(&rows(input, &[]), OverlayOp::Intersection)
    };
    let relation = |a: &Shape, b: &Shape| topology::spherical_relate(a, b, frame).unwrap().0;
    assert_eq!(relation(&a, &line), *b"FF2FF1102");
    assert_eq!(relation(&a, &b)[4], b'1');
    let snapped_rim = parse("LINESTRING(-75 0,75 0)");
    assert_eq!(relation(&same_drawing[0], &same_drawing[1])[4], b'1');
    assert_eq!(relation(&snapped_rim, &line)[0], b'0');
    let accepted = ready(run([bent.to_vec(), vec![line.clone()]].concat(), 1_000_000).unwrap());
    assert!(accepted.is_empty());
    // A unilateral bend does not carry the shared original atom.
    assert_ne!(relation(&bent[0], &same_drawing[1])[4], b'1');
    assert!(matches!(
        ready(run(vec![a.clone(), b.clone()], 1_000_000).unwrap()),
        Shape::LineString(_)
    ));
    let original = vec![a.clone(), b.clone(), line.clone()];
    let err = run(original.clone(), 1).unwrap_err();
    assert!(matches!(
        err.kind(),
        crate::error::ErrorKind::Geometry(GeometryErrorKind::GeographicGridWorkLimit {
            limit: 1,
            ..
        })
    ));
    assert!(ready(run(original, 1_000_000).unwrap()).is_empty());

    // Put the detached line in the southern operand. It still forces
    // joint repair, but the original two-way selection retains the rim.
    let group = Shape::geometry_collection(vec![b, line]).unwrap();
    for pair in [vec![a.clone(), group.clone()], vec![group, a]] {
        let selected = ready(run(pair, 1_000_000).unwrap());
        let Shape::LineString(shared) = &selected else {
            panic!("{selected:?}")
        };
        assert_eq!(shared.coord_count(), 3);
        let reused =
            ready(run(vec![selected, parse("MULTIPOINT((0 0),(0 2))")], 1_000_000).unwrap());
        let Shape::Point(knot) = reused else {
            panic!("{reused:?}")
        };
        assert_eq!((knot.x, knot.y, knot.m()), (0., 2., Some(7.)));
        assert!((knot.z().unwrap() - 75.).abs() < 1e-9, "{knot:?}");
    }
}

#[test]
fn spherical_grid_partially_shared_rim_uses_original_interior_clock_once() {
    use crate::geometry::types::{SurfaceRing, SurfaceSide};
    use crate::geometry::{Polygon, TopologyDomain};
    let frame = crate::geographic::GeographicFrame::crs84();
    let sphere = geographiclib_rs::Geodesic::new(6_371_000., 0.);
    let metric = crate::crs::EllipsoidMetric::for_geodesic_at_frame(&sphere, 0, frame);
    let access = || Ok(&metric);
    let context = SourceArcContext::new(TopologyDomain::Spherical(frame), Some(&access));
    let disk = |wkt| {
        let Shape::Polygon(p) = parse(wkt) else {
            unreachable!()
        };
        Shape::Polygon(Polygon::surface(
            SurfaceRing::new(p.shell().unwrap().clone(), SurfaceSide::Left),
            vec![],
        ))
    };
    let a = disk("POLYGON ZM((0.25 0 0 7,6.25 0 60 7,0.25 4.25 20 7,0.25 0 0 7))");
    let b = disk("POLYGON ZM((4.25 0 100 7,2.25 0 80 7,4.25 -4.25 70 7,4.25 0 100 7))");
    let detached =
        disk("POLYGON ZM((4.25 -0.25 100 7,2.25 -0.25 80 7,4.25 -4.25 70 7,4.25 -0.25 100 7))");
    let run = |input, op| {
        let mut work = GridWork::new("partially shared original rim", 1_000_000);
        GeographicGrid {
            size: (1., 1.),
            origin: (0., 0.),
            context: &context,
            work: &mut work,
        }
        .aggregate(&rows(input, &[]), op)
        .unwrap()
    };
    let [i, u] = [OverlayOp::Intersection, OverlayOp::Union];
    for input in [vec![a.clone(), b.clone()], vec![b.clone(), a.clone()]] {
        use crate::geometry::Coordinates as _;

        let selected = ready(run(input.clone(), i));
        let reused = ready(run(
            vec![selected, parse("MULTIPOINT((1 0),(2 0),(4 0),(5 0))")],
            i,
        ));
        let Shape::MultiPoint(points) = reused else {
            panic!("{reused:?}")
        };
        assert_eq!(points.coord_count(), 2);
        for (x, z) in [(2., 50.), (4., 70.)] {
            let p = (0..2)
                .map(|k| points.point_at(k))
                .find(|p| p.x == x && p.y == 0.)
                .unwrap();
            assert!((p.z().unwrap() - z).abs() < 1e-9, "{p:?}");
            assert_eq!(p.m(), Some(7.));
        }
        let union = ready(run(input, u));
        let matrix = topology::spherical_relate(&union, &parse("LINESTRING(2 0,4 0)"), frame)
            .unwrap()
            .0;
        assert_eq!((matrix[0], matrix[3]), (b'1', b'F'));
    }
    assert!(
        !topology::spherical_relate(&a, &detached, frame)
            .unwrap()
            .is_intersects()
    );
    let reverse = |wkt| {
        let Shape::Polygon(p) = parse(wkt) else {
            unreachable!()
        };
        Shape::Polygon(Polygon::surface(
            SurfaceRing::new(p.shell().unwrap().clone(), SurfaceSide::Right),
            vec![],
        ))
    };
    let ar = reverse("POLYGON ZM((0.25 0 0 7,0.25 4.25 20 7,6.25 0 60 7,0.25 0 0 7))");
    let br =
        reverse("POLYGON ZM((4.25 -0.25 100 7,4.25 -4.25 70 7,2.25 -0.25 80 7,4.25 -0.25 100 7))");
    let outer = disk("POLYGON((0 0,6 0,0 4,0 0))");
    let inner = disk("POLYGON((4 0,2 0,4 -4,4 0))");
    for (pair, difference) in [
        (vec![a.clone(), detached.clone()], &outer),
        (vec![detached, a.clone()], &inner),
        (vec![ar.clone(), br.clone()], &outer),
        (vec![br, ar], &inner),
    ] {
        let shared = ready(run(pair.clone(), i));
        assert!(
            topology::spherical_relate(&shared, &parse("LINESTRING(2 0,4 0)"), frame)
                .unwrap()
                .is_equal_topo()
        );
        for (x, z) in [(2., 48.75), (4., 68.75)] {
            let mark = parse(&format!("POINT({x} 0)"));
            let sample =
                topology::spherical_overlay(&[&shared, &mark], i, false, &context).unwrap();
            let Shape::Point(point) = sample else {
                panic!("{sample:?}")
            };
            assert!(
                (point.z().unwrap() - z).abs() < 1e-9 && point.m() == Some(7.),
                "{point:?}"
            );
        }
        assert!(
            topology::spherical_relate(
                &ready(run(pair.clone(), OverlayOp::Difference)),
                difference,
                frame
            )
            .unwrap()
            .is_equal_topo()
        );
        let union = ready(run(pair, u));
        let expected = disk("POLYGON((0 0,2 0,4 -4,4 0,6 0,0 4,0 0))");
        assert!(
            topology::spherical_relate(&union, &expected, frame)
                .unwrap()
                .is_equal_topo()
        );
    }
    let displaced = disk("POLYGON ZM((0.25 0.25 0 7,6.25 0.25 60 7,0.25 4.25 20 7,0.25 0.25 0 7))");
    assert!(
        !topology::spherical_relate(&displaced, &b, frame)
            .unwrap()
            .is_intersects()
    );
    let dr = reverse("POLYGON ZM((0.25 0.25 0 7,0.25 4.25 20 7,6.25 0.25 60 7,0.25 0.25 0 7))");
    let er = reverse("POLYGON ZM((4.25 0 100 7,4.25 -4.25 70 7,2.25 0 80 7,4.25 0 100 7))");
    for (long, short) in [(displaced, b), (dr, er)] {
        for (pair, region) in [
            (vec![long.clone(), short.clone()], &outer),
            (vec![short, long], &inner),
        ] {
            let shared = ready(run(pair.clone(), i));
            assert!(
                topology::spherical_relate(&shared, &parse("LINESTRING(2 0,4 0)"), frame)
                    .unwrap()
                    .is_equal_topo()
            );
            for (x, authored_z) in [(2., 80.), (4., 100.)] {
                // Equal source endpoint latitudes give a symmetric
                // great-circle plane. Evaluate its original latitude
                // at x, then use independent spherical arc lengths.
                let radians = f64::to_radians;
                let lat = radians(0.25);
                let knot_lat = (lat.tan() * radians(x - 3.25).cos() / radians(3.).cos()).atan();
                let distance = |lon: f64, latitude: f64| {
                    let h = ((latitude - lat) / 2.).sin().powi(2)
                        + lat.cos() * latitude.cos() * (radians(lon - 0.25) / 2.).sin().powi(2);
                    2. * h.sqrt().asin()
                };
                let original_z = 60. * distance(x, knot_lat) / distance(6.25, lat);
                let mark = parse(&format!("POINT({x} 0)"));
                let sample =
                    topology::spherical_overlay(&[&shared, &mark], i, false, &context).unwrap();
                let Shape::Point(point) = sample else {
                    panic!("{sample:?}")
                };
                assert!(
                    (point.z().unwrap() - f64::midpoint(original_z, authored_z)).abs() < 1e-8
                        && point.m() == Some(7.),
                    "{point:?}"
                );
            }
            assert!(
                topology::spherical_relate(
                    &ready(run(pair.clone(), OverlayOp::Difference)),
                    region,
                    frame
                )
                .unwrap()
                .is_equal_topo()
            );
            let union = disk("POLYGON((0 0,2 0,4 -4,4 0,6 0,0 4,0 0))");
            assert!(
                topology::spherical_relate(&ready(run(pair, u)), &union, frame)
                    .unwrap()
                    .is_equal_topo()
            );
        }
    }
    let neighbor = disk("POLYGON((4.25 -0.75,2.25 -0.75,4.25 -4.25,4.25 -0.75))");
    assert!(ready(run(vec![a.clone(), neighbor.clone()], i)).is_empty());
    let drawn_neighbor = disk("POLYGON((4 -1,2 -1,4 -4,4 -1))");
    assert!(
        !topology::spherical_relate(&outer, &drawn_neighbor, frame)
            .unwrap()
            .is_intersects()
    );
    let expected =
        topology::spherical_overlay(&[&outer, &drawn_neighbor], u, false, &context).unwrap();
    let actual = ready(run(vec![a, neighbor], u));
    assert!(
        topology::spherical_relate(&actual, &expected, frame)
            .unwrap()
            .is_equal_topo(),
        "{actual:?}"
    );
}

#[test]
fn spherical_grid_shared_moved_rims_keep_independent_directed_votes() {
    use crate::geometry::types::{SurfaceRing, SurfaceSide};
    use crate::geometry::{Polygon, TopologyDomain};
    let frame = crate::geographic::GeographicFrame::crs84();
    let context =
        SourceArcContext::<crate::crs::GeodesicMetric>::new(TopologyDomain::Spherical(frame), None);
    let disk = |wkt| {
        let Shape::Polygon(p) = parse(wkt) else {
            unreachable!()
        };
        Shape::Polygon(Polygon::surface(
            SurfaceRing::new(p.shell().unwrap().clone(), SurfaceSide::Left),
            vec![],
        ))
    };
    let a = disk("POLYGON ZM((0.25 0.25 10 7,6.25 0.25 20 7,0.25 4.25 30 7,0.25 0.25 10 7))");
    let b = disk("POLYGON ZM((6.25 0.25 60 7,0.25 0.25 50 7,6.25 -4.25 70 7,6.25 0.25 60 7))");
    let detached =
        disk("POLYGON ZM((6.25 -0.25 60 7,0.25 -0.25 50 7,6.25 -4.25 70 7,6.25 -0.25 60 7))");
    let run = |input, op| {
        let mut work = GridWork::new("original shared rim occurrences", 1_000_000);
        GeographicGrid {
            size: (1., 1.),
            origin: (0., 0.),
            context: &context,
            work: &mut work,
        }
        .aggregate(&rows(input, &[]), op)
        .unwrap()
    };
    let [i, u] = [OverlayOp::Intersection, OverlayOp::Union];
    let edge = parse("LINESTRING ZM(0 0 30 7,6 0 40 7)");
    for input in [vec![a.clone(), b.clone()], vec![b, a.clone()]] {
        let selected = ready(run(input.clone(), i));
        assert_eq!(selected.normalize().unwrap(), edge.normalize().unwrap());
        let vertices = ready(run(vec![selected, parse("MULTIPOINT((0 0),(6 0))")], i));
        assert_eq!(
            vertices.normalize().unwrap(),
            parse("MULTIPOINT ZM((0 0 30 7),(6 0 40 7))")
                .normalize()
                .unwrap()
        );
        let union = ready(run(input, u));
        let matrix = topology::spherical_relate(&union, &edge, frame).unwrap().0;
        assert_eq!(matrix[0], b'1');
        assert_eq!(matrix[3], b'F'); // shared edge is no longer a selected boundary
    }
    // The returning vertex has a distinct authored occurrence at
    // the same original event. Its departing arc is not a shared rim.
    let returns =
        parse("LINESTRING ZM(0.25 0.25 80 7,6.25 0.25 100 7,6.25 -2 200 7,0.25 0.25 900 7)");
    let pinned = parse("LINESTRING ZM(0 0 80 7,6 0 100 7,6 -2 200 7,0 0 900 7)");
    let drawn_area = disk("POLYGON ZM((0 0 10 7,6 0 20 7,0 4 30 7,0 0 10 7))");
    let ordinary =
        |shapes: &[&Shape], op| topology::spherical_overlay(shapes, op, false, &context).unwrap();
    let equal = |lhs: &Shape, rhs: &Shape| {
        topology::spherical_relate(lhs, rhs, frame)
            .unwrap()
            .is_equal_topo()
    };
    for op in [i, u] {
        let expected = ordinary(&[&drawn_area, &pinned], op);
        for rows in [vec![a.clone(), returns.clone()], vec![
            returns.clone(),
            a.clone(),
        ]] {
            let actual = ready(run(rows, op));
            assert!(equal(&actual, &expected));
            let sample = parse("MULTIPOINT((0 0),(6 0))");
            assert_eq!(
                ordinary(&[&actual, &sample], i).normalize().unwrap(),
                ordinary(&[&expected, &sample], i).normalize().unwrap()
            );
        }
    }
    // Distinct original sites, unlike the genuine shared atom above.
    // The normalized positive combination of endpoint rays on either
    // facing short arc has |tan(latitude)| <= tan(.25°)/cos(3°):
    // project the horizontal component onto the midpoint meridian.
    // All eligible stations there are therefore in row 0, columns
    // 0..=6. Fixed end pins force both drawn walks to cover [0,6]
    // on the equator regardless of inserted stations or backtracks.
    assert!(0.25_f64.to_radians().tan() / 3_f64.to_radians().cos() < 0.5_f64.to_radians().tan());
    for west in [true, false] {
        let blocked = parse(if west {
            "LINESTRING ZM(0.25 -0.25 80 7,6.25 -0.25 100 7,6.25 -2 200 7,0.25 -0.25 900 7)"
        } else {
            "LINESTRING ZM(0.25 -0.25 900 7,6.25 -2 200 7,6.25 -0.25 100 7,0.25 -0.25 80 7)"
        });
        let separated = parse(if west {
            "LINESTRING ZM(0.25 -0.75 80 7,6.25 -0.75 100 7,6.25 -2 200 7,0.25 -0.75 900 7)"
        } else {
            "LINESTRING ZM(0.25 -0.75 900 7,6.25 -2 200 7,6.25 -0.75 100 7,0.25 -0.75 80 7)"
        });
        let separated_drawn = parse("LINESTRING(0 -1,6 -1,6 -2,0 -1)");
        for wire in [&blocked, &separated] {
            assert!(
                !topology::spherical_relate(&a, wire, frame)
                    .unwrap()
                    .is_intersects()
            );
        }
        let expected = ordinary(&[&drawn_area, &separated_drawn], u);
        for op in [i, u] {
            for swap in [false, true] {
                let rows = |wire: &Shape| {
                    if swap {
                        vec![wire.clone(), a.clone()]
                    } else {
                        vec![a.clone(), wire.clone()]
                    }
                };
                let forced = ready(run(rows(&blocked), op));
                let forced_expected = ordinary(&[&drawn_area, &pinned], op);
                assert!(equal(&forced, &forced_expected));
                let endpoints = parse("MULTIPOINT((0 0),(6 0))");
                assert_eq!(
                    ordinary(&[&forced, &endpoints], i).normalize().unwrap(),
                    ordinary(&[&forced_expected, &endpoints], i)
                        .normalize()
                        .unwrap(),
                );
                let actual = ready(run(rows(&separated), op));
                if op == i {
                    assert!(actual.is_empty());
                } else {
                    assert!(equal(&actual, &expected));
                    let probe = parse("POINT(6 -2)");
                    assert_eq!(
                        ordinary(&[&actual, &probe], i),
                        parse("POINT ZM(6 -2 200 7)")
                    );
                }
            }
        }
    }
    assert!(
        !topology::spherical_relate(&a, &detached, frame)
            .unwrap()
            .is_intersects()
    );
    let lower = disk("POLYGON ZM((6 0 60 7,0 0 50 7,6 -4 70 7,6 0 60 7))");
    for (wkt, upper) in [
        ("POINT(1 1)", true),
        ("POINT(5 -1)", false),
        ("POINT(3 0)", false),
    ] {
        let probe = parse(wkt);
        for (shape, occupied) in [(&a, upper), (&detached, wkt == "POINT(5 -1)")] {
            let relation = topology::spherical_relate(shape, &probe, frame).unwrap();
            assert_eq!(relation.0[0] == b'0', occupied);
            assert_eq!(relation.is_intersects(), occupied);
        }
    }
    let sample = parse("MULTIPOINT((0 0),(6 0))");
    for reversed in [false, true] {
        let reverse = |shape: &Shape| {
            let Shape::Polygon(p) = shape else {
                unreachable!()
            };
            Shape::Polygon(Polygon::surface(
                SurfaceRing::new(p.shell().unwrap().reversed().unwrap(), SurfaceSide::Right),
                vec![],
            ))
        };
        let upper_raw = if reversed { reverse(&a) } else { a.clone() };
        let lower_raw = if reversed {
            reverse(&detached)
        } else {
            detached.clone()
        };
        for swap in [false, true] {
            let (rows, drawn) = if swap {
                (vec![lower_raw.clone(), upper_raw.clone()], [
                    &lower,
                    &drawn_area,
                ])
            } else {
                (vec![upper_raw.clone(), lower_raw.clone()], [
                    &drawn_area,
                    &lower,
                ])
            };
            for op in [u, i, OverlayOp::Difference] {
                let expected = ordinary(&drawn, op);
                let actual = ready(run(rows.clone(), op));
                assert!(equal(&actual, &expected));
                assert_eq!(
                    ordinary(&[&actual, &sample], i).normalize().unwrap(),
                    ordinary(&[&expected, &sample], i).normalize().unwrap()
                );
            }
        }
    }
}

#[test]
fn spherical_grid_preserves_a_wholly_lost_member_when_a_bend_restores_its_face() {
    use crate::geometry::types::{SurfaceRing, SurfaceSide};
    use crate::geometry::{Polygon, TopologyDomain};
    let frame = crate::geographic::GeographicFrame::crs84();
    let sphere = geographiclib_rs::Geodesic::new(6_371_000., 0.);
    let metric = crate::crs::EllipsoidMetric::for_geodesic_at_frame(&sphere, 0, frame);
    let access = || Ok(&metric);
    let context = SourceArcContext::new(TopologyDomain::Spherical(frame), Some(&access));
    let disk = |wkt, side| {
        let Shape::Polygon(p) = parse(wkt) else {
            unreachable!()
        };
        Shape::Polygon(Polygon::surface(
            SurfaceRing::new(p.shell().unwrap().clone(), side),
            vec![],
        ))
    };
    let pos = "POLYGON ZM((-75 0.42 0 7,0 0.05 90 7,75 0.42 150 7,-75 0.42 0 7))";
    let rev = "POLYGON ZM((-75 0.42 0 7,75 0.42 150 7,0 0.05 90 7,-75 0.42 0 7))";
    let draw = disk("POLYGON((-75 0,0 0,75 0,-75 0))", SurfaceSide::Left);
    let alternate = disk("POLYGON((-75 0,0 0,75 0,0 2,-75 0))", SurfaceSide::Left);
    let valid = |s: &Shape| topology::spherical_validity(s, frame).unwrap().is_none();
    let located = |s: &Shape, point: &str| {
        topology::spherical_relate(s, &parse(point), frame)
            .unwrap()
            .0[0]
    };
    assert!(!valid(&draw));
    assert!(valid(&alternate));
    assert_eq!(located(&alternate, "POINT(0 1)"), b'0');
    let run = |input, op, limit| {
        let mut work = GridWork::new("occupied spherical face before selection", limit);
        GeographicGrid {
            size: (1., 1.),
            origin: (0., 0.),
            context: &context,
            work: &mut work,
        }
        .aggregate(&rows(input, &[]), op)
    };
    let [u, i] = [OverlayOp::Union, OverlayOp::Intersection];
    for (wkt, side) in [(pos, SurfaceSide::Left), (rev, SurfaceSide::Right)] {
        let original = disk(wkt, side);
        assert!(valid(&original));
        assert_eq!(located(&original, "POINT(0 1)"), b'0');
        let selected = ready(run(vec![original.clone()], u, 1_000_000).unwrap());
        assert!(valid(&selected));
        assert_eq!(located(&selected, "POINT(0 1)"), b'0');
        assert_eq!(located(&selected, "POINT(0 -1)"), b'F');
        let reused = ready(run(vec![selected, parse("POINT(0 2)")], i, 1_000_000).unwrap());
        let Shape::Point(p) = reused else {
            panic!("{reused:?}")
        };
        assert!((p.z().unwrap() - 75.).abs() < 1e-8, "{p:?}");
        assert_eq!(p.m(), Some(7.));
        assert!(matches!(
            run(vec![original], u, 20).unwrap_err().kind(),
            crate::error::ErrorKind::Geometry(GeometryErrorKind::GeographicGridWorkLimit { .. })
        ));
    }
    // The western face already survives the direct drawing. The eastern
    // rim retraces, so member-presence alone cannot detect this loss.
    let lobe = "POLYGON ZM((-75 0.42 0 7,-45 -5.1 33 7,0 0.05 90 7,75 0.42 150 7,-75 0.42 0 7))";
    let lobe_back =
        "POLYGON ZM((-75 0.42 0 7,75 0.42 150 7,0 0.05 90 7,-45 -5.1 33 7,-75 0.42 0 7))";
    let remnant = disk("POLYGON((-75 0,-45 -5,0 0,-75 0))", SurfaceSide::Left);
    assert!(valid(&remnant));
    assert_eq!(located(&remnant, "POINT(-45 -2)"), b'0');
    assert_eq!(located(&remnant, "POINT(40 1)"), b'F');
    for (wkt, side) in [(lobe, SurfaceSide::Left), (lobe_back, SurfaceSide::Right)] {
        let original = disk(wkt, side);
        assert!(valid(&original));
        assert_eq!(located(&original, "POINT(-45 -2)"), b'0');
        assert_eq!(located(&original, "POINT(40 1)"), b'0');
        let selected = ready(run(vec![original], u, 1_000_000).unwrap());
        assert!(valid(&selected));
        assert_eq!(located(&selected, "POINT(-45 -2)"), b'0');
        assert_eq!(located(&selected, "POINT(40 1)"), b'0');
        assert_eq!(located(&selected, "POINT(40 -1)"), b'F');
        let reused = ready(
            run(
                vec![selected, parse("MULTIPOINT((0 0),(0 2))")],
                i,
                1_000_000,
            )
            .unwrap(),
        );
        assert_eq!(
            reused.normalize().unwrap(),
            parse("MULTIPOINT ZM((0 0 90 7),(0 2 75 7))")
                .normalize()
                .unwrap()
        );
    }
}

#[test]
fn spherical_grid_shared_fold_discriminator() {
    use crate::geometry::types::{SurfaceRing, SurfaceSide};
    use crate::geometry::{Polygon, TopologyDomain};
    let frame = crate::geographic::GeographicFrame::crs84();
    let sphere = geographiclib_rs::Geodesic::new(6_371_000., 0.);
    let metric = crate::crs::EllipsoidMetric::for_geodesic_at_frame(&sphere, 0, frame);
    let access = || Ok(&metric);
    let context = SourceArcContext::new(TopologyDomain::Spherical(frame), Some(&access));
    let Shape::Polygon(raw) = parse("POLYGON((0 0,100 0,0 10,0 0))") else {
        unreachable!()
    };
    let area = Shape::Polygon(Polygon::surface(
        SurfaceRing::new(raw.shell().unwrap().clone(), SurfaceSide::Left),
        vec![],
    ));
    let a = parse("LINESTRING ZM(-40 30 10 20,40 30 110 20)");
    let b = parse("LINESTRING ZM(40 30 500 20,-40 30 200 20)");
    let separate = parse("LINESTRING ZM(40 30.25 900 20,-40 30.25 900 20)");
    let left = parse("LINESTRING ZM(0 30 60 20,0 40 60 20)");
    let right = parse("LINESTRING ZM(0 40 350 20,0 30 350 20)");
    let rela = |a: &Shape, b: &Shape| topology::spherical_relate(a, b, frame).unwrap().0;
    assert_eq!(rela(&a, &b), *b"1FFF0FFF2");
    assert_eq!(rela(&a, &separate)[0], b'F');
    assert_eq!(rela(&area, &a)[0], b'F');
    let run = |input, op| {
        let mut work = GridWork::new("shared actual folded span", 1_000_000);
        GeographicGrid {
            size: (100., 10.),
            origin: (0., 0.),
            context: &context,
            work: &mut work,
        }
        .aggregate(&rows(input, &[]), op)
        .unwrap()
    };
    let [i, u] = [OverlayOp::Intersection, OverlayOp::Union];
    let candidate = Shape::geometry_collection(vec![area.clone(), right]).unwrap();
    let reference = ready(run(vec![left, candidate], i));
    assert_eq!(
        rela(&reference, &parse("LINESTRING(0 30,0 40)")),
        *b"1FFF0FFF2"
    );
    let reuse = ready(run(vec![reference, parse("POINT(0 40)")], i));
    assert_eq!(reuse, parse("POINT ZM(0 40 205 20)"));
    let group = Shape::geometry_collection(vec![area.clone(), b]).unwrap();
    for pair in [vec![a.clone(), group.clone()], vec![group, a.clone()]] {
        let selected = ready(run(pair.clone(), i));
        assert_eq!(
            rela(&selected, &parse("LINESTRING(0 30,0 40)")),
            *b"1FFF0FFF2"
        );
        for y in [30, 40] {
            let reused = ready(run(
                vec![selected.clone(), parse(&format!("POINT(0 {y})"))],
                i,
            ));
            let Shape::Point(p) = reused else {
                panic!("{reused:?}")
            };
            assert_eq!((p.x, p.y, p.m()), (0., f64::from(y), Some(20.)));
            assert!((p.z().unwrap() - 205.).abs() < 1e-9, "{p:?}");
        }
        let selected = ready(run(pair, u));
        assert_eq!(rela(&selected, &parse("LINESTRING(0 30,0 40)"))[0], b'1');
    }
    assert!(matches!(
        run(
            vec![a, Shape::geometry_collection(vec![area, separate]).unwrap()],
            i
        ),
        GridOutcome::Unresolved(_)
    ));
}

#[test]
fn spherical_grid_marked_fold_distinguishes_an_exact_original_event() {
    use crate::geometry::types::{SurfaceRing, SurfaceSide};
    use crate::geometry::{Polygon, TopologyDomain};
    let frame = crate::geographic::GeographicFrame::crs84();
    let sphere = geographiclib_rs::Geodesic::new(6_371_000., 0.);
    let metric = crate::crs::EllipsoidMetric::for_geodesic_at_frame(&sphere, 0, frame);
    let access = || Ok(&metric);
    let context = SourceArcContext::new(TopologyDomain::Spherical(frame), Some(&access));
    let Shape::Polygon(raw) = parse("POLYGON((0 -30,140 -30,0 -10,0 -30))") else {
        unreachable!()
    };
    let area = Shape::Polygon(Polygon::surface(
        SurfaceRing::new(raw.shell().unwrap().clone(), SurfaceSide::Left),
        vec![],
    ));
    let line = parse("LINESTRING ZM(-60 30 10 20,60 30 110 20)");
    let mark = parse("POINT ZM(-30 45 300 20)");
    let near = parse("POINT ZM(-30 46 900 20)");
    let tip = parse("POINT(0 50)");
    let folded = parse("LINESTRING(0 30,0 50)");
    let relation = |a: &Shape, b: &Shape| topology::spherical_relate(a, b, frame).unwrap().0;
    assert_eq!(relation(&line, &mark)[0], b'0');
    assert_eq!(relation(&line, &near)[0], b'F');
    assert_eq!(relation(&folded, &tip)[3], b'0');
    let run = |input, op| {
        let mut work = GridWork::new("marked exact fold", 1_000_000);
        GeographicGrid {
            size: (140., 20.),
            origin: (0., 10.),
            context: &context,
            work: &mut work,
        }
        .aggregate(&rows(input, &[]), op)
        .unwrap()
    };
    let dot = |(lon, lat): (f64, f64), (x, y): (f64, f64)| {
        let [lon, lat, x, y] = [lon, lat, x, y].map(f64::to_radians);
        (lat.sin() * y.sin() + lat.cos() * y.cos() * (lon - x).cos()).acos()
    };
    let fraction = dot((-60., 30.), (-30., 45.)) / dot((-60., 30.), (60., 30.));
    let expected_z = (300. + 10. + 100. * fraction) / 2.;
    // Both real source intervals end at this native leaf. Combine the
    // original line vote once with the independently stored mark.
    let group = Shape::geometry_collection(vec![area.clone(), mark]).unwrap();
    let reverse = parse("LINESTRING ZM(60 30 110 20,-60 30 10 20)");
    for operands in [vec![line.clone(), group.clone()], vec![group, reverse]] {
        let selected = ready(run(operands.clone(), OverlayOp::Intersection));
        let readback = ready(run(
            vec![selected, parse("MULTIPOINT((0 30),(0 50),(0 70))")],
            OverlayOp::Intersection,
        ));
        let Shape::Point(p) = readback else {
            panic!("{readback:?}")
        };
        assert_eq!((p.x, p.y, p.m()), (0., 50., Some(20.)));
        assert!(
            (p.z().unwrap() - expected_z).abs() < 1e-9,
            "{p:?}, expected {expected_z}"
        );
        let union = ready(run(operands, OverlayOp::Union));
        assert_eq!(relation(&union, &folded)[0], b'1');
    }
    let group = Shape::geometry_collection(vec![area, near]).unwrap();
    assert!(matches!(
        run(vec![line, group], OverlayOp::Intersection),
        GridOutcome::Unresolved(_)
    ));
}

#[test]
fn spherical_grid_restores_a_detached_point_host_with_its_own_fields() {
    use crate::geometry::types::{SurfaceRing, SurfaceSide};
    use crate::geometry::{Polygon, TopologyDomain};
    let frame = crate::geographic::GeographicFrame::crs84();
    let context =
        SourceArcContext::<crate::crs::GeodesicMetric>::new(TopologyDomain::Spherical(frame), None);
    let disk = |wkt| {
        let Shape::Polygon(p) = parse(wkt) else {
            unreachable!()
        };
        Shape::Polygon(Polygon::surface(
            SurfaceRing::new(p.shell().unwrap().clone(), SurfaceSide::Left),
            vec![],
        ))
    };
    let original = disk("POLYGON((4.44 -3.412,7.454 4.598,1 4.598,4.44 -3.412))");
    let direct = disk("POLYGON((4 -3,7 5,1 5,4 -3))");
    let preserving = disk("POLYGON((4 -3,6 0,7 5,1 5,4 -3))");
    let raw = parse("POINT ZM(6 1.05 33 8)");
    let pin = parse("POINT ZM(6 1 33 8)");
    let rel = |a: &Shape, b: &Shape| topology::spherical_relate(a, b, frame).unwrap().0;
    assert_eq!(rel(&original, &raw)[0], b'0');
    assert_eq!(rel(&direct, &pin)[6], b'0');
    assert_eq!(rel(&preserving, &pin)[0], b'0');
    let run = |input, limit| {
        let mut work = GridWork::new("detached point host", limit);
        GeographicGrid {
            size: (1., 1.),
            origin: (0., 0.),
            context: &context,
            work: &mut work,
        }
        .aggregate(&rows(input, &[]), OverlayOp::Intersection)
    };
    for pair in [vec![original.clone(), raw.clone()], vec![
        raw.clone(),
        original.clone(),
    ]] {
        let selected = ready(run(pair, 1_000_000).unwrap());
        assert_eq!(selected, pin);
        let readback = ready(
            run(
                vec![selected, parse("MULTIPOINT((6 0),(6 1),(6 2))")],
                1_000_000,
            )
            .unwrap(),
        );
        assert_eq!(readback, pin);
    }
    assert!(matches!(
        run(vec![original, raw], 20).unwrap_err().kind(),
        crate::error::ErrorKind::Geometry(GeometryErrorKind::GeographicGridWorkLimit {
            limit: 20,
            ..
        })
    ));
}

#[test]
fn held_radian_grid_attaches_an_original_hosted_point_to_its_forced_rim() {
    use crate::geographic::{AngularFactor, GeographicAxisOrientation};
    use crate::geometry::types::{SurfaceRing, SurfaceSide};
    use crate::geometry::{Polygon, TopologyDomain};
    let radians = AngularFactor::try_new("radian", 1.).unwrap();
    let frame = crate::geographic::GeographicFrame::try_new_with_orientation(
        radians,
        radians,
        0.27,
        GeographicAxisOrientation::from_axis_directions(false, false),
    )
    .unwrap();
    let sphere = geographiclib_rs::Geodesic::new(6_371_000., 0.);
    let metric = crate::crs::EllipsoidMetric::for_geodesic_at_frame(&sphere, 0, frame);
    let access = || Ok(&metric);
    let context = SourceArcContext::new(TopologyDomain::Spherical(frame), Some(&access));
    let ring = |wkt, side| {
        let Shape::Polygon(raw) = parse(wkt) else {
            unreachable!()
        };
        SurfaceRing::new(raw.shell().unwrap().clone(), side)
    };
    let annulus = |hole, side| {
        Shape::Polygon(Polygon::surface(
            ring(
                "POLYGON ZM((-1 -1 0 7,1 -1 0 7,1 1 0 7,-1 1 0 7,-1 -1 0 7))",
                SurfaceSide::Left,
            ),
            vec![ring(hole, side)],
        ))
    };
    let pinned = annulus(
        "POLYGON((-0.375 -0.375,0.375 -0.375,0.375 0.5,-0.375 0.5,-0.375 -0.375))",
        SurfaceSide::Right,
    );
    let point = parse("POINT ZM(-0.4 0.03 20 7)");
    let at = parse("POINT(-0.375 0)");
    let hole = parse("POINT(0 0)");
    let relate = |a: &Shape, b: &Shape| topology::spherical_relate(a, b, frame).unwrap();
    // Every point on the original left interval has exact native
    // longitude -.375, already a lattice column. It and its pinned
    // endpoints straddle row zero, so no eligible subdivision can
    // avoid the independently pinned Point at (-.375,0).
    let expected = f64::midpoint(20., 100. * 0.43 / 0.94);
    for (wkt, side) in [
        (
            "POLYGON ZM((-0.375 -0.43 0 7,0.375 -0.43 0 7,0.375 0.51 100 7,-0.375 0.51 100 7,-0.375 -0.43 0 7))",
            SurfaceSide::Right,
        ),
        (
            "POLYGON ZM((-0.375 -0.43 0 7,-0.375 0.51 100 7,0.375 0.51 100 7,0.375 -0.43 0 7,-0.375 -0.43 0 7))",
            SurfaceSide::Left,
        ),
    ] {
        let original = annulus(wkt, side);
        assert_eq!(relate(&original, &point).0[0], b'0');
        assert_eq!(relate(&original, &point).0[3], b'F');
        let run = |op| {
            let mut work = GridWork::new("held compulsory rim", 1_000_000);
            GeographicGrid {
                size: (0.125, 0.125),
                origin: (0., 0.),
                context: &context,
                work: &mut work,
            }
            .aggregate(&rows(vec![original.clone(), point.clone()], &[]), op)
            .unwrap()
        };
        let result = run(OverlayOp::Intersection);
        let GridOutcome::Ready(Shape::Point(p)) = result else {
            panic!("{result:?}");
        };
        assert_eq!([p.x, p.y], [-0.375, 0.]);
        assert!(
            (p.z().unwrap() - expected).abs() < 1e-8 && p.m() == Some(7.),
            "{p:?}"
        );
        let result = run(OverlayOp::Union);
        let GridOutcome::Ready(union) = result else {
            panic!("{result:?}");
        };
        assert!(relate(&union, &pinned).is_equal_topo());
        assert!(!relate(&union, &hole).is_intersects());
        let sample =
            topology::spherical_overlay(&[&union, &at], OverlayOp::Intersection, false, &context)
                .unwrap();
        let Shape::Point(sample) = sample else {
            panic!("{sample:?}");
        };
        assert!(
            sample.z().is_some_and(|z| (z - expected).abs() < 1e-8) && sample.m() == Some(7.),
            "{sample:?}"
        );
    }
}

#[test]
fn held_radian_grid_restores_a_detached_line_to_its_original_open_face() {
    use crate::geographic::{AngularFactor, GeographicAxisOrientation};
    use crate::geometry::types::{SurfaceRing, SurfaceSide};
    use crate::geometry::{Polygon, TopologyDomain};
    let radians = AngularFactor::try_new("radian", 1.).unwrap();
    let frame = crate::geographic::GeographicFrame::try_new_with_orientation(
        radians,
        radians,
        0.27,
        GeographicAxisOrientation::from_axis_directions(false, false),
    )
    .unwrap();
    let sphere = geographiclib_rs::Geodesic::new(6_371_000., 0.);
    let metric = crate::crs::EllipsoidMetric::for_geodesic_at_frame(&sphere, 0, frame);
    let access = || Ok(&metric);
    let context = SourceArcContext::new(TopologyDomain::Spherical(frame), Some(&access));
    let rim = |coordinates: &[[f64; 2]]| {
        let text = coordinates
            .iter()
            .map(|[x, y]| format!("{} {}", x / 64., y / 64.))
            .collect::<Vec<_>>()
            .join(",");
        let Shape::Polygon(raw) = parse(&format!("POLYGON(({text}))")) else {
            unreachable!()
        };
        Shape::Polygon(Polygon::surface(
            SurfaceRing::new(raw.shell().unwrap().clone(), SurfaceSide::Left),
            vec![],
        ))
    };
    let original = rim(&[[4.44, -3.412], [7.454, 4.598], [1., 4.598], [4.44, -3.412]]);
    let direct = rim(&[[4., -3.], [7., 5.], [1., 5.], [4., -3.]]);
    let refined = rim(&[[4., -3.], [6., 0.], [7., 5.], [1., 5.], [4., -3.]]);
    let line = parse(&format!(
        "LINESTRING ZM({} {} 30 7,{} {} 40 7)",
        6. / 64.,
        1.05 / 64.,
        6. / 64.,
        2.05 / 64.
    ));
    let pinned = parse("LINESTRING ZM(0.09375 0.015625 30 7,0.09375 0.03125 40 7)");
    let relate = |a: &Shape, b: &Shape| topology::spherical_relate(a, b, frame).unwrap().0;
    assert_eq!(relate(&original, &line), *b"102FF1FF2");
    assert_eq!(relate(&direct, &pinned), *b"FF2FF1102");
    assert_eq!(relate(&refined, &pinned), *b"102FF1FF2");
    // An original carrier witness at native longitude 5.75/64 is
    // strictly in the intended knot cell (6/64, 0).
    let ray = |[x, y]: [f64; 2]| {
        let (x, y) = (x / 64., y / 64.);
        [x.cos() * y.cos(), x.sin() * y.cos(), y.sin()]
    };
    let [a, b] = [[4.44, -3.412], [7.454, 4.598]].map(ray);
    let norm = [
        a[1] * b[2] - a[2] * b[1],
        a[2] * b[0] - a[0] * b[2],
        a[0] * b[1] - a[1] * b[0],
    ];
    let x = 5.75_f64 / 64.;
    let latitude = (-(norm[0] * x.cos() + norm[1] * x.sin()) / norm[2]).atan();
    assert!(latitude.abs() < 0.5 / 64.);
    let run = |inputs, op, limit| {
        let mut work = GridWork::new("held radian original line host", limit);
        GeographicGrid {
            size: (1. / 64., 1. / 64.),
            origin: (0., 0.),
            context: &context,
            work: &mut work,
        }
        .aggregate(&rows(inputs, &[]), op)
    };
    for (first, second) in [(&original, &line), (&line, &original)] {
        let selected = run(
            vec![first.clone(), second.clone()],
            OverlayOp::Intersection,
            1_000_000,
        )
        .unwrap();
        let GridOutcome::Ready(shape) = selected else {
            panic!("{selected:?}");
        };
        assert_eq!(shape.normalize().unwrap(), pinned.normalize().unwrap());
        let point = parse("POINT(0.09375 0.015625)");
        let read = topology::spherical_overlay(
            &[&shape, &point],
            OverlayOp::Intersection,
            false,
            &context,
        )
        .unwrap();
        let Shape::Point(p) = read else {
            panic!("{read:?}");
        };
        assert_eq!((p.z(), p.m()), (Some(30.), Some(7.)));
    }
    assert!(matches!(
        run(vec![original, line], OverlayOp::Intersection, 20)
            .unwrap_err()
            .kind(),
        crate::error::ErrorKind::Geometry(GeometryErrorKind::GeographicGridWorkLimit {
            limit: 20,
            ..
        })
    ));
}

#[test]
fn spherical_grid_restores_a_detached_line_host_at_a_nonconvex_shell() {
    use crate::geometry::types::{SurfaceRing, SurfaceSide};
    use crate::geometry::{Polygon, TopologyDomain};
    let frame = crate::geographic::GeographicFrame::crs84();
    let sphere = geographiclib_rs::Geodesic::new(6_371_000., 0.);
    let metric = crate::crs::EllipsoidMetric::for_geodesic_at_frame(&sphere, 0, frame);
    let access = || Ok(&metric);
    let context = SourceArcContext::new(TopologyDomain::Spherical(frame), Some(&access));
    let disk = |wkt| {
        let Shape::Polygon(p) = parse(wkt) else {
            unreachable!()
        };
        Shape::Polygon(Polygon::surface(
            SurfaceRing::new(p.shell().unwrap().clone(), SurfaceSide::Left),
            vec![],
        ))
    };
    let original = disk(
        "POLYGON((4.44 -3.412,7.454 4.598,4.75 4.598,4.75 2.8,3.2 2.8,3.2 4.598,1 4.598,4.44 -3.412))",
    );
    let direct = disk("POLYGON((4 -3,7 5,5 5,5 3,3 3,3 5,1 5,4 -3))");
    let refined = disk("POLYGON((4 -3,6 0,7 5,5 5,5 3,3 3,3 5,1 5,4 -3))");
    let line = parse("LINESTRING ZM(6 1.05 30 7,6 2.05 40 7)");
    let pinned = parse("LINESTRING ZM(6 1 30 7,6 2 40 7)");
    let rel = |a: &Shape, b: &Shape| topology::spherical_relate(a, b, frame).unwrap().0;
    assert_eq!(rel(&original, &line), *b"102FF1FF2");
    assert_eq!(rel(&direct, &pinned), *b"FF2FF1102");
    assert_eq!(rel(&refined, &pinned), *b"102FF1FF2");
    assert_eq!(rel(&refined, &parse("POINT(4 4)"))[0], b'F');
    for (a, b) in [(&original, &line), (&line, &original)] {
        let mut work = GridWork::new("nonconvex original line host", 1_000_000);
        let result = GeographicGrid {
            size: (1., 1.),
            origin: (0., 0.),
            context: &context,
            work: &mut work,
        }
        .aggregate(
            &rows(vec![a.clone(), b.clone()], &[]),
            OverlayOp::Intersection,
        )
        .unwrap();
        let GridOutcome::Ready(shape) = result else {
            panic!("{result:?}");
        };
        assert_eq!(shape.normalize().unwrap(), pinned.normalize().unwrap());
        let probe = parse("POINT(6 1)");
        let read = topology::spherical_overlay(
            &[&shape, &probe],
            OverlayOp::Intersection,
            false,
            &context,
        )
        .unwrap();
        assert_eq!(read, parse("POINT ZM(6 1 30 7)"));
    }
}

#[test]
fn spherical_grid_host_only_refinement_preserves_original_occupancy() {
    use crate::geometry::types::{SurfaceRing, SurfaceSide};
    use crate::geometry::{Polygon, TopologyDomain};
    let frame = crate::geographic::GeographicFrame::crs84();
    let sphere = geographiclib_rs::Geodesic::new(6_371_000., 0.);
    let metric = crate::crs::EllipsoidMetric::for_geodesic_at_frame(&sphere, 0, frame);
    let access = || Ok(&metric);
    let context = SourceArcContext::new(TopologyDomain::Spherical(frame), Some(&access));
    let disk = |wkt| {
        let Shape::Polygon(p) = parse(wkt) else {
            unreachable!()
        };
        Shape::Polygon(Polygon::surface(
            SurfaceRing::new(p.shell().unwrap().clone(), SurfaceSide::Left),
            vec![],
        ))
    };
    let original = disk("POLYGON((4.44 -3.412,7.454 4.598,1 4.598,4.44 -3.412))");
    let direct = disk("POLYGON((4 -3,7 5,1 5,4 -3))");
    let refined = disk("POLYGON((4 -3,6 0,7 5,1 5,4 -3))");
    let line = parse("LINESTRING Z(6 1.05 30,6 2.05 40)");
    let pinned_line = parse("LINESTRING Z(6 1 30,6 2 40)");
    let relation = |a: &Shape, b: &Shape| topology::spherical_relate(a, b, frame).unwrap().0;
    assert_eq!(relation(&original, &line), *b"102FF1FF2");
    assert_eq!(relation(&direct, &pinned_line), *b"FF2FF1102");
    assert_eq!(relation(&refined, &pinned_line), *b"102FF1FF2");
    let run = |input, limit| {
        let mut work = GridWork::new("spherical host-only refinement discriminator", limit);
        GeographicGrid {
            size: (1., 1.),
            origin: (0., 0.),
            context: &context,
            work: &mut work,
        }
        .aggregate(&rows(input, &[]), OverlayOp::Intersection)
    };
    for input in [vec![original.clone(), line.clone()], vec![
        line.clone(),
        original.clone(),
    ]] {
        let selected = ready(run(input, 1_000_000).unwrap());
        assert_eq!(
            selected.normalize().unwrap(),
            pinned_line.normalize().unwrap()
        );
        let readback = ready(run(vec![selected, parse("POINT(6 1)")], 1_000_000).unwrap());
        let Shape::Point(p) = readback else {
            panic!("{readback:?}")
        };
        assert_eq!(p.z(), Some(30.));
    }
    assert!(matches!(
        run(vec![line, original], 20).unwrap_err().kind(),
        crate::error::ErrorKind::Geometry(GeometryErrorKind::GeographicGridWorkLimit { .. })
    ));
    let selected = ready(run(vec![refined, pinned_line.clone()], 1_000_000).unwrap());
    assert_eq!(
        selected.normalize().unwrap(),
        pinned_line.normalize().unwrap()
    );
    // Both side facets lose a different detached host in the direct
    // drawing. Re-review must name the other side after the first edit.
    let shell = disk("POLYGON((4.44 -3.412,7.454 4.598,-7.454 4.598,-4.44 -3.412,4.44 -3.412))");
    let snapped = disk("POLYGON((4 -3,7 5,-7 5,-4 -3,4 -3))");
    let both = parse("MULTILINESTRING Z((6 1.05 30,6 2.05 40),(-6 1.05 50,-6 2.05 60))");
    let pinned = parse("MULTILINESTRING Z((6 1 30,6 2 40),(-6 1 50,-6 2 60))");
    assert_eq!(relation(&shell, &both), *b"102FF1FF2");
    assert_eq!(relation(&snapped, &pinned), *b"FF2FF1102");
    let fully_refined = disk("POLYGON((4 -3,6 0,7 5,-7 5,-6 0,-4 -3,4 -3))");
    assert_eq!(relation(&fully_refined, &pinned), *b"102FF1FF2");
    let right_only = disk("POLYGON((4 -3,6 0,7 5,-7 5,-4 -3,4 -3))");
    assert_eq!(relation(&right_only, &pinned), *b"102FF1102");
    for input in [vec![shell.clone(), both.clone()], vec![both, shell]] {
        let selected = ready(run(input, 1_000_000).unwrap());
        assert_eq!(selected.normalize().unwrap(), pinned.normalize().unwrap());
        let readback =
            ready(run(vec![selected, parse("MULTIPOINT((-6 1),(6 1))")], 1_000_000).unwrap());
        assert_eq!(
            readback.normalize().unwrap(),
            parse("MULTIPOINT Z((-6 1 50),(6 1 30))")
                .normalize()
                .unwrap()
        );
    }

    // The same obligation holds for a four-sided shell. No triangle
    // or equal input/output link-count assumption owns the proof.
    let quadrilateral = disk("POLYGON((4.44 -3.412,7.454 4.598,1 4.598,1 -3,4.44 -3.412))");
    let quad_direct = disk("POLYGON((4 -3,7 5,1 5,1 -3,4 -3))");
    let quad_line = parse("LINESTRING Z(6 1.05 30,6 2.05 40)");
    assert_eq!(relation(&quadrilateral, &quad_line), *b"102FF1FF2");
    assert_eq!(relation(&quad_direct, &pinned_line), *b"FF2FF1102");
    let selected = ready(run(vec![quadrilateral, quad_line], 1_000_000).unwrap());
    assert_eq!(
        selected.normalize().unwrap(),
        pinned_line.normalize().unwrap()
    );
    // An actual pure-area host swap: the pinned hole is completely
    // outside the pinned shell, without touching or crossing it.
    let orig_shell = disk("POLYGON((3.47 -7.447,13.089 4.634,-2 4.634,3.47 -7.447))");
    let direct_shell = disk("POLYGON((3 -7,13 5,-2 5,3 -7))");
    let alt_shell = disk("POLYGON((3 -7,5 -6,13 5,-2 5,3 -7))");
    let hole_disk = disk("POLYGON((6 -4,7 -3,9 0,6 -4))");
    assert_eq!(relation(&orig_shell, &hole_disk), *b"212FF1FF2");
    assert_eq!(relation(&direct_shell, &hole_disk), *b"FF2FF1212");
    assert_eq!(relation(&alt_shell, &hole_disk), *b"212FF1FF2");
    let Shape::Polygon(shell) =
        parse("POLYGON Z((3.47 -7.447 10,13.089 4.634 10,-2 4.634 10,3.47 -7.447 10))")
    else {
        unreachable!()
    };
    let Shape::Polygon(hole) = parse("POLYGON Z((6 -4 20,9 0 20,7 -3 20,6 -4 20))") else {
        unreachable!()
    };
    let original = Shape::Polygon(Polygon::surface(
        SurfaceRing::new(shell.shell().unwrap().clone(), SurfaceSide::Left),
        vec![SurfaceRing::new(
            hole.shell().unwrap().clone(),
            SurfaceSide::Left,
        )],
    ));
    assert!(
        topology::spherical_validity(&original, frame)
            .unwrap()
            .is_none()
    );
    let selected = ready(run(vec![original], 1_000_000).unwrap());
    assert!(matches!(&selected,Shape::Polygon(p) if p.rings().len()==2));
    assert!(
        topology::spherical_validity(&selected, frame)
            .unwrap()
            .is_none()
    );
    assert_eq!(relation(&selected, &parse("POINT(4 0)"))[0], b'0');
    assert_eq!(relation(&selected, &parse("POINT(7.25 -2.5)"))[0], b'F');
    let readback = ready(run(vec![selected, parse("POINT(6 -4)")], 1_000_000).unwrap());
    let Shape::Point(p) = readback else {
        panic!("{readback:?}")
    };
    assert_eq!(p.z(), Some(20.));
}

#[test]
fn spherical_grid_detached_lines_keep_original_face_hosts() {
    use crate::geometry::types::{SurfaceRing, SurfaceSide};
    use crate::geometry::{Polygon, TopologyDomain};
    let frame = crate::geographic::GeographicFrame::crs84();
    let context =
        SourceArcContext::<crate::crs::GeodesicMetric>::new(TopologyDomain::Spherical(frame), None);
    let surface = |wkt, side| {
        let Shape::Polygon(p) = parse(wkt) else {
            unreachable!()
        };
        Shape::Polygon(Polygon::surface(
            SurfaceRing::new(p.shell().unwrap().clone(), side),
            vec![],
        ))
    };
    let rim = "POLYGON((4.3 -3,8 -3,5.3 3,4.3 -3))";
    let disk = surface(rim, SurfaceSide::Left);
    let complement = surface(rim, SurfaceSide::Right);
    let lines = parse("MULTILINESTRING Z((2.2 0 12,3.2 0 13),(5.2 0 25,6.2 0 26))");
    let run = |input| {
        let mut work = GridWork::new("mixed detached line face hosts", 1_000_000);
        GeographicGrid {
            size: (1., 1.),
            origin: (0., 0.),
            context: &context,
            work: &mut work,
        }
        .aggregate(&rows(input, &[]), OverlayOp::Intersection)
        .unwrap()
    };
    let check = |area: &Shape, expected, points, samples| {
        for input in [vec![area.clone(), lines.clone()], vec![
            lines.clone(),
            area.clone(),
        ]] {
            let selected = ready(run(input));
            assert_eq!(
                selected.normalize().unwrap(),
                parse(expected).normalize().unwrap()
            );
            let reused = ready(run(vec![selected, parse(points)]));
            assert_eq!(
                reused.normalize().unwrap(),
                parse(samples).normalize().unwrap()
            );
        }
    };
    check(
        &disk,
        "LINESTRING Z(5 0 25,6 0 26)",
        "MULTIPOINT((2 0),(5 0),(6 0))",
        "MULTIPOINT Z((5 0 25),(6 0 26))",
    );
    check(
        &complement,
        "LINESTRING Z(2 0 12,3 0 13)",
        "MULTIPOINT((2 0),(3 0),(5 0))",
        "MULTIPOINT Z((2 0 12),(3 0 13))",
    );
    let relate = |a, b| spherical_relate(a, b, frame).unwrap().0;
    let west_neighbor = parse("LINESTRING Z(4.4 0.1 12,4.4 1.1 13)");
    assert_eq!(relate(&disk, &west_neighbor)[6], b'1');
    assert!(ready(run(vec![disk, west_neighbor])).is_empty());
}

#[test]
fn spherical_boundary_wire_is_shared_by_both_closed_sides() {
    use crate::geometry::types::{SurfaceRing, SurfaceSide};
    use crate::geometry::{Polygon, TopologyDomain};
    let frame = crate::geographic::GeographicFrame::crs84();
    let context =
        SourceArcContext::<crate::crs::GeodesicMetric>::new(TopologyDomain::Spherical(frame), None);
    let Shape::Polygon(raw) = parse("POLYGON((4 -3,8 -3,5 3,5 1,5 0,4 -3))") else {
        unreachable!();
    };
    let wire = parse("LINESTRING ZM(5 0 12 7,5 1 13 7)");
    let relate = |a: &Shape, b: &Shape| spherical_relate(a, b, frame).unwrap();
    let ordinary =
        |a: &Shape, b: &Shape, op| spherical_overlay(&[a, b], op, false, &context).unwrap();
    for side in [SurfaceSide::Left, SurfaceSide::Right] {
        let region = Shape::Polygon(Polygon::surface(
            SurfaceRing::new(raw.shell().unwrap().clone(), side),
            vec![],
        ));
        assert!(spherical_validity(&region, frame).unwrap().is_none());
        let matrix = relate(&region, &wire).0;
        assert_eq!([matrix[0], matrix[3]], [b'F', b'1']);
        let hit = ordinary(&region, &wire, OverlayOp::Intersection);
        assert_eq!(hit.normalize().unwrap(), wire.clone().normalize().unwrap());
        assert!(relate(&ordinary(&wire, &region, OverlayOp::Union), &region).is_equal_topo());
        assert!(ordinary(&wire, &region, OverlayOp::Difference).is_empty());
        assert!(relate(&ordinary(&region, &wire, OverlayOp::Difference), &region).is_equal_topo());
    }
}

#[rstest::rstest]
#[case::disk_intersection(SurfaceSide::Left, OverlayOp::Intersection)]
#[case::disk_union(SurfaceSide::Left, OverlayOp::Union)]
#[case::disk_difference(SurfaceSide::Left, OverlayOp::Difference)]
#[case::complement_intersection(SurfaceSide::Right, OverlayOp::Intersection)]
#[case::complement_union(SurfaceSide::Right, OverlayOp::Union)]
#[case::complement_difference(SurfaceSide::Right, OverlayOp::Difference)]
fn spherical_grid_prefers_certified_boundary_wire(
    #[case] side: SurfaceSide,
    #[case] op: OverlayOp,
) {
    use crate::geometry::types::{SurfaceRing, SurfaceSide};
    use crate::geometry::{Polygon, TopologyDomain};
    let frame = crate::geographic::GeographicFrame::crs84();
    let context =
        SourceArcContext::<crate::crs::GeodesicMetric>::new(TopologyDomain::Spherical(frame), None);
    let surface = |wkt, side| {
        let Shape::Polygon(p) = parse(wkt) else {
            unreachable!()
        };
        Shape::Polygon(Polygon::surface(
            SurfaceRing::new(p.shell().unwrap().clone(), side),
            vec![],
        ))
    };
    let region = surface("POLYGON((4.3 -3,8 -3,5.3 3,4.3 -3))", side);
    let expected = surface("POLYGON((4 -3,8 -3,5 3,5 1,5 0,4 -3))", side);
    // Neither drawing crosses the rim. Only the independently snapped
    // drawing puts this line inside it, so comparing events alone fails.
    let detached = parse("LINESTRING(4.6 0.1,4.6 1.1)");
    let drawn_line = parse("LINESTRING(5 0,5 1)");
    let drawn_disk = surface("POLYGON((4 -3,8 -3,5 3,4 -3))", SurfaceSide::Left);
    let relate = |a, b| topology::spherical_relate(a, b, frame).unwrap().0;
    assert_eq!(
        relate(&region, &detached)[0],
        if side == SurfaceSide::Left {
            b'F'
        } else {
            b'1'
        }
    );
    assert_eq!(relate(&drawn_disk, &drawn_line)[0], b'1');
    let measured = parse("LINESTRING ZM(5 0 12 7,5 1 13 7)");
    let oracle = |input: &[&Shape], op| spherical_overlay(input, op, false, &context).unwrap();
    let equal = |a: &Shape, b: &Shape| spherical_relate(a, b, frame).unwrap().is_equal_topo();
    for (reverse, swap) in [(false, false), (true, true)] {
        let wire = parse(if reverse {
            "LINESTRING ZM(4.6 1.1 13 7,4.6 0.1 12 7)"
        } else {
            "LINESTRING ZM(4.6 0.1 12 7,4.6 1.1 13 7)"
        });
        let (input, oracle_input) = if swap {
            (vec![wire, region.clone()], [&measured, &expected])
        } else {
            (vec![region.clone(), wire], [&expected, &measured])
        };
        let mut work = GridWork::new("forced boundary wire", 1_000_000);
        let actual = ready(
            GeographicGrid {
                size: (1., 1.),
                origin: (0., 0.),
                context: &context,
                work: &mut work,
            }
            .aggregate(&rows(input, &[]), op)
            .unwrap(),
        );
        let expected = oracle(&oracle_input, op);
        assert!(equal(&actual, &expected), "{actual:?}");
        if op == OverlayOp::Intersection {
            assert_eq!(
                actual.normalize().unwrap(),
                measured.clone().normalize().unwrap()
            );
        }
    }
}

#[test]
fn spherical_grid_partly_confined_mixed_path_preserves_both_endpoint_votes() {
    use crate::geometry::types::{SurfaceRing, SurfaceSide};
    use crate::geometry::{Coordinates as _, Polygon, TopologyDomain};
    let frame = crate::geographic::GeographicFrame::crs84();
    let sphere = geographiclib_rs::Geodesic::new(6_371_000., 0.);
    let metric = crate::crs::EllipsoidMetric::for_geodesic_at_frame(&sphere, 0, frame);
    let access = || Ok(&metric);
    let context = SourceArcContext::new(TopologyDomain::Spherical(frame), Some(&access));
    let Shape::Polygon(p) = parse("POLYGON((4.3 -3,8 -3,5.3 3,4.3 -3))") else {
        unreachable!()
    };
    let area = Shape::Polygon(Polygon::surface(
        SurfaceRing::new(p.shell().unwrap().clone(), SurfaceSide::Left),
        vec![],
    ));
    let run = |input, op| {
        let mut work = GridWork::new("contracted mixed original span", 1_000_000);
        GeographicGrid {
            size: (1., 1.),
            origin: (0., 0.),
            context: &context,
            work: &mut work,
        }
        .aggregate(&rows(input, &[]), op)
        .unwrap()
    };
    let a = parse(
        "GEOMETRYCOLLECTION(LINESTRING ZM(0 0 0 40,6.1 0 100 40,6.2 0 140 40,6.3 0 150 40,10 0 200 40), POINT ZM(12 2 77 77))",
    );
    let b = parse(
        "GEOMETRYCOLLECTION(LINESTRING ZM(10 0 200 40,6.3 0 150 40,6.2 0 140 40,6.1 0 100 40,0 0 0 40), POINT ZM(12 2 77 77))",
    );
    let i = OverlayOp::Intersection;
    for input in [vec![area.clone(), a.clone()], vec![b, area.clone()]] {
        let selected = ready(run(input.clone(), i));
        let Shape::LineString(span) = &selected else {
            panic!("{selected:?}")
        };
        assert_eq!(span.coord_count(), 3);
        let reentered = ready(run(
            vec![selected, parse("MULTIPOINT((4 0),(5 0),(6 0),(7 0),(8 0))")],
            i,
        ));
        let Shape::MultiPoint(points) = reentered else {
            panic!("{reentered:?}")
        };
        assert_eq!(points.coord_count(), 3);
        for (site, z) in [
            (5., 100. * 4.8 / 6.1),
            (6., 130.),
            (7., 150. + 50. * (6.65 - 6.3) / (10. - 6.3)),
        ] {
            let p = (0..3)
                .map(|k| points.point_at(k))
                .find(|p| p.x == site && p.y == 0.)
                .unwrap();
            assert!((p.z().unwrap() - z).abs() < 1e-9, "{p:?}");
            assert_eq!(p.m(), Some(40.));
        }
        let union = ready(run(input, OverlayOp::Union));
        let readback = ready(run(vec![union, parse("POINT(12 2)")], i));
        let Shape::Point(p) = readback else {
            panic!("{readback:?}")
        };
        assert_eq!((p.z(), p.m()), (Some(77.), Some(77.)));
    }
    let sharing = parse("LINESTRING(6.15 0,6.3 0,8 1)");
    assert!(matches!(
        run(vec![area, a, sharing], OverlayOp::Union),
        GridOutcome::Unresolved(_)
    ));
}

#[test]
fn spherical_grid_wholly_confined_mixed_member_retires_without_votes() {
    use crate::geometry::types::{SurfaceRing, SurfaceSide};
    use crate::geometry::{Polygon, TopologyDomain};
    let frame = crate::geographic::GeographicFrame::crs84();
    let sphere = geographiclib_rs::Geodesic::new(6_371_000., 0.);
    let metric = crate::crs::EllipsoidMetric::for_geodesic_at_frame(&sphere, 0, frame);
    let access = || Ok(&metric);
    let context = SourceArcContext::new(TopologyDomain::Spherical(frame), Some(&access));
    let Shape::Polygon(p) = parse("POLYGON((4.3 -3,8 -3,5.3 3,4.3 -3))") else {
        unreachable!()
    };
    let area = Shape::Polygon(Polygon::surface(
        SurfaceRing::new(p.shell().unwrap().clone(), SurfaceSide::Left),
        vec![],
    ));
    let run = |input, op, limit| {
        let mut work = GridWork::new("retired mixed spherical line", limit);
        GeographicGrid {
            size: (1., 1.),
            origin: (0., 0.),
            context: &context,
            work: &mut work,
        }
        .aggregate(&rows(input, &[]), op)
    };
    let baseline = parse("GEOMETRYCOLLECTION(LINESTRING Z(0 0 0,10 0 100),POINT Z(12 2 77))");
    let with_retired = parse(
        "GEOMETRYCOLLECTION(LINESTRING Z(5.1 0.05 999,5.2 0.05 999,5.2 0.1 999),LINESTRING Z(0 0 0,10 0 100),POINT Z(12 2 77))",
    );
    let i = OverlayOp::Intersection;
    let u = OverlayOp::Union;
    let expected = ready(run(vec![area.clone(), baseline], i, 1_000_000).unwrap());
    for input in [vec![area.clone(), with_retired.clone()], vec![
        with_retired,
        area,
    ]] {
        let selected = ready(run(input.clone(), i, 1_000_000).unwrap());
        assert_eq!(selected.normalize().unwrap(), expected.normalize().unwrap());
        let point = ready(run(vec![selected, parse("POINT(5 0)")], i, 1_000_000).unwrap());
        let Shape::Point(p) = point else {
            panic!("{point:?}")
        };
        assert!((p.z().unwrap() - 48.).abs() < 1e-9);
        let result = ready(run(input.clone(), u, 1_000_000).unwrap());
        let point = ready(run(vec![result, parse("POINT(12 2)")], i, 1_000_000).unwrap());
        let Shape::Point(p) = point else {
            panic!("{point:?}")
        };
        assert_eq!(p.z(), Some(77.));
        assert!(matches!(
            run(input, u, 20).unwrap_err().kind(),
            crate::error::ErrorKind::Geometry(GeometryErrorKind::GeographicGridWorkLimit { .. })
        ));
    }
}

#[test]
fn spherical_grid_stored_join_on_rim_keeps_both_original_roles() {
    use crate::geometry::types::{SurfaceRing, SurfaceSide};
    use crate::geometry::{Coordinates as _, Polygon, TopologyDomain};
    let frame = crate::geographic::GeographicFrame::crs84();
    let sphere = geographiclib_rs::Geodesic::new(6_371_000., 0.);
    let metric = crate::crs::EllipsoidMetric::for_geodesic_at_frame(&sphere, 0, frame);
    let access = || Ok(&metric);
    let context = SourceArcContext::new(TopologyDomain::Spherical(frame), Some(&access));
    let Shape::Polygon(p) =
        parse("POLYGON ZM((0.25 0 0 40,10.25 0 100 40,0.25 8.25 0 40,0.25 0 0 40))")
    else {
        unreachable!()
    };
    let area = Shape::Polygon(Polygon::surface(
        SurfaceRing::new(p.shell().unwrap().clone(), SurfaceSide::Left),
        vec![],
    ));
    let run = |shapes| {
        let mut work = GridWork::new("stored join on original polygon edge", 1_000_000);
        GeographicGrid {
            size: (1., 1.),
            origin: (0., 0.),
            context: &context,
            work: &mut work,
        }
        .aggregate(&rows(shapes, &[]), OverlayOp::Intersection)
        .unwrap()
    };
    for (text, reverse) in [
        (
            "LINESTRING ZM(5.25 -4 10 40,5.25 0 70 40,5.25 4 90 40)",
            false,
        ),
        (
            "LINESTRING ZM(5.25 4 90 40,5.25 0 70 40,5.25 -4 10 40)",
            true,
        ),
    ] {
        let line = parse(text);
        let selected = ready(run(if reverse {
            vec![line, area.clone()]
        } else {
            vec![area.clone(), line]
        }));
        let sample = ready(run(vec![
            selected,
            parse("MULTIPOINT((5 -1),(5 0),(5 4),(5 5))"),
        ]));
        let Shape::MultiPoint(points) = sample else {
            panic!("{sample:?}")
        };
        assert_eq!(points.coord_count(), 2);
        for (y, z) in [(0., 60.), (4., 90.)] {
            let p = (0..2)
                .map(|i| points.point_at(i))
                .find(|p| p.x == 5. && p.y == y)
                .unwrap();
            assert!((p.z().unwrap() - z).abs() < 1e-9, "{p:?}");
            assert_eq!(p.m(), Some(40.));
        }
    }
    // Invert the roles: the ring's closing record is the stored anchor
    // and the measured line has one interior clock there. Two explicit
    // point records remain two independent original votes.
    let Shape::Polygon(p) =
        parse("POLYGON ZM((5.25 0 70 40,8.25 4 20 40,2.25 4 20 40,5.25 0 70 40))")
    else {
        unreachable!()
    };
    let closure = Shape::Polygon(Polygon::surface(
        SurfaceRing::new(p.shell().unwrap().clone(), SurfaceSide::Left),
        vec![],
    ));
    let line_and_points = parse(
        "GEOMETRYCOLLECTION(LINESTRING ZM(5.25 -2 0 40,5.25 2 100 40),POINT ZM(5.25 0 150 40),POINT ZM(5.25 0 150 40))",
    );
    for input in [vec![closure.clone(), line_and_points.clone()], vec![
        line_and_points,
        closure,
    ]] {
        let selected = ready(run(input));
        let readback = ready(run(vec![selected, parse("POINT(5 0)")]));
        let Shape::Point(join) = readback else {
            panic!("{readback:?}")
        };
        assert!((join.z().unwrap() - 105.).abs() < 1e-9, "{join:?}");
        assert_eq!(join.m(), Some(40.));
    }

    let near = parse("LINESTRING(5.25 -4,5.25 -0.125,6 -2)");
    assert!(matches!(run(vec![area, near]), GridOutcome::Unresolved(_)));
}

#[test]
fn spherical_grid_transverse_line_fields_come_from_the_original_crossing() {
    use crate::geometry::types::{SurfaceRing, SurfaceSide};
    use crate::geometry::{Coordinates as _, Polygon, TopologyDomain};
    let frame = crate::geographic::GeographicFrame::crs84();
    let sphere = geographiclib_rs::Geodesic::new(6_371_000., 0.);
    let metric = crate::crs::EllipsoidMetric::for_geodesic_at_frame(&sphere, 0, frame);
    let access = || Ok(&metric);
    let context = SourceArcContext::new(TopologyDomain::Spherical(frame), Some(&access));
    let Shape::Polygon(polygon) = parse("POLYGON((4.3 -3,8 -3,5.3 3,4.3 -3))") else {
        unreachable!()
    };
    let area = Shape::Polygon(Polygon::surface(
        SurfaceRing::new(polygon.shell().unwrap().clone(), SurfaceSide::Left),
        vec![],
    ));
    let run = |shapes| {
        let mut work = GridWork::new("spherical transverse field clocks", 1_000_000);
        ready(
            GeographicGrid {
                size: (1., 1.),
                origin: (0., 0.),
                context: &context,
                work: &mut work,
            }
            .aggregate(&rows(shapes, &[]), OverlayOp::Intersection)
            .unwrap(),
        )
    };
    for line in [
        "LINESTRING ZM(0 0 0 0,10 0 100 1000)",
        "LINESTRING ZM(10 0 100 1000,0 0 0 0)",
    ] {
        let selected = run(vec![area.clone(), parse(line)]);
        let Shape::LineString(span) = &selected else {
            panic!("{selected:?}")
        };
        assert_eq!(span.coord_count(), 2);
        for (site, measure) in [(5., 480.), (7., 665.)] {
            let p = (0..2)
                .map(|i| span.point_at(i))
                .find(|p| p.x == site && p.y == 0.)
                .unwrap();
            assert!((p.z().unwrap() - measure / 10.).abs() < 1e-9, "{p:?}");
            assert!((p.m().unwrap() - measure).abs() < 1e-8, "{p:?}");
        }
        let sample = run(vec![selected, parse("MULTIPOINT((4 0),(5 0),(7 0),(8 0))")]);
        let Shape::MultiPoint(points) = sample else {
            panic!("{sample:?}")
        };
        assert_eq!(points.coord_count(), 2);
        for (site, measure) in [(5., 480.), (7., 665.)] {
            let p = (0..2)
                .map(|i| points.point_at(i))
                .find(|p| p.x == site && p.y == 0.)
                .unwrap();
            assert!((p.z().unwrap() - measure / 10.).abs() < 1e-9, "{p:?}");
            assert!((p.m().unwrap() - measure).abs() < 1e-8, "{p:?}");
        }
    }

    // A constant M is independent of each projected clock and can vote
    // exactly. Changing the ring's vote must drop M, without changing Z.
    let forward = "LINESTRING ZM(0 0 0 40,6 0 100 40,10 0 140 40)";
    let reverse = "LINESTRING ZM(10 0 140 40,6 0 100 40,0 0 0 40)";
    for (line, reverse) in [(forward, false), (reverse, true)] {
        let measured = parse(&format!(
            "GEOMETRYCOLLECTION({line},POINT ZM(6 0 180 40),POINT ZM(12 2 999 999))"
        ));
        for vote in [40, 41] {
            let Shape::Polygon(p) = parse(&format!(
                "POLYGON ZM((4.3 -3 20 {vote},8 -3 20 {vote},5.3 3 20 {vote},4.3 -3 20 {vote}))"
            )) else {
                unreachable!()
            };
            let rim = Shape::Polygon(Polygon::surface(
                SurfaceRing::new(p.shell().unwrap().clone(), SurfaceSide::Left),
                vec![],
            ));
            let input = if reverse {
                vec![measured.clone(), rim]
            } else {
                vec![rim, measured.clone()]
            };
            let selected = run(input);
            let sample = run(vec![
                selected,
                parse("MULTIPOINT((4 0),(5 0),(6 0),(7 0),(8 0),(12 2))"),
            ]);
            let Shape::MultiPoint(points) = sample else {
                panic!("{sample:?}")
            };
            assert_eq!(points.coord_count(), 3);
            for (site, z) in [(5., 50.), (6., 140.), (7., 63.25)] {
                let p = (0..3)
                    .map(|i| points.point_at(i))
                    .find(|p| p.x == site && p.y == 0.)
                    .unwrap();
                assert!((p.z().unwrap() - z).abs() < 1e-9, "{p:?}");
                assert_eq!(p.m(), (vote == 40).then_some(40.));
            }
        }
    }
}

#[test]
fn spherical_grid_moved_rim_clips_a_line_at_original_crossing_stations() {
    use crate::geometry::Polygon;
    use crate::geometry::types::{SurfaceRing, SurfaceSide};

    let frame = crate::geographic::GeographicFrame::crs84();
    let sphere = geographiclib_rs::Geodesic::new(6_371_000., 0.);
    let metric = crate::crs::EllipsoidMetric::for_geodesic_at_frame(&sphere, 0, frame);
    let access = || Ok(&metric);
    let context = SourceArcContext::new(
        crate::geometry::TopologyDomain::Spherical(frame),
        Some(&access),
    );
    let [
        area,
        line,
        reversed,
        naive,
        expected,
        sampler,
        bent,
        bent_back,
        self_crossing,
    ] = [
        "POLYGON((4.3 -3,8 -3,5.3 3,4.3 -3))",
        "LINESTRING(0 0,10 0)",
        "LINESTRING(10 0,0 0)",
        "POLYGON((4 -3,8 -3,5 3,4 -3))",
        "LINESTRING(5 0,7 0)",
        "MULTIPOINT((4 0),(5 0),(6 0),(7 0),(8 0))",
        "LINESTRING(-2 2,0 0,10 0,12 2)",
        "LINESTRING(12 2,10 0,0 0,-2 2)",
        "LINESTRING(-4 -2,-1 2,-4 2,-1 -2,0 0,10 0)",
    ]
    .map(parse);
    let surface = |shape, side| {
        let Shape::Polygon(polygon) = shape else {
            unreachable!()
        };
        Shape::Polygon(Polygon::surface(
            SurfaceRing::new(polygon.shell().unwrap().clone(), side),
            vec![],
        ))
    };
    let [area, naive] = [area, naive].map(|shape| surface(shape, SurfaceSide::Left));
    let run = |input, op, limit| {
        let mut work = GridWork::new("mixed spherical area crossing", limit);
        GeographicGrid {
            size: (1., 1.),
            origin: (0., 0.),
            context: &context,
            work: &mut work,
        }
        .aggregate(&rows(input, &[]), op)
    };
    let relate = |a: &Shape, b: &Shape| topology::spherical_relate(a, b, frame).unwrap().0;
    let temptation = parse("POINT(4.75 0)");
    assert_eq!(relate(&area, &temptation)[0], b'F');
    assert_eq!(relate(&naive, &temptation)[0], b'0');
    let [u, i] = [OverlayOp::Union, OverlayOp::Intersection];
    for (input, has_bends) in [
        (vec![area.clone(), line], false),
        (vec![reversed, area.clone()], false),
        (vec![area.clone(), bent], true),
        (vec![bent_back, area.clone()], true),
    ] {
        let selected = ready(run(input.clone(), i, 1_000_000).unwrap());
        assert_eq!(relate(&selected, &expected), *b"1FFF0FFF2");
        assert_eq!(relate(&selected, &temptation)[0], b'F');
        let selected = ready(run(vec![selected, sampler.clone()], i, 1_000_000).unwrap());
        assert_eq!(
            selected.normalize().unwrap(),
            parse("MULTIPOINT((5 0),(6 0),(7 0))").normalize().unwrap()
        );
        if has_bends {
            let union = ready(run(input.clone(), u, 1_000_000).unwrap());
            assert_eq!(relate(&union, &parse("POINT(-2 2)"))[3], b'0');
            assert_eq!(relate(&union, &parse("POINT(0 0)"))[0], b'0');
        }
        assert!(matches!(
            run(input, u, 20).unwrap_err().kind(),
            crate::error::ErrorKind::Geometry(GeometryErrorKind::GeographicGridWorkLimit { .. })
        ));
    }
    // Two passes through the same rim, joined outside its east side.
    let twice = parse("LINESTRING(0 0,10 0,10 1,0 1)");
    let twice_back = parse("LINESTRING(0 1,10 1,10 0,0 0)");
    let reversed_area = surface(
        parse("POLYGON((4.3 -3,5.3 3,8 -3,4.3 -3))"),
        SurfaceSide::Right,
    );
    let complement = surface(
        parse("POLYGON((4.3 -3,8 -3,5.3 3,4.3 -3))"),
        SurfaceSide::Right,
    );
    let expected_twice = parse("MULTILINESTRING((5 0,7 0),(5 1,6 1))");
    let samples = parse("MULTIPOINT((4 0),(5 0),(6 0),(7 0),(8 0),(4 1),(5 1),(6 1),(7 1))");
    let kept = parse("MULTIPOINT((5 0),(6 0),(7 0),(5 1),(6 1))");
    for input in [vec![area.clone(), twice.clone()], vec![
        twice_back,
        reversed_area,
    ]] {
        let selected = ready(run(input, i, 1_000_000).unwrap());
        assert_eq!(relate(&selected, &expected_twice), *b"1FFF0FFF2");
        assert_eq!(
            ready(run(vec![selected, samples.clone()], i, 1_000_000).unwrap())
                .normalize()
                .unwrap(),
            kept.normalize().unwrap()
        );
    }
    let selected = ready(run(vec![complement, twice], i, 1_000_000).unwrap());
    let complement_points = parse("MULTIPOINT((4 0),(5 0),(7 0),(8 0),(4 1),(5 1),(6 1),(7 1))");
    assert_eq!(
        ready(run(vec![selected, samples], i, 1_000_000).unwrap())
            .normalize()
            .unwrap(),
        complement_points.normalize().unwrap()
    );
    let inputs = vec![area, self_crossing];
    let clipped = ready(run(inputs.clone(), i, 1_000_000).unwrap());
    assert_eq!(relate(&clipped, &expected), *b"1FFF0FFF2");
    let drawing = ready(run(inputs, u, 1_000_000).unwrap());
    assert!(drawing.any_point(|p| p.x == -3. && p.y == 0.));
}

#[test]
fn spherical_grid_confined_shell_keeps_only_its_certified_outside_label() {
    use SurfaceSide::{Left, Right};

    use crate::geometry::types::{SurfaceRing, SurfaceSide};
    use crate::geometry::{Polygon, TopologyDomain};
    let frame = crate::geographic::GeographicFrame::crs84();
    let sphere = geographiclib_rs::Geodesic::new(6_371_000., 0.);
    let metric = crate::crs::EllipsoidMetric::for_geodesic_at_frame(&sphere, 0, frame);
    let access = || Ok(&metric);
    let context = SourceArcContext::new(TopologyDomain::Spherical(frame), Some(&access));
    let surface = |wkt, side| {
        let Shape::Polygon(p) = parse(wkt) else {
            unreachable!()
        };
        Shape::Polygon(Polygon::surface(
            SurfaceRing::new(p.shell().unwrap().clone(), side),
            vec![],
        ))
    };
    let rim = "POLYGON ZM((0.15 0.15 900 99,0.35 0.15 900 99,0.15 0.35 900 99,0.15 0.15 900 99))";
    let rev = "POLYGON ZM((0.15 0.15 900 99,0.15 0.35 900 99,0.35 0.15 900 99,0.15 0.15 900 99))";
    let live = surface(
        "POLYGON ZM((3 -2 100 8,8 -2 100 8,3 3 100 8,3 -2 100 8))",
        Left,
    );
    let line = parse("LINESTRING ZM(0 -1 10 7,0 1 30 7)");
    let run = |input, op| {
        let mut work = GridWork::new("confined shell quotient", 1_000_000);
        GeographicGrid {
            size: (1., 1.),
            origin: (0., 0.),
            context: &context,
            work: &mut work,
        }
        .aggregate(&rows(input, &[]), op)
        .unwrap()
    };
    let [u, i] = [OverlayOp::Union, OverlayOp::Intersection];
    let positive = |shape: &Shape, probe: &Shape| {
        topology::spherical_relate(shape, probe, frame).unwrap().0[0] != b'F'
    };
    for (wkt, bounded, complement, swapped) in [(rim, Left, Right, false), (rev, Right, Left, true)]
    {
        for (side, outside) in [(bounded, false), (complement, true)] {
            let small = surface(wkt, side);
            assert_eq!(positive(&small, &parse("POINT(0.2 0.2)")), !outside);
            assert_eq!(positive(&small, &line), outside);
            let mut pair = if outside {
                vec![
                    small,
                    Shape::geometry_collection(vec![live.clone(), line.clone()]).unwrap(),
                ]
            } else {
                vec![
                    Shape::geometry_collection(vec![small, live.clone()]).unwrap(),
                    line.clone(),
                ]
            };
            if swapped {
                pair.reverse();
            }
            let intersection = ready(run(pair.clone(), i));
            let union = ready(run(pair, u));
            let carried = if outside {
                assert!(matches!(&union, Shape::Polygon(p) if p.shell().is_none()));
                intersection
            } else {
                assert!(intersection.is_empty());
                assert!(positive(&union, &parse("POINT(4 0)")));
                assert!(!positive(&union, &parse("POINT(0 2)")));
                let Shape::Point(kept) = ready(run(vec![union.clone(), parse("POINT(3 -2)")], i))
                else {
                    panic!("missing original live rim")
                };
                assert_eq!((kept.z(), kept.m()), (Some(100.), Some(8.)));
                union
            };
            let Shape::Point(p) = ready(run(vec![carried, parse("POINT(0 0)")], i)) else {
                panic!("missing independent line")
            };
            assert_eq!((p.x, p.y, p.m()), (0., 0., Some(7.)));
            assert!((p.z().unwrap() - 20.).abs() < 1e-9, "{p:?}");
        }
    }
}

#[test]
fn spherical_grid_confined_shell_without_an_authored_exterior_witness() {
    use crate::geometry::types::SurfaceRing;
    use crate::geometry::types::SurfaceSide::*;
    use crate::geometry::{Polygon, TopologyDomain};
    let frame = crate::geographic::GeographicFrame::crs84();
    let sphere = geographiclib_rs::Geodesic::new(6_371_000., 0.);
    let metric = crate::crs::EllipsoidMetric::for_geodesic_at_frame(&sphere, 0, frame);
    let access = || Ok(&metric);
    let context = SourceArcContext::new(TopologyDomain::Spherical(frame), Some(&access));
    let run = |input, op| {
        let mut work = GridWork::new("confined shell outside face", 1_000_000);
        GeographicGrid {
            size: (1., 1.),
            origin: (0., 0.),
            context: &context,
            work: &mut work,
        }
        .aggregate(&rows(input, &[]), op)
        .unwrap()
    };
    let outside = parse("POINT ZM(0 0 11 7)");
    let inside = parse("POINT ZM(0.2 0.2 21 17)");
    let rim = "POLYGON ZM((0.15 0.15 900 99,0.35 0.15 900 99,0.15 0.35 900 99,0.15 0.15 900 99))";
    let rev = "POLYGON ZM((0.15 0.15 900 99,0.15 0.35 900 99,0.35 0.15 900 99,0.15 0.15 900 99))";
    let quad = "POLYGON ZM((0.15 0.15 900 99,0.35 0.15 900 99,0.35 0.35 900 99,0.15 0.35 900 99,0.15 0.15 900 99))";
    let quad_rev = "POLYGON ZM((0.15 0.15 900 99,0.15 0.35 900 99,0.35 0.35 900 99,0.35 0.15 900 99,0.15 0.15 900 99))";
    let [union, intersection] = [OverlayOp::Union, OverlayOp::Intersection];
    let point_vote = |shape: Shape| {
        let Shape::Point(p) = shape else {
            panic!("missing independent point: {shape:?}");
        };
        assert_eq!((p.x, p.y, p.z(), p.m()), (0., 0., Some(11.), Some(7.)));
    };
    for (wkt, bounded, complement, reverse) in [
        (quad, Left, Right, false),
        (quad_rev, Right, Left, true),
        (rim, Left, Right, false),
        (rev, Right, Left, true),
    ] {
        let Shape::Polygon(poly) = parse(wkt) else {
            unreachable!()
        };
        for (side, full) in [(bounded, false), (complement, true)] {
            let small = Shape::Polygon(Polygon::surface(
                SurfaceRing::new(poly.shell().unwrap().clone(), side),
                vec![],
            ));
            let pair = |point: Shape| {
                if reverse {
                    vec![point, small.clone()]
                } else {
                    vec![small.clone(), point]
                }
            };
            let relate =
                |point| topology::spherical_relate(&small, point, frame).unwrap().0[0] != b'F';
            assert_eq!(relate(&outside), full);
            assert_eq!(relate(&inside), !full);
            let u = ready(run(pair(outside.clone()), union));
            let i = ready(run(pair(outside.clone()), intersection));
            let carried = if full {
                assert!(matches!(u, Shape::Polygon(p) if p.shell().is_none()));
                i
            } else {
                assert!(i.is_empty());
                u
            };
            point_vote(carried.clone());
            point_vote(ready(run(vec![carried, parse("POINT(0 0)")], intersection)));
            let hosted = pair(inside.clone());
            let intersected = ready(run(hosted.clone(), intersection));
            let united = ready(run(hosted, union));
            let selected = if full {
                assert!(matches!(united, Shape::Polygon(p) if p.is_full()));
                intersected
            } else {
                assert!(intersected.is_empty());
                united
            };
            assert_eq!(selected, parse("POINT ZM(0 0 21 17)"));
        }
    }
}

#[test]
fn spherical_grid_contracts_a_confined_shell_and_holes_together() {
    use SurfaceSide::{Left, Right};

    use crate::geometry::types::{SurfaceRing, SurfaceSide};
    use crate::geometry::{Polygon, TopologyDomain};
    let frame = crate::geographic::GeographicFrame::crs84();
    let sphere = geographiclib_rs::Geodesic::new(6_371_000., 0.);
    let metric = crate::crs::EllipsoidMetric::for_geodesic_at_frame(&sphere, 0, frame);
    let access = || Ok(&metric);
    let context = SourceArcContext::new(TopologyDomain::Spherical(frame), Some(&access));
    let ring = |wkt, side| {
        let Shape::Polygon(p) = parse(wkt) else {
            unreachable!()
        };
        SurfaceRing::new(p.shell().unwrap().clone(), side)
    };
    let shell = "POLYGON ZM((0.08 0.08 900 99,0.31 0.08 900 99,0.31 0.31 900 99,0.08 0.31 900 99,0.08 0.08 900 99))";
    let shell_rev = "POLYGON ZM((0.08 0.08 900 99,0.08 0.31 900 99,0.31 0.31 900 99,0.31 0.08 900 99,0.08 0.08 900 99))";
    let inner = "POLYGON ZM((0.14 0.14 800 88,0.14 0.23 800 88,0.23 0.14 800 88,0.14 0.14 800 88))";
    let outer =
        "POLYGON ZM((-0.33 -0.33 800 88,-0.33 -0.2 800 88,-0.2 -0.33 800 88,-0.33 -0.33 800 88))";
    let outside = parse("POINT ZM(0 0 11 7)");
    let in_shell = parse("POINT ZM(0.27 0.27 21 17)");
    let in_inner = parse("POINT ZM(0.16 0.16 21 17)");
    let in_outer = parse("POINT ZM(-0.31 -0.31 21 17)");
    let run = |input, op| {
        let mut work = GridWork::new("confined shell and holes", 1_000_000);
        GeographicGrid {
            size: (1., 1.),
            origin: (0., 0.),
            context: &context,
            work: &mut work,
        }
        .aggregate(&rows(input, &[]), op)
        .unwrap()
    };
    let [u, i] = [OverlayOp::Union, OverlayOp::Intersection];
    for (wkt, bounded, complement, reverse) in
        [(shell, Left, Right, false), (shell_rev, Right, Left, true)]
    {
        for (side, hole, full) in [(bounded, inner, false), (complement, outer, true)] {
            let patch = Shape::Polygon(Polygon::surface(ring(wkt, side), vec![ring(hole, Left)]));
            let valid = topology::spherical_validity(&patch, frame).unwrap();
            assert!(valid.is_none(), "original patch must be valid: {valid:?}");
            let contains = |p| topology::spherical_relate(&patch, p, frame).unwrap().0[0] == b'0';
            assert_eq!(contains(&outside), full);
            assert_eq!(contains(&in_shell), !full);
            assert!(!contains(if full { &in_outer } else { &in_inner }));
            let pair = |point: Shape| {
                if reverse {
                    vec![point, patch.clone()]
                } else {
                    vec![patch.clone(), point]
                }
            };
            let union = ready(run(pair(outside.clone()), u));
            let intersection = ready(run(pair(outside.clone()), i));
            let retained = if full {
                assert!(matches!(union, Shape::Polygon(p) if p.shell().is_none()));
                intersection
            } else {
                assert!(intersection.is_empty());
                union
            };
            let reread = ready(run(vec![retained, parse("POINT(0 0)")], i));
            let Shape::Point(p) = reread else {
                panic!("missing independent measured point: {reread:?}")
            };
            assert_eq!((p.x, p.y, p.z(), p.m()), (0., 0., Some(11.), Some(7.)));
            let live = |text| Shape::Polygon(Polygon::surface(ring(text, Left), vec![]));
            let selector = live(if full {
                "POLYGON((-4 -4,8 -4,-4 8,-4 -4))"
            } else {
                "POLYGON((10 0,14 0,10 4,10 0))"
            });
            let expected = parse("POINT ZM(0 0 21 17)");
            for root in [
                in_shell.clone(),
                if full {
                    in_outer.clone()
                } else {
                    in_inner.clone()
                },
            ] {
                let mut operands = pair(root);
                operands.insert(1, selector.clone());
                let intersection = ready(run(operands.clone(), i));
                let union = ready(run(operands, u));
                let retained = if full {
                    assert!(matches!(union, Shape::Polygon(p) if p.is_full()));
                    intersection
                } else {
                    assert!(intersection.is_empty());
                    assert!(matches!(&union, Shape::GeometryCollection(_)));
                    union
                };
                assert_eq!(ready(run(vec![retained, parse("POINT(0 0)")], i)), expected);
            }
            // The label quotient cannot put an originally interior
            // point onto a boundary of a different surviving member.
            let blocking = live("POLYGON((-0.2 -4,8 -4,-0.2 8,-0.2 -4))");
            let mut operands = pair(in_shell.clone());
            operands.insert(1, blocking);
            assert!(matches!(run(operands, i), GridOutcome::Unresolved(_)));
        }
    }
}

#[test]
fn spherical_grid_confined_member_and_independent_line() {
    use crate::geometry::types::{SurfaceRing, SurfaceSide};
    use crate::geometry::{Polygon, TopologyDomain};
    let frame = crate::geographic::GeographicFrame::crs84();
    let sphere = geographiclib_rs::Geodesic::new(6_371_000., 0.);
    let metric = crate::crs::EllipsoidMetric::for_geodesic_at_frame(&sphere, 0, frame);
    let access = || Ok(&metric);
    let context = SourceArcContext::new(TopologyDomain::Spherical(frame), Some(&access));
    let Shape::Polygon(rim) = parse(
        "POLYGON ZM((0.08 0.08 900 99,0.31 0.08 900 99,0.31 0.31 900 99,0.08 0.31 900 99,0.08 0.08 900 99))",
    ) else {
        unreachable!()
    };
    let surface = |side| {
        Shape::Polygon(Polygon::surface(
            SurfaceRing::new(rim.shell().unwrap().clone(), side),
            vec![],
        ))
    };
    let disk = surface(SurfaceSide::Left);
    let complement = surface(SurfaceSide::Right);
    let dead = parse("LINESTRING ZM(0.12 0.18 700 33,0.24 0.18 800 33)");
    let live = parse("LINESTRING ZM(0.2 -1 10 7,0.2 1 30 7)");
    let root = parse("POINT ZM(0 0 11 7)");
    let relate = |p: &Shape, l: &Shape| topology::spherical_relate(p, l, frame).unwrap().0;
    assert_eq!(relate(&disk, &dead)[0], b'1');
    assert_eq!(relate(&disk, &dead)[3], b'F');
    assert_eq!(relate(&disk, &live)[0], b'1');
    assert_eq!(relate(&disk, &live)[3], b'0');
    let run = |input, op| {
        let mut work = GridWork::new("line support and confined member", 1_000_000);
        GeographicGrid {
            size: (1., 1.),
            origin: (0., 0.),
            context: &context,
            work: &mut work,
        }
        .aggregate(&rows(input, &[]), op)
        .unwrap()
    };
    let [u, i] = [OverlayOp::Union, OverlayOp::Intersection];
    assert_eq!(
        ready(run(vec![disk.clone(), dead.clone(), root.clone()], u)),
        root
    );
    assert!(ready(run(vec![complement.clone(), dead], i)).is_empty());
    let reversed = parse("LINESTRING ZM(0.2 1 30 7,0.2 -1 10 7)");
    for (line, swap) in [(live, false), (reversed, true)] {
        let pair = |area| {
            if swap {
                vec![line.clone(), area]
            } else {
                vec![area, line.clone()]
            }
        };
        let retained = ready(run(pair(disk.clone()), u));
        assert!(ready(run(pair(disk.clone()), i)).is_empty());
        let selected = ready(run(pair(complement.clone()), i));
        assert!(
            matches!(ready(run(pair(complement.clone()), u)), Shape::Polygon(p) if p.is_full())
        );
        for value in [retained, selected] {
            let Shape::LineString(path) = &value else {
                panic!("expected only the original line: {value:?}");
            };
            assert_eq!(
                path.points().count(),
                2,
                "the retired rim cannot mark the line"
            );
            let Shape::Point(p) = ready(run(vec![value, parse("POINT(0 0)")], i)) else {
                panic!("missing live line");
            };
            assert_eq!(p.m(), Some(7.));
            assert!((p.z().unwrap() - 20.).abs() < 1e-9, "{p:?}");
        }
    }
    // The live meridian keeps its two stored occurrences even though
    // the interval between them and the shared rim retire geometrically.
    let incident = parse("LINESTRING ZM(0.08 -1 10 7,0.08 0.08 15 7,0.08 0.31 25 7,0.08 1 30 7)");
    assert_eq!(relate(&disk, &incident)[3], b'1');
    let retained = ready(run(vec![disk, incident], u));
    let knot = ready(run(vec![retained, parse("POINT(0 0)")], i));
    assert_eq!(knot, parse("POINT ZM(0 0 20 7)"));
}

/// One spherical arrangement for the independent excluded-hole workflows.
struct ConfinedHoleGrid {
    frame: crate::geographic::GeographicFrame,
    sphere: geographiclib_rs::Geodesic,
}

impl ConfinedHoleGrid {
    const SHELL: &str = "POLYGON ZM((-4 -4 100 8,8 -4 100 8,-4 8 100 8,-4 -4 100 8))";
    const HOLE: &str =
        "POLYGON ZM((0.15 0.15 900 99,0.15 0.35 900 99,0.35 0.15 900 99,0.15 0.15 900 99))";

    fn new() -> Self {
        Self {
            frame: crate::geographic::GeographicFrame::crs84(),
            sphere: geographiclib_rs::Geodesic::new(6_371_000., 0.),
        }
    }

    /// Build the selected-side surface, optionally without its retiring hole.
    fn polygon(shell: &str, with_hole: bool) -> Shape {
        use crate::geometry::Polygon;
        use crate::geometry::types::SurfaceRing;

        let ring = |wkt| {
            let Shape::Polygon(p) = parse(wkt) else {
                unreachable!()
            };
            SurfaceRing::new(p.shell().unwrap().clone(), SurfaceSide::Left)
        };
        let holes = with_hole.then(|| ring(Self::HOLE)).into_iter().collect();
        Shape::Polygon(Polygon::surface(ring(shell), holes))
    }

    /// Return the original region and the same occupied shell with its hole filled.
    fn regions() -> (Shape, Shape) {
        (
            Self::polygon(Self::SHELL, true),
            Self::polygon(Self::SHELL, false),
        )
    }

    fn relate(&self, a: &Shape, b: &Shape) -> [u8; 9] {
        topology::spherical_relate(a, b, self.frame).unwrap().0
    }

    /// Run one overlay with the fixture’s per-operation grid budget.
    fn aggregate(&self, input: Vec<Shape>, op: OverlayOp) -> GridOutcome<Shape> {
        let metric =
            crate::crs::EllipsoidMetric::for_geodesic_at_frame(&self.sphere, 0, self.frame);
        let access = || Ok(&metric);
        let context = SourceArcContext::new(
            crate::geometry::TopologyDomain::Spherical(self.frame),
            Some(&access),
        );
        let mut work = GridWork::new("confined hole quotient", 1_000_000);
        GeographicGrid {
            size: (1., 1.),
            origin: (0., 0.),
            context: &context,
            work: &mut work,
        }
        .aggregate(&rows(input, &[]), op)
        .unwrap()
    }
}

#[test]
fn spherical_grid_confined_hole_preserves_independent_interiors() {
    let grid = ConfinedHoleGrid::new();
    let (original, surviving) = ConfinedHoleGrid::regions();
    let line = parse("LINESTRING ZM(0 -1 10 7,0 1 30 7)");
    let pin = parse("POINT(0 0)");
    let point = parse("POINT(0.2 0.2)");
    assert!(
        topology::spherical_validity(&original, grid.frame)
            .unwrap()
            .is_none()
    );
    assert_eq!(grid.relate(&original, &line)[0], b'1');
    assert_eq!(grid.relate(&original, &point)[0], b'F');
    assert_eq!(grid.relate(&surviving, &point)[0], b'0');
    let i = OverlayOp::Intersection;
    let check_fields = |result| {
        let Shape::Point(p) = result else {
            panic!("{result:?}")
        };
        assert_eq!((p.x, p.y, p.m()), (0., 0., Some(7.)));
        assert!((p.z().unwrap() - 20.).abs() < 1e-9, "{p:?}");
    };
    let selected = ready(grid.aggregate(vec![surviving, line.clone()], i));
    check_fields(ready(grid.aggregate(vec![selected, pin], i)));
    for pair in [vec![original.clone(), line.clone()], vec![
        line.clone(),
        original.clone(),
    ]] {
        let selected = ready(grid.aggregate(pair, i));
        assert_eq!(grid.relate(&selected, &line), *b"1FFF0FFF2");
        check_fields(ready(
            grid.aggregate(vec![selected, parse("POINT(0 0)")], i),
        ));
    }
    let union = ready(grid.aggregate(vec![original.clone(), line.clone()], OverlayOp::Union));
    assert!(matches!(&union, Shape::Polygon(p) if p.rings().len() == 1));
    // The measured point originally belongs to the excluded face. Once
    // the forced hole disappears, only its surviving shell contains it.
    let measured = parse("POINT ZM(0.2 0.2 21 17)");
    let expected = parse("POINT ZM(0 0 21 17)");
    for pair in [vec![original.clone(), measured.clone()], vec![
        measured,
        original.clone(),
    ]] {
        let intersection = ready(grid.aggregate(pair.clone(), i));
        assert_eq!(intersection, expected);
        let union = ready(grid.aggregate(pair, OverlayOp::Union));
        assert!(matches!(&union, Shape::Polygon(p) if p.rings().len() == 1));
        assert_eq!(grid.relate(&union, &parse("POINT(0 0)"))[0], b'0');
        assert_eq!(
            ready(grid.aggregate(vec![union, intersection], i)),
            expected
        );
    }
    // Hole retirement cannot admit a false contact on a live shell.
    let near = ConfinedHoleGrid::polygon(
        "POLYGON ZM((-0.2 -4 100 8,8 -4 100 8,-0.2 8 100 8,-0.2 -4 100 8))",
        true,
    );
    assert!(matches!(
        grid.aggregate(vec![near, point.clone()], i),
        GridOutcome::Unresolved(_)
    ));
    // Distinct original records meet only in the forced native drawing.
    assert_eq!(grid.relate(&line, &point)[0], b'F');
    let measured = parse("POINT ZM(0.2 0.2 40 17)");
    let collection = Shape::geometry_collection(vec![line.clone(), measured.clone()]).unwrap();
    let selected = ready(grid.aggregate(vec![original.clone(), collection.clone()], i));
    assert_eq!(grid.relate(&selected, &line), *b"1FFF0FFF2");
    let probe = parse("POINT(0 0)");
    let point_value = ready(grid.aggregate(vec![selected, probe], i));
    let Shape::Point(p) = point_value else {
        panic!("{point_value:?}")
    };
    assert!(
        (p.z().unwrap() - 30.).abs() < 1e-9 && p.m().is_none(),
        "{p:?}"
    );
    let hit = ready(grid.aggregate(vec![original.clone(), line.clone(), measured], i));
    assert_eq!(hit, point_value);
    let union = ready(grid.aggregate(vec![collection, original.clone()], OverlayOp::Union));
    assert!(matches!(&union, Shape::Polygon(p) if p.rings().len() == 1));
    let adjacent = parse("POINT ZM(0.6 0.2 40 17)");
    assert!(ready(grid.aggregate(vec![original, line, adjacent], i)).is_empty());
}

#[test]
fn spherical_grid_confined_hole_preserves_transverse_shell_crossings() {
    let grid = ConfinedHoleGrid::new();
    let (original, surviving) = ConfinedHoleGrid::regions();
    let i = OverlayOp::Intersection;
    // The live shell still clips the line. The two retired hole
    // crossings neither split the selected span nor donate fields.
    let u = OverlayOp::Union;
    for (text, swap) in [
        ("LINESTRING ZM(0.25 -6 0 7,0.25 6 120 7)", false),
        ("LINESTRING ZM(0.25 6 120 7,0.25 -6 0 7)", true),
    ] {
        let transverse = parse(text);
        assert_eq!(grid.relate(&original, &transverse)[3], b'0');
        assert_eq!(grid.relate(&original, &transverse)[6], b'1');
        let pair = |area| {
            if swap {
                vec![transverse.clone(), area]
            } else {
                vec![area, transverse.clone()]
            }
        };
        for op in [i, u] {
            let expected = ready(grid.aggregate(pair(surviving.clone()), op));
            let actual = ready(grid.aggregate(pair(original.clone()), op));
            assert_eq!(actual.normalize().unwrap(), expected.normalize().unwrap());
            if op == i {
                let Shape::LineString(path) = &actual else {
                    panic!("expected one clipped line");
                };
                assert_eq!(path.points().count(), 2);
                let probe = parse("POINT(0 0)");
                let point = ready(grid.aggregate(vec![actual, probe.clone()], i));
                assert_eq!(point, ready(grid.aggregate(vec![expected, probe], i)));
                let Shape::Point(p) = point else {
                    panic!("missing clipped line readback: {point:?}");
                };
                // At longitude 0.25 the two original great-circle shell
                // edges cross at latitudes -4.020091279634902 and
                // 3.789138377612282. The center of the drawn [-4,4]
                // link averages those original meridian clocks.
                let line_z =
                    (6. + f64::midpoint(-4.020_091_279_634_902, 3.789_138_377_612_282)) * 10.;
                // At both genuine crossings the live shell supplies
                // Z100 and a conflicting M8. The retired hole supplies neither.
                let expected_z = f64::midpoint(100., line_z);
                assert_eq!(p.m(), None);
                assert!((p.z().unwrap() - expected_z).abs() < 1e-8, "{p:?}");
            }
        }
    }
}

#[test]
fn spherical_grid_confined_hole_preserves_shared_line_occurrences() {
    let grid = ConfinedHoleGrid::new();
    let (original, surviving) = ConfinedHoleGrid::regions();
    let [u, i] = [OverlayOp::Union, OverlayOp::Intersection];
    for (text, swap) in [
        (
            "LINESTRING ZM(0.15 -6 0 8,0.15 0.15 60 8,0.15 0.35 65 8,0.15 6 120 8)",
            false,
        ),
        (
            "LINESTRING ZM(0.15 6 120 8,0.15 0.35 65 8,0.15 0.15 60 8,0.15 -6 0 8)",
            true,
        ),
    ] {
        let shared_rim = parse(text);
        assert_eq!(grid.relate(&original, &shared_rim)[3], b'1');
        let pair = |p| {
            if swap {
                vec![shared_rim.clone(), p]
            } else {
                vec![p, shared_rim.clone()]
            }
        };
        for op in [i, u] {
            let actual = ready(grid.aggregate(pair(original.clone()), op));
            let expected = ready(grid.aggregate(pair(surviving.clone()), op));
            assert_eq!(actual.normalize().unwrap(), expected.normalize().unwrap());
            if op == i {
                assert_eq!(
                    ready(grid.aggregate(vec![actual, parse("POINT(0 0)")], i)),
                    parse("POINT ZM(0 0 62.5 8)")
                );
            }
        }
    }
}

#[rstest::rstest]
#[case::intersection_forward(OverlayOp::Intersection, false)]
#[case::intersection_reverse(OverlayOp::Intersection, true)]
#[case::union_forward(OverlayOp::Union, false)]
#[case::union_reverse(OverlayOp::Union, true)]
fn spherical_grid_confined_hole_certifies_compulsory_shared_meridian(
    #[case] op: OverlayOp,
    #[case] swap: bool,
) {
    let grid = ConfinedHoleGrid::new();
    let (original, _) = ConfinedHoleGrid::regions();
    let [u, i] = [OverlayOp::Union, OverlayOp::Intersection];
    let metric = crate::crs::EllipsoidMetric::for_geodesic_at_frame(&grid.sphere, 0, grid.frame);
    let access = || Ok(&metric);
    let context = SourceArcContext::new(
        crate::geometry::TopologyDomain::Spherical(grid.frame),
        Some(&access),
    );
    let drawn = parse("LINESTRING(0 -6,0 6)");
    // The shell itself acquires the two certified crossing pins;
    // the unsplit great-circle rims are not the drawn boundary.
    let shell = ConfinedHoleGrid::polygon(
        "POLYGON ZM((-4 -4 100 8,0 -4 100 8,8 -4 100 8,0 4 100 8,-4 8 100 8,-4 -4 100 8))",
        false,
    );
    let ordinary =
        |op| topology::spherical_overlay(&[&shell, &drawn], op, false, &context).unwrap();
    let equal = |a: &Shape, b: &Shape| {
        topology::spherical_relate(a, b, grid.frame)
            .unwrap()
            .is_equal_topo()
    };
    let expected = ordinary(op);
    if op == i {
        assert!(equal(&expected, &parse("LINESTRING(0 -4,0 4)")));
    } else {
        for y in [-5., 5.] {
            let tail = Shape::Point(crate::geometry::Point::new_raw_xy(0., y));
            assert!(
                topology::spherical_relate(&expected, &tail, grid.frame)
                    .unwrap()
                    .is_intersects()
            );
        }
    }
    let shared_rim = parse(if swap {
        "LINESTRING ZM(0.15 6 120 8,0.15 0.35 65 8,0.15 0.15 60 8,0.15 -6 0 8)"
    } else {
        "LINESTRING ZM(0.15 -6 0 8,0.15 0.15 60 8,0.15 0.35 65 8,0.15 6 120 8)"
    });
    // Both original meridians survive, independently of the
    // retired hole. A constant field on the second isolates its
    // vote from the first line's two retained stored terminals.
    let other = parse(if swap {
        "LINESTRING ZM(0.4 6 80 8,0.4 -6 80 8)"
    } else {
        "LINESTRING ZM(0.4 -6 80 8,0.4 6 80 8)"
    });
    assert_eq!(grid.relate(&shared_rim, &other)[0], b'F');
    let rows = if swap {
        vec![other, shared_rim, original]
    } else {
        vec![original, shared_rim, other]
    };
    let actual = ready(grid.aggregate(rows, op));
    assert!(equal(&actual, &expected));
    if op == u {
        return;
    }
    let read =
        topology::spherical_overlay(&[&actual, &parse("POINT(0 0)")], i, false, &context).unwrap();
    assert_eq!(read, parse("POINT ZM(0 0 68.33333333333333 8)"));
}

#[test]
fn spherical_grid_confined_hole_keeps_separate_meridian_columns() {
    let grid = ConfinedHoleGrid::new();
    let (original, _) = ConfinedHoleGrid::regions();
    let retained = parse("LINESTRING ZM(0.15 -6 0 8,0.15 0.15 60 8,0.15 0.35 65 8,0.15 6 120 8)");
    let separated = parse("LINESTRING ZM(0.6 -6 80 8,0.6 6 80 8)");
    // Both arcs are fixed nonpolar meridians from −6 to +6. Their
    // entire longitude domains lie strictly in the two disjoint cells.
    assert_eq!(grid.relate(&retained, &separated)[0], b'F');
    let rows = vec![original, retained, separated];
    assert!(ready(grid.aggregate(rows.clone(), OverlayOp::Intersection)).is_empty());
    let actual = ready(grid.aggregate(rows, OverlayOp::Union));
    let shell =
        ConfinedHoleGrid::polygon("POLYGON((-4 -4,0 -4,1 -4,8 -4,1 3,0 4,-4 8,-4 -4))", false);
    let lines = parse("MULTILINESTRING((0 -6,0 6),(1 -6,1 6))");
    let metric = crate::crs::EllipsoidMetric::for_geodesic_at_frame(&grid.sphere, 0, grid.frame);
    let access = || Ok(&metric);
    let context = SourceArcContext::new(
        crate::geometry::TopologyDomain::Spherical(grid.frame),
        Some(&access),
    );
    let ordinary =
        |input: &[&Shape], op| topology::spherical_overlay(input, op, false, &context).unwrap();
    let expected = ordinary(&[&shell, &lines], OverlayOp::Union);
    assert!(
        topology::spherical_relate(&actual, &expected, grid.frame)
            .unwrap()
            .is_equal_topo()
    );
    for (probe, expected) in [
        ("POINT(0 -6)", "POINT ZM(0 -6 0 8)"),
        ("POINT(1 -6)", "POINT ZM(1 -6 80 8)"),
    ] {
        assert_eq!(
            ordinary(&[&actual, &parse(probe)], OverlayOp::Intersection),
            parse(expected)
        );
    }
}

/// Unit spherical grid for meridian-confined lobe recovery.
struct MeridianLobeGrid {
    frame: crate::geographic::GeographicFrame,
    sphere: geographiclib_rs::Geodesic,
}

impl MeridianLobeGrid {
    const TWO_LOBE_SURFACE: &str = "POLYGON ZM((-6 -4 1 7,0.15 -4 2 7,0.15 0.15 10 7,0.18 4.2 900 99,-0.18 4.2 900 99,-0.15 0.2 30 7,-2.85 0.2 35 7,-2.82 4.2 800 99,-3.18 4.2 800 99,-3.15 0.2 45 7,-6 0.2 3 7,-6 -4 1 7))";
    const TWO_LOBE_BODY: &str =
        "POLYGON ZM((-6 -4 1 7,0 -4 2 7,0 0 20 7,-3 0 40 7,-6 0 3 7,-6 -4 1 7))";
    const TWO_LOBE_LINE: &str = "LINESTRING ZM(-5 3 50 7,2 3 90 7)";

    fn new() -> Self {
        Self {
            frame: crate::geographic::GeographicFrame::crs84(),
            sphere: geographiclib_rs::Geodesic::new(6_371_000., 0.),
        }
    }

    /// Parse a shell with an explicit left-hand occupied side.
    fn surface(text: &str) -> Shape {
        use crate::geometry::Polygon;
        use crate::geometry::types::SurfaceRing;
        let Shape::Polygon(p) = parse(text) else {
            unreachable!()
        };
        Shape::Polygon(Polygon::surface(
            SurfaceRing::new(p.shell().unwrap().clone(), SurfaceSide::Left),
            vec![],
        ))
    }

    fn valid(&self, a: &Shape) -> bool {
        topology::spherical_validity(a, self.frame)
            .unwrap()
            .is_none()
    }

    fn relate(&self, a: &Shape, b: &Shape) -> [u8; 9] {
        topology::spherical_relate(a, b, self.frame).unwrap().0
    }

    /// Run native overlay with a fresh budget for each operation.
    fn aggregate(&self, input: Vec<Shape>, op: OverlayOp) -> Result<GridOutcome<Shape>> {
        let metric =
            crate::crs::EllipsoidMetric::for_geodesic_at_frame(&self.sphere, 0, self.frame);
        let access = || Ok(&metric);
        let context = SourceArcContext::new(
            crate::geometry::TopologyDomain::Spherical(self.frame),
            Some(&access),
        );
        let mut work = GridWork::new("partial meridian lobe", 1_000_000);
        GeographicGrid {
            size: (1., 1.),
            origin: (0., 0.),
            context: &context,
            work: &mut work,
        }
        .aggregate(&rows(input, &[]), op)
    }
}

#[rstest::rstest]
#[case::discarded_interval(0)]
#[case::surviving_crossings(1)]
#[case::surviving_point(2)]
#[case::authored_junction(3)]
fn spherical_grid_partial_meridian_lobe_discriminator(#[case] retained_crossing: u8) {
    let grid = MeridianLobeGrid::new();
    let surface = MeridianLobeGrid::surface;
    let original = surface(
        "POLYGON ZM((-4 -4 1 7,0.15 -4 2 7,0.15 0.15 10 7,0.18 4.2 900 99,-0.18 4.2 900 99,-0.15 0.2 30 7,-4 0.2 3 7,-4 -4 1 7))",
    );
    let candidate = surface("POLYGON ZM((-4 -4 1 7,0 -4 2 7,0 0 20 7,-4 0 3 7,-4 -4 1 7))");
    let line = parse("LINESTRING ZM(-2 3 50 7,2 3 90 7)");
    let probe = parse("POINT(0 3)");
    let cut = parse("LINESTRING(0.15 0.15,-0.15 0.2)");
    let original_body = surface("POLYGON((-4 -4,0.15 -4,0.15 0.15,-0.15 0.2,-4 0.2,-4 -4))");
    let original_lobe = surface("POLYGON((0.15 0.15,0.18 4.2,-0.18 4.2,-0.15 0.2,0.15 0.15))");
    assert!(grid.valid(&original) && grid.valid(&candidate));
    assert!(grid.valid(&original_body) && grid.valid(&original_lobe));
    // The cut is inside the original occupied face except for its
    // two actual stored endpoints. It never meets the independent line.
    let cut_relation = grid.relate(&original, &cut);
    assert_eq!([cut_relation[0], cut_relation[3], cut_relation[6]], [
        b'1', b'F', b'F'
    ]);
    assert_eq!(grid.relate(&cut, &line)[0], b'F');
    assert_eq!(grid.relate(&original_body, &line)[0], b'F');
    assert_eq!(grid.relate(&original_lobe, &line)[0], b'1');
    assert_eq!(grid.relate(&original_body, &original_lobe)[0], b'F');
    assert_eq!(grid.relate(&original_body, &original_lobe)[4], b'1');
    assert_eq!(grid.relate(&original, &line)[0], b'1');
    assert_eq!(grid.relate(&candidate, &line)[0], b'F');
    assert_eq!(grid.relate(&original, &probe)[0], b'0');
    for a in [&original, &candidate] {
        assert_eq!(grid.relate(a, &parse("POINT(-2 -2)"))[0], b'0');
    }
    let run = |input, op| grid.aggregate(input, op);
    let [u, i] = [OverlayOp::Union, OverlayOp::Intersection];
    if retained_crossing == 0 {
        let kept = ready(run(vec![candidate, line.clone()], u).unwrap());
        let line_endpoint = parse("POINT(-2 3)");
        let line_only = ready(run(vec![kept.clone(), line_endpoint.clone()], i).unwrap());
        assert_eq!(line_only, parse("POINT ZM(-2 3 50 7)"));
        let knot = ready(run(vec![kept.clone(), parse("POINT(0 0)")], i).unwrap());
        assert_eq!(knot, parse("POINT ZM(0 0 20 7)"));
        for pair in [vec![original.clone(), line.clone()], vec![line, original]] {
            let actual = ready(run(pair.clone(), u).unwrap());
            assert_eq!(
                actual.normalize().unwrap(),
                kept.clone().normalize().unwrap()
            );
            assert_eq!(
                ready(run(vec![actual.clone(), parse("POINT(0 0)")], i).unwrap()),
                parse("POINT ZM(0 0 20 7)")
            );
            assert_eq!(
                ready(run(vec![actual, line_endpoint.clone()], i).unwrap()),
                line_only
            );
            assert!(ready(run(pair, i).unwrap()).is_empty());
        }
        return;
    }
    if retained_crossing == 2 {
        let point = parse("POINT ZM(-4 -2.25 70 7)");
        let vertex = parse("POINT ZM(-4 -4 71 7)");
        let near = parse("POINT ZM(-4.1 -2.25 900 99)");
        assert_eq!(grid.relate(&original, &point)[3], b'0');
        assert_eq!(grid.relate(&original, &vertex)[3], b'0');
        assert_eq!(grid.relate(&original, &near)[6], b'0');
        for swap in [false, true] {
            let pair = |mark: Shape| {
                if swap {
                    vec![mark, original.clone()]
                } else {
                    vec![original.clone(), mark]
                }
            };
            let value = ready(run(pair(point.clone()), i).unwrap());
            let painted = ready(run(pair(point.clone()), u).unwrap());
            let reread = ready(run(vec![painted, parse("POINT(-4 -2)")], i).unwrap());
            assert_eq!(value, reread);
            let Shape::Point(p) = value else {
                panic!("missing original point station");
            };
            assert_eq!((p.x, p.y, p.m()), (-4., -2., Some(7.)));
            // Original latitude -2.25 is 1.75/4.2 along the meridian
            // ascending from Z1 to Z3, not halfway on the drawn chord.
            assert!(
                (p.z().unwrap() - (70. + 1. + 2. * 1.75 / 4.2) / 2.).abs() < 1e-8,
                "{p:?}"
            );
            assert_eq!(
                ready(run(pair(vertex.clone()), i).unwrap()),
                parse("POINT ZM(-4 -4 36 7)")
            );
            assert!(matches!(
                run(pair(near.clone()), i),
                Ok(GridOutcome::Unresolved(_))
            ));
        }
        return;
    }
    if retained_crossing == 3 {
        let lower = parse("LINESTRING ZM(-6 -3 1 7,-4 -2.25 60 7)");
        let upper = parse("LINESTRING ZM(-6 -1 2 7,-4 -2.25 90 7)");
        let near = parse("LINESTRING ZM(-6 -1 2 7,-4.1 -2.25 900 99)");
        assert_eq!(grid.relate(&original, &lower)[4], b'0');
        assert_eq!(grid.relate(&original, &upper)[4], b'0');
        assert_eq!(grid.relate(&lower, &near)[0], b'F');
        assert_eq!(grid.relate(&lower, &near)[4], b'F');
        for pair in [vec![original.clone(), lower.clone(), upper.clone()], vec![
            upper,
            original.clone(),
            lower.clone(),
        ]] {
            let hit = ready(run(pair.clone(), i).unwrap());
            let union = ready(run(pair, u).unwrap());
            let reread = ready(run(vec![union, parse("POINT(-4 -2)")], i).unwrap());
            assert_eq!(hit, reread);
            let Shape::Point(p) = hit else {
                panic!("missing original junction");
            };
            assert_eq!((p.x, p.y, p.m()), (-4., -2., Some(7.)));
            let shell_z = 1. + 2. * 1.75 / 4.2;
            assert!(
                (p.z().unwrap() - (60. + 90. + shell_z) / 3.).abs() < 1e-8,
                "{p:?}"
            );
        }
        assert!(matches!(
            run(vec![original, lower, near], i),
            Ok(GridOutcome::Unresolved(_))
        ));
        return;
    }
    let crossing = parse("LINESTRING ZM(-2 -6 0 7,-2 2 80 7)");
    assert_eq!(grid.relate(&original, &crossing)[3], b'0');
    for pair in [vec![original.clone(), crossing.clone()], vec![
        crossing, original,
    ]] {
        let selected = ready(run(pair, i).unwrap());
        let Shape::LineString(path) = &selected else {
            panic!("missing surviving crossing");
        };
        assert_eq!(path.points().count(), 2);
        // The upper rim contributes about Z17 (2/3.85 of the
        // west-to-east arc from Z3 to Z30); the original meridian
        // contributes about Z62 at its latitude of 0.2 degrees.
        for (y, minimum, maximum) in [(-4., 10., 11.), (0., 39.5, 39.6)] {
            let probe = Shape::Point(crate::geometry::Point::new_raw_xy(-2., y));
            let Shape::Point(p) = ready(run(vec![selected.clone(), probe], i).unwrap()) else {
                panic!("missing crossing readback");
            };
            assert_eq!(p.m(), Some(7.));
            assert!(p.z().is_some_and(|z| minimum < z && z < maximum), "{p:?}");
        }
    }
}

#[test]
fn spherical_grid_two_disjoint_loss_intervals_cuts_separate_the_lobes() {
    let grid = MeridianLobeGrid::new();
    let twin = MeridianLobeGrid::surface(MeridianLobeGrid::TWO_LOBE_SURFACE);
    let body = MeridianLobeGrid::surface(MeridianLobeGrid::TWO_LOBE_BODY);
    let line = parse(MeridianLobeGrid::TWO_LOBE_LINE);
    assert!(grid.valid(&twin));
    assert_eq!(grid.relate(&twin, &line)[0], b'1');
    assert!(grid.valid(&body));
    assert_eq!(grid.relate(&body, &line)[0], b'F');
    for chord in [
        "LINESTRING(0.15 0.15,-0.15 0.2)",
        "LINESTRING(-2.85 0.2,-3.15 0.2)",
    ] {
        let chord = parse(chord);
        let r = grid.relate(&twin, &chord);
        assert_eq!([r[0], r[3], r[6]], [b'1', b'F', b'F']);
        assert_eq!(grid.relate(&chord, &line)[0], b'F');
    }
}

#[rstest::rstest]
#[case::polygon_first(false)]
#[case::line_first(true)]
fn spherical_grid_two_disjoint_loss_intervals_leave_no_intersection(#[case] swap: bool) {
    let grid = MeridianLobeGrid::new();
    let twin = MeridianLobeGrid::surface(MeridianLobeGrid::TWO_LOBE_SURFACE);
    let line = parse(MeridianLobeGrid::TWO_LOBE_LINE);
    let input = if swap {
        vec![line, twin]
    } else {
        vec![twin, line]
    };
    assert!(ready(grid.aggregate(input, OverlayOp::Intersection).unwrap()).is_empty());
}

#[rstest::rstest]
#[case::polygon_first(false)]
#[case::line_first(true)]
fn spherical_grid_two_disjoint_loss_intervals_preserve_union_fields(#[case] swap: bool) {
    let grid = MeridianLobeGrid::new();
    let twin = MeridianLobeGrid::surface(MeridianLobeGrid::TWO_LOBE_SURFACE);
    let body = MeridianLobeGrid::surface(MeridianLobeGrid::TWO_LOBE_BODY);
    let line = parse(MeridianLobeGrid::TWO_LOBE_LINE);
    let [u, i] = [OverlayOp::Union, OverlayOp::Intersection];
    let reference = ready(grid.aggregate(vec![body, line.clone()], u).unwrap());
    let input = if swap {
        vec![line, twin]
    } else {
        vec![twin, line]
    };
    let union = ready(grid.aggregate(input, u).unwrap());
    assert_eq!(union.normalize().unwrap(), reference.normalize().unwrap());

    // Both cut stations and the independent line retain their original
    // fields; the two retired lobe tips contribute no point.
    let marks = parse("MULTIPOINT((0 0),(-3 0),(-5 3),(0 4),(-3 4))");
    let expected = parse("MULTIPOINT ZM((0 0 20 7),(-3 0 40 7),(-5 3 50 7))");
    assert_eq!(
        ready(grid.aggregate(vec![union, marks], i).unwrap())
            .normalize()
            .unwrap(),
        expected.normalize().unwrap()
    );
}

#[test]
fn spherical_grid_meridian_confined_member() {
    use crate::geometry::types::SurfaceRing;
    use crate::geometry::types::SurfaceSide::*;
    use crate::geometry::{Polygon, TopologyDomain};
    let frame = crate::geographic::GeographicFrame::crs84();
    let sphere = geographiclib_rs::Geodesic::new(6_371_000., 0.);
    let metric = crate::crs::EllipsoidMetric::for_geodesic_at_frame(&sphere, 0, frame);
    let access = || Ok(&metric);
    let context = SourceArcContext::new(TopologyDomain::Spherical(frame), Some(&access));
    let ring = |text, side| {
        let Shape::Polygon(p) = parse(text) else {
            unreachable!()
        };
        SurfaceRing::new(p.shell().unwrap().clone(), side)
    };
    let shell = "POLYGON ZM((-0.2 -2.2 900 99,0.2 -2.2 900 99,0.2 2.2 900 99,-0.2 2.2 900 99,-0.2 -2.2 900 99))";
    let hole = "POLYGON ZM((-0.12 0.65 800 88,-0.12 1.25 800 88,0.12 1.25 800 88,0.12 0.65 800 88,-0.12 0.65 800 88))";
    let disk = Shape::Polygon(Polygon::surface(ring(shell, Left), vec![ring(hole, Left)]));
    let complement = Shape::Polygon(Polygon::surface(ring(shell, Right), vec![]));
    let line = parse("LINESTRING ZM(0.02 -1.35 10 7,0.02 -0.1 30 7)");
    assert!(
        topology::spherical_validity(&disk, frame)
            .unwrap()
            .is_none()
    );
    assert_eq!(
        topology::spherical_relate(&disk, &line, frame).unwrap().0[0],
        b'1'
    );
    assert_eq!(
        topology::spherical_relate(&complement, &line, frame)
            .unwrap()
            .0[0],
        b'F'
    );
    let run = |input, op| {
        let mut work = GridWork::new("meridian-confined spherical member", 1_000_000);
        GeographicGrid {
            size: (1., 1.),
            origin: (0., 0.),
            context: &context,
            work: &mut work,
        }
        .aggregate(&rows(input, &[]), op)
        .unwrap()
    };
    let [u, i] = [OverlayOp::Union, OverlayOp::Intersection];
    let reverse = parse("LINESTRING ZM(0.02 -0.1 30 7,0.02 -1.35 10 7)");
    let expected = parse("LINESTRING ZM(0 -1 10 7,0 0 30 7)");
    for (line, swapped) in [(line.clone(), false), (reverse, true)] {
        let pair = |area| {
            if swapped {
                vec![line.clone(), area]
            } else {
                vec![area, line.clone()]
            }
        };
        let kept = ready(run(pair(disk.clone()), u));
        assert!(ready(run(pair(disk.clone()), i)).is_empty());
        let selected = ready(run(pair(complement.clone()), i));
        assert!(matches!(ready(run(pair(complement.clone()),u)),Shape::Polygon(p) if p.is_full()));
        for value in [kept, selected] {
            assert_eq!(
                value.normalize().unwrap(),
                expected.clone().normalize().unwrap()
            );
            assert_eq!(
                ready(run(vec![value, parse("POINT(0 0)")], i)),
                parse("POINT ZM(0 0 30 7)")
            );
        }
    }
    // The hole's one-site domain joins the shell's meridian domain,
    // but its original independent hosted point remains eligible.
    let hosted = parse("POINT ZM(0 0.9 71 17)");
    assert_eq!(
        topology::spherical_relate(&disk, &hosted, frame).unwrap().0[0],
        b'F'
    );
    let selected = ready(run(vec![disk.clone(), hosted], u));
    assert_eq!(
        ready(run(vec![selected, parse("POINT(0 1)")], i)),
        parse("POINT ZM(0 1 71 17)")
    );
    // A different, surviving shell cannot acquire the original line
    // merely because its detached vertex snaps to the line endpoint.
    let live = Shape::Polygon(Polygon::surface(
        ring("POLYGON((-0.3 0,-3 2,-3 -2,-0.3 0))", Left),
        vec![],
    ));
    assert!(matches!(
        run(vec![line, disk, live], u),
        GridOutcome::Unresolved(_)
    ));
}

#[test]
fn spherical_grid_meridian_confined_hole() {
    use crate::geometry::types::{SurfaceRing, SurfaceSide};
    use crate::geometry::{Polygon, TopologyDomain};
    let frame = crate::geographic::GeographicFrame::crs84();
    let sphere = geographiclib_rs::Geodesic::new(6_371_000., 0.);
    let metric = crate::crs::EllipsoidMetric::for_geodesic_at_frame(&sphere, 0, frame);
    let access = || Ok(&metric);
    let context = SourceArcContext::new(TopologyDomain::Spherical(frame), Some(&access));
    let ring = |text| {
        let Shape::Polygon(p) = parse(text) else {
            unreachable!()
        };
        SurfaceRing::new(p.shell().unwrap().clone(), SurfaceSide::Left)
    };
    let shell = "POLYGON ZM((-4 -4 100 7,8 -4 100 7,-4 8 100 7,-4 -4 100 7))";
    let hole = "POLYGON ZM((-0.2 -2.2 900 99,-0.2 2.2 900 99,0.2 2.2 900 99,0.2 -2.2 900 99,-0.2 -2.2 900 99))";
    let original = Shape::Polygon(Polygon::surface(ring(shell), vec![ring(hole)]));
    let line = parse("LINESTRING ZM(-6 0 0 7,6 0 120 7)");
    assert!(
        topology::spherical_validity(&original, frame)
            .unwrap()
            .is_none()
    );
    let relate = |a: &Shape, b: &Shape| topology::spherical_relate(a, b, frame).unwrap().0;
    assert_eq!(relate(&original, &parse("POINT(0 0)"))[0], b'F');
    assert_eq!(relate(&original, &line)[3], b'0');
    let run = |input, op| {
        let mut work = GridWork::new("meridian-confined spherical hole", 1_000_000);
        GeographicGrid {
            size: (1., 1.),
            origin: (0., 0.),
            context: &context,
            work: &mut work,
        }
        .aggregate(&rows(input, &[]), op)
        .unwrap()
    };
    // The hole's four pins occupy (0,-2) and (0,2), not one cell.
    // All original arcs remain in the longitude strip [-0.2, 0.2],
    // so every admitted route stays on the same meridian.
    let surviving = Shape::Polygon(Polygon::surface(ring(shell), vec![]));
    let [i, u] = [OverlayOp::Intersection, OverlayOp::Union];
    let reverse = parse("LINESTRING ZM(6 0 120 7,-6 0 0 7)");
    for (line, swap) in [(line.clone(), false), (reverse, true)] {
        let pair = |area| {
            if swap {
                vec![line.clone(), area]
            } else {
                vec![area, line.clone()]
            }
        };
        for op in [i, u] {
            let actual = ready(run(pair(original.clone()), op));
            let reference = ready(run(pair(surviving.clone()), op));
            assert_eq!(actual.normalize().unwrap(), reference.normalize().unwrap());
            if op == i {
                let Shape::LineString(path) = &actual else {
                    panic!("missing filled shell intersection");
                };
                assert_eq!(path.points().count(), 2);
                let p = ready(run(vec![actual, parse("POINT(0 0)")], i));
                let Shape::Point(p) = p else {
                    panic!("missing line readback");
                };
                // Solve the original shell great circle's equator
                // crossing between (-4,8) and (8,-4). The drawn link
                // spans [-4,4], but its right field clock is not 4°.
                let span = 12_f64.to_radians();
                let north = 8_f64.to_radians().tan();
                let south = 4_f64.to_radians().tan();
                let east = -4.
                    + (north * span.sin() / (south + north * span.cos()))
                        .atan()
                        .to_degrees();
                let original_line_z = (6. + f64::midpoint(-4., east)) * 10.;
                assert_eq!((p.x, p.y, p.m()), (0., 0., Some(7.)));
                assert!(
                    (p.z().unwrap() - f64::midpoint(100., original_line_z)).abs() < 1e-8,
                    "{p:?}"
                );
            }
        }
    }
    // This original hole has an independently legal grid drawing:
    // all its vertices are fixed and it still excludes the line center.
    let wide = Shape::Polygon(Polygon::surface(ring(shell), vec![ring(
        "POLYGON((-1 -2,-1 2,1 2,1 -2,-1 -2))",
    )]));
    let selected = ready(run(vec![wide, line], i));
    assert!(matches!(selected, Shape::MultiLineString(_)));
    assert!(ready(run(vec![selected, parse("POINT(0 0)")], i)).is_empty());
}

#[test]
fn spherical_grid_rehosts_an_original_hole_before_boolean_selection() {
    use crate::geometry::types::{SurfaceRing, SurfaceSide};
    use crate::geometry::{Polygon, TopologyDomain};
    let frame = crate::geographic::GeographicFrame::crs84();
    let sphere = geographiclib_rs::Geodesic::new(6_371_000., 0.);
    let metric = crate::crs::EllipsoidMetric::for_geodesic_at_frame(&sphere, 0, frame);
    let access = || Ok(&metric);
    let context = SourceArcContext::new(TopologyDomain::Spherical(frame), Some(&access));
    let ring = |wkt| {
        let Shape::Polygon(p) = parse(wkt) else {
            unreachable!()
        };
        SurfaceRing::new(p.shell().unwrap().clone(), SurfaceSide::Left)
    };
    let use_rings = |shell, hole| Shape::Polygon(Polygon::surface(ring(shell), vec![ring(hole)]));
    let hole = "POLYGON Z((5.2 1.1 20,5.2 2.1 20,6 2.1 20,6 1.1 20,5.2 1.1 20))";
    let pinned_hole = "POLYGON Z((5 1 20,5 2 20,6 2 20,6 1 20,5 1 20))";
    let original = use_rings(
        "POLYGON Z((4.44 -3.412 10,7.454 4.598 10,1 4.598 10,4.44 -3.412 10))",
        hole,
    );
    let direct = use_rings("POLYGON Z((4 -3 10,7 5 10,1 5 10,4 -3 10))", pinned_hole);
    let alternate = use_rings(
        "POLYGON Z((4 -3 10,6 0 10,7 5 10,1 5 10,4 -3 10))",
        pinned_hole,
    );
    let valid = |s: &Shape| topology::spherical_validity(s, frame).unwrap().is_none();
    assert!(valid(&original));
    assert!(!valid(&direct));
    assert!(valid(&alternate));
    let run = |input, op, limit| {
        let mut work = GridWork::new("preserve hosted spherical hole", limit);
        GeographicGrid {
            size: (1., 1.),
            origin: (0., 0.),
            context: &context,
            work: &mut work,
        }
        .aggregate(&rows(input, &[]), op)
    };
    let u = OverlayOp::Union;
    let i = OverlayOp::Intersection;
    let selected = ready(run(vec![original.clone()], u, 1_000_000).unwrap());
    assert!(valid(&selected));
    assert!(matches!(&selected,Shape::Polygon(p) if p.rings().len()==2));
    let locate = |s: &Shape, p: &str| {
        let m = topology::spherical_relate(s, &parse(p), frame).unwrap().0;
        [m[0], m[3], m[6]]
    };
    assert_eq!(locate(&selected, "POINT(4 2)"), *b"0FF");
    assert_eq!(locate(&selected, "POINT(5.5 1.5)"), *b"FF0");
    let measured = ready(run(vec![selected, parse("POINT(5 1)")], i, 1_000_000).unwrap());
    let Shape::Point(p) = measured else {
        panic!("{measured:?}")
    };
    assert_eq!(p.z(), Some(20.));
    assert!(matches!(
        run(vec![original], u, 20).unwrap_err().kind(),
        crate::error::ErrorKind::Geometry(GeometryErrorKind::GeographicGridWorkLimit { .. })
    ));
    // The rounded hole tip attaches to the shell at (6,0), without
    // crossing through it. The stored tip itself cannot be relocated.
    let shell = "POLYGON Z((4.4 -3.4 10,8.4 2.6 10,1 2.6 10,4.4 -3.4 10))";
    let hole = "POLYGON Z((5 0.1 20,5.1 1.1 20,6.1 0.1 20,5 0.1 20))";
    let original = use_rings(shell, hole);
    let original_shell = Shape::Polygon(Polygon::surface(ring(shell), vec![]));
    let direct_shell = Shape::Polygon(Polygon::surface(
        ring("POLYGON((4 -3,8 3,1 3,4 -3))"),
        vec![],
    ));
    let alternate_shell = "POLYGON Z((4 -3 10,7 0 10,8 3 10,1 3 10,4 -3 10))";
    let literal_hole = "POLYGON Z((5 0 20,5 1 20,6 0 20,5 0 20))";
    assert!(valid(&original));
    assert_eq!(locate(&original_shell, "POINT(6.1 0.1)"), *b"0FF");
    assert_eq!(locate(&direct_shell, "POINT(6 0)"), *b"F0F");
    assert!(valid(&use_rings(alternate_shell, literal_hole)));
    let selected = ready(run(vec![original], u, 1_000_000).unwrap());
    assert!(valid(&selected));
    assert!(matches!(&selected,Shape::Polygon(p) if p.rings().len()==2));
    assert_eq!(locate(&selected, "POINT(5.125 0.125)"), *b"FF0");
    let reused = ready(run(vec![selected, parse("POINT(6 0)")], i, 1_000_000).unwrap());
    let Shape::Point(p) = reused else {
        panic!("{reused:?}")
    };
    assert_eq!(p.z(), Some(20.));
}

#[test]
fn spherical_grid_checks_original_holes_before_certifying_moved_participants() {
    const LIMIT: u64 = 1_000_000;
    use crate::geometry::types::{SurfaceRing, SurfaceSide};
    use crate::geometry::{Polygon, TopologyDomain};
    let frame = crate::geographic::GeographicFrame::crs84();
    let context =
        SourceArcContext::<crate::crs::GeodesicMetric>::new(TopologyDomain::Spherical(frame), None);
    let shell = |wkt: &str| {
        let Shape::Polygon(p) = parse(wkt) else {
            unreachable!()
        };
        SurfaceRing::new(p.shell().unwrap().clone(), SurfaceSide::Left)
    };
    let a = |hole: &str| {
        Shape::Polygon(Polygon::surface(
            shell("POLYGON((0 0,20 0,0 20.25,0 0))"),
            vec![shell(hole)],
        ))
    };
    let b = Shape::Polygon(Polygon::surface(
        shell("POLYGON((4.3 -3,8 -3,8 3,5.3 3,4.3 -3))"),
        vec![],
    ));
    let good = a("POLYGON((2 2,2 4,4 4,4 2,2 2))");
    let bad = a("POLYGON((24 2,24 4,26 4,26 2,24 2))");
    let near = a("POLYGON((3 2,3 4,4.875 4,4.875 2,3 2))");
    assert!(
        topology::spherical_validity(&good, frame)
            .unwrap()
            .is_none()
    );
    assert!(topology::spherical_validity(&bad, frame).unwrap().is_some());
    assert!(
        topology::spherical_validity(&near, frame)
            .unwrap()
            .is_none()
    );
    let location = |shape: &Shape, wkt: &str| {
        let r = topology::spherical_relate(shape, &parse(wkt), frame)
            .unwrap()
            .0;
        [r[0], r[3], r[6]]
    };
    assert_eq!(location(&good, "POINT(3 3)"), *b"FF0");
    assert_eq!(location(&good, "POINT(2 3)"), *b"F0F");
    assert_eq!(location(&b, "POINT(4.875 2)"), *b"FF0");
    let run = |shapes, op, limit| {
        let mut work = GridWork::new("spherical original hole admission", limit);
        GeographicGrid {
            size: (1., 1.),
            origin: (0., 0.),
            context: &context,
            work: &mut work,
        }
        .aggregate(&rows(shapes, &[]), op)
    };
    let [u, i, d] = [
        OverlayOp::Union,
        OverlayOp::Intersection,
        OverlayOp::Difference,
    ];
    for (op, expected) in [
        (u, "MULTIPOINT((1 1),(2 3),(5 0),(6 1),(6 -1))"),
        (i, "MULTIPOINT((5 0),(6 1))"),
        (d, "MULTIPOINT((1 1),(2 3),(5 0))"),
    ] {
        let result = ready(run(vec![good.clone(), b.clone()], op, LIMIT).unwrap());
        assert!(matches!(&result, Shape::Polygon(p) if p.rings().len() == if op == i {1} else {2}));
        let probes = parse("MULTIPOINT((1 1),(2 3),(3 3),(5 0),(6 1),(6 -1))");
        let reuse = ready(run(vec![result, probes], i, LIMIT).unwrap());
        assert_eq!(
            reuse.normalize().unwrap(),
            parse(expected).normalize().unwrap()
        );
    }
    for unproved in [bad, near] {
        let ordinary = topology::spherical_overlay(&[&unproved, &b], u, false, &context).unwrap();
        assert!(!ordinary.is_empty());
        assert!(matches!(
            run(vec![unproved, b.clone()], u, LIMIT).unwrap(),
            GridOutcome::Unresolved(_)
        ));
    }
    assert!(matches!(
        run(vec![good, b], u, 30).unwrap_err().kind(),
        crate::error::ErrorKind::Geometry(GeometryErrorKind::GeographicGridWorkLimit { .. })
    ));
}

#[test]
fn spherical_grid_routes_an_original_interior_point_as_a_boundary_station() {
    use crate::geometry::types::{SurfaceRing, SurfaceSide};
    use crate::geometry::{Polygon, TopologyDomain};
    let frame = crate::geographic::GeographicFrame::crs84();
    let context =
        SourceArcContext::<crate::crs::GeodesicMetric>::new(TopologyDomain::Spherical(frame), None);
    let run = |shapes, op| {
        let mut work = GridWork::new("spherical interior point boundary station", 1_000_000);
        GeographicGrid {
            size: (1., 1.),
            origin: (0., 0.),
            context: &context,
            work: &mut work,
        }
        .aggregate(&rows(shapes, &[]), op)
        .unwrap()
    };
    let relation = |shape: &Shape, point: &str| {
        let m = topology::spherical_relate(shape, &parse(point), frame)
            .unwrap()
            .0;
        [m[0], m[3], m[6]]
    };
    let Shape::Polygon(raw) = parse("POLYGON((4.25 -3,8 -3,8 3,5.25 3,4.25 -3))") else {
        unreachable!()
    };
    let region = Shape::Polygon(Polygon::surface(
        SurfaceRing::new(raw.shell().unwrap().clone(), SurfaceSide::Left),
        vec![],
    ));
    assert_eq!(relation(&region, "POINT(4.75 0)"), *b"F0F");
    assert_eq!(relation(&region, "POINT(4.625 0)"), *b"FF0");
    assert_eq!(
        relation(&parse("LINESTRING(4 -3,5 3)"), "POINT(5 0)"),
        *b"FF0"
    );
    let marks = parse("MULTIPOINT((4.75 0),(4.25 -3),(10 0))");
    let u = OverlayOp::Union;
    let i = OverlayOp::Intersection;
    let hit = ready(run(vec![region.clone(), marks.clone()], i));
    let expected = parse("MULTIPOINT((5 0),(4 -3))");
    assert_eq!(hit.normalize().unwrap(), expected.normalize().unwrap());
    let mixed = ready(run(vec![region.clone(), marks.clone()], u));
    assert!(matches!(&mixed, Shape::GeometryCollection(_)));
    assert_eq!(relation(&mixed, "POINT(5 0)"), *b"F0F");
    let reuse = ready(run(
        vec![mixed, parse("MULTIPOINT((5 0),(4 -3),(10 0),(6 1),(11 0))")],
        i,
    ));
    assert_eq!(
        reuse.normalize().unwrap(),
        parse("MULTIPOINT((5 0),(4 -3),(10 0),(6 1))")
            .normalize()
            .unwrap()
    );
    assert!(matches!(
        run(vec![region.clone(), parse("POINT(4.625 0)")], i),
        GridOutcome::Unresolved(_)
    ));
    assert!(matches!(
        run(vec![region, marks, parse("POINT(4.625 0)")], u),
        GridOutcome::Unresolved(_)
    ));
}

#[test]
fn spherical_grid_retries_a_drawn_contact_with_a_mandatory_root() {
    const LIMIT: u64 = 1_000_000;
    use crate::geometry::types::{SurfaceRing, SurfaceSide};
    use crate::geometry::{Polygon, TopologyDomain};
    let frame = crate::geographic::GeographicFrame::crs84();
    let context =
        SourceArcContext::<crate::crs::GeodesicMetric>::new(TopologyDomain::Spherical(frame), None);
    let polygon = |hole: &str| {
        let ring = |wkt, side| {
            let Shape::Polygon(raw) = parse(wkt) else {
                unreachable!()
            };
            SurfaceRing::new(raw.shell().unwrap().clone(), side)
        };
        Shape::Polygon(Polygon::surface(
            ring(
                "POLYGON((0 -10,10 -10,20 -10,20 10,10 10.25,0 10,0 -10))",
                SurfaceSide::Left,
            ),
            vec![ring(hole, SurfaceSide::Right)],
        ))
    };
    let input = polygon("POLYGON((3.5 -5,10 -5,12.5 -5,12.5 5,10 5,7.25 5,3.5 -5))");
    let direct = polygon("POLYGON((2.5 -5,10 -5,12.5 -5,12.5 5,10 5,7.5 5,2.5 -5))");
    let alternate = polygon("POLYGON((2.5 -5,10 -5,12.5 -5,12.5 5,10 5,7.5 5,5 -5,2.5 -5))");
    let root = parse("POINT ZM(4.875 0 20 30)");
    let literal = parse("POINT(5 0)");
    let location = |s: &Shape, p: &Shape| {
        let r = topology::spherical_relate(s, p, frame).unwrap().0;
        [r[0], r[3], r[6]]
    };
    assert_eq!(location(&input, &root), *b"0FF");
    assert_eq!(location(&direct, &literal), *b"F0F");
    assert_eq!(location(&alternate, &literal), *b"0FF");
    let run = |input, op, budget| {
        let mut work = GridWork::new("retry an unexpected mandatory root contact", budget);
        GeographicGrid {
            size: (2.5, 5.),
            origin: (0., 0.),
            context: &context,
            work: &mut work,
        }
        .aggregate(&rows(input, &[]), op)
    };
    let u = OverlayOp::Union;
    let i = OverlayOp::Intersection;
    assert_eq!(
        location(
            &ready(run(vec![alternate, root.clone()], u, LIMIT).unwrap()),
            &literal
        ),
        *b"0FF"
    );
    let selected = ready(run(vec![input.clone(), root.clone()], u, LIMIT).unwrap());
    assert!(matches!(selected, Shape::Polygon(_)));
    assert_eq!(location(&selected, &literal), *b"0FF");
    assert_eq!(location(&selected, &parse("POINT(10 0)")), *b"FF0");
    for rows in [vec![input.clone(), root.clone()], vec![
        root.clone(),
        input.clone(),
    ]] {
        assert_eq!(
            ready(run(rows, i, LIMIT).unwrap()),
            parse("POINT ZM(5 0 20 30)")
        );
    }
    assert!(matches!(
        run(vec![input, root], u, 30).unwrap_err().kind(),
        crate::error::ErrorKind::Geometry(GeometryErrorKind::GeographicGridWorkLimit { .. })
    ));
}

#[test]
fn spherical_grid_rehosts_an_independent_polygon_before_selection() {
    use crate::geometry::TopologyDomain;
    use crate::geometry::types::SurfaceSide;
    let frame = crate::geographic::GeographicFrame::crs84();
    let metric = geographiclib_rs::Geodesic::new(6_371_000., 0.);
    let metric = crate::crs::EllipsoidMetric::for_geodesic_at_frame(&metric, 0, frame);
    let access = || Ok(&metric);
    let context = SourceArcContext::new(TopologyDomain::Spherical(frame), Some(&access));
    let disk = |wkt, side| {
        let Shape::Polygon(p) = parse(wkt) else {
            unreachable!()
        };
        Shape::Polygon(p.with_surface_sides(vec![side]).unwrap())
    };
    let left = SurfaceSide::Left;
    let raw = "POLYGON((3.47 -7.447,13.089 4.634,-2 4.634,3.47 -7.447))";
    let original = disk(raw, left);
    let direct = disk("POLYGON((3 -7,13 5,-2 5,3 -7))", left);
    let alternate = disk("POLYGON((3 -7,5 -6,13 5,-2 5,3 -7))", left);
    let guest = disk("POLYGON ZM((6 -4 20 7,7 -3 30 7,9 0 40 7,6 -4 20 7))", left);
    let relation = |a, b| topology::spherical_relate(a, b, frame).unwrap().0;
    assert_eq!(relation(&original, &guest), *b"212FF1FF2");
    assert_eq!(relation(&direct, &guest), *b"FF2FF1212");
    // At 15% of the original east arc the direction is approximately
    // (4.9256,-5.6399), strictly inside the (5,-6) inverse cell.
    assert_eq!(relation(&alternate, &guest), *b"212FF1FF2");
    let run = |input, op, limit| {
        let mut work = GridWork::new("hosted independent spherical polygon", limit);
        GeographicGrid {
            size: (1., 1.),
            origin: (0., 0.),
            context: &context,
            work: &mut work,
        }
        .aggregate(&rows(input, &[]), op)
    };
    let i = OverlayOp::Intersection;
    assert_eq!(
        ready(run(vec![alternate, guest.clone()], i, 1_000_000).unwrap())
            .normalize()
            .unwrap(),
        guest.normalize().unwrap()
    );
    for operands in [vec![original.clone(), guest.clone()], vec![
        guest.clone(),
        original.clone(),
    ]] {
        let selected = ready(run(operands, i, 1_000_000).unwrap());
        assert_eq!(selected.normalize().unwrap(), guest.normalize().unwrap());
        assert_eq!(
            ready(run(vec![selected, parse("POINT(6 -4)")], i, 1_000_000).unwrap()),
            parse("POINT ZM(6 -4 20 7)")
        );
    }
    // The geometric host proof is independent of the declared selected
    // side: in the complementary operand the same guest is excluded.
    let complement = disk(raw, SurfaceSide::Right);
    assert!(ready(run(vec![complement, guest.clone()], i, 1_000_000).unwrap()).is_empty());
    assert!(matches!(
        run(vec![original, guest], i, 20).unwrap_err().kind(),
        crate::error::ErrorKind::Geometry(GeometryErrorKind::GeographicGridWorkLimit { .. })
    ));
}

#[test]
fn spherical_grid_certifies_nested_moved_rings_without_an_incident_feature() {
    const LIMIT: u64 = 1_000_000;
    use crate::geometry::TopologyDomain;
    use crate::geometry::types::SurfaceSide;
    let frame = crate::geographic::GeographicFrame::crs84();
    let context =
        SourceArcContext::<crate::crs::GeodesicMetric>::new(TopologyDomain::Spherical(frame), None);
    let polygon = |wkt| {
        let Shape::Polygon(raw) = parse(wkt) else {
            unreachable!()
        };
        Shape::Polygon(raw.with_surface_sides(vec![SurfaceSide::Left]).unwrap())
    };
    let outer = polygon("POLYGON((0.25 0.25,12.25 0.25,12.25 12.25,0.25 12.25,0.25 0.25))");
    let inner = polygon(
        "POLYGON ZM((3.25 3.25 10 20,8.25 3.25 30 20,8.25 8.25 50 20,3.25 8.25 70 20,3.25 3.25 10 20))",
    );
    let run = |input, op, limit| {
        let mut work = GridWork::new("nested moved polygon boundary", limit);
        let result = GeographicGrid {
            size: (1., 1.),
            origin: (0., 0.),
            context: &context,
            work: &mut work,
        }
        .aggregate(&rows(input, &[]), op)?;
        Ok::<_, crate::error::Error>((ready(result), work.spent()))
    };
    let expected = polygon("POLYGON ZM((3 3 10 20,8 3 30 20,8 8 50 20,3 8 70 20,3 3 10 20))");
    let detached = Shape::geometry_collection(vec![outer.clone(), parse("POINT(30 30)")]).unwrap();
    let i = OverlayOp::Intersection;
    let (with_point, with_point_work) = run(vec![detached, inner.clone()], i, LIMIT).unwrap();
    let (selected, direct_work) = run(vec![outer.clone(), inner.clone()], i, LIMIT).unwrap();
    assert_eq!(selected.normalize().unwrap(), expected.normalize().unwrap());
    assert_eq!(
        selected.normalize().unwrap(),
        with_point.normalize().unwrap()
    );
    assert!(
        direct_work <= with_point_work,
        "{direct_work} > {with_point_work}"
    );
    let (difference, _) = run(vec![outer, inner], OverlayOp::Difference, LIMIT).unwrap();
    assert!(matches!(&difference, Shape::Polygon(p) if p.rings().len() == 2));
    let membership = |p| {
        topology::spherical_relate(&difference, &parse(p), frame)
            .unwrap()
            .0
    };
    assert_eq!(membership("POINT(1 1)")[0], b'0');
    assert_eq!(membership("POINT(5 5)")[6], b'0');
}

#[test]
fn spherical_grid_moves_authored_seam_ports_with_a_hosted_hole() {
    const LIMIT: u64 = 1_000_000;
    use crate::geometry::types::{SurfaceRing, SurfaceSide};
    use crate::geometry::{Polygon, TopologyDomain};
    let frame = crate::geographic::GeographicFrame::crs84();
    let sphere = geographiclib_rs::Geodesic::new(6_371_000., 0.);
    let metric = crate::crs::EllipsoidMetric::for_geodesic_at_frame(&sphere, 0, frame);
    let access = || Ok(&metric);
    let context = SourceArcContext::new(TopologyDomain::Spherical(frame), Some(&access));
    let ring = |wkt: &str, side| {
        let Shape::Polygon(raw) = parse(wkt) else {
            unreachable!()
        };
        SurfaceRing::new(raw.shell().unwrap().clone(), side)
    };
    let annulus = |top: f64, hole_top: f64| {
        let shell =
            format!("POLYGON((170 -10,180 -10,-170 -10,-170 10,-180 {top},170 10,170 -10))");
        let hole = format!(
            "POLYGON((177.5 -5,-180 -5,-177.5 -5,-177.5 5,180 {hole_top},177.5 5,177.5 -5))"
        );
        Shape::Polygon(Polygon::surface(ring(&shell, SurfaceSide::Left), vec![
            ring(&hole, SurfaceSide::Right),
        ]))
    };
    let moved = annulus(10.25, 5.25);
    let literal = annulus(10., 5.);
    let line = parse("LINESTRING ZM(0 20 70 20,10 20 90 20)");
    let run = |input, op, budget| {
        let mut work = GridWork::new("moved seam ring ports", budget);
        GeographicGrid {
            size: (2.5, 5.),
            origin: (0., 0.),
            context: &context,
            work: &mut work,
        }
        .aggregate(&rows(input, &[]), op)
    };
    let relation = |s: &Shape, wkt| {
        let r = topology::spherical_relate(s, &parse(wkt), frame).unwrap().0;
        [r[0], r[3], r[6]]
    };
    for s in [&moved, &literal] {
        assert!(topology::spherical_validity(s, frame).unwrap().is_none());
        // At the equator the two selected sides are separated by the authored
        // 170 and 177.5 degree meridians; the seam is in the open hole here.
        assert_eq!(relation(s, "POINT(175 0)"), *b"0FF");
        assert_eq!(relation(s, "POINT(177.5 0)"), *b"F0F");
        assert_eq!(relation(s, "POINT(180 0)"), *b"FF0");
    }
    assert_eq!(relation(&moved, "POINT(180 10.25)"), *b"F0F");
    assert_eq!(relation(&literal, "POINT(180 10.25)"), *b"FF0");
    assert_eq!(relation(&moved, "POINT(-180 5.25)"), *b"F0F");
    assert_eq!(relation(&literal, "POINT(-180 5.25)"), *b"0FF");
    let u = OverlayOp::Union;
    let i = OverlayOp::Intersection;
    for input in [vec![moved.clone(), line.clone()], vec![
        line.clone(),
        moved.clone(),
    ]] {
        let drawn = ready(run(input, u, LIMIT).unwrap());
        for (wkt, expected) in [
            ("POINT(175 0)", *b"0FF"),
            ("POINT(177.5 0)", *b"F0F"),
            ("POINT(-180 0)", *b"FF0"),
            ("POINT(-180 5)", *b"F0F"),
            ("POINT(-180 5.25)", *b"0FF"),
            ("POINT(180 10)", *b"F0F"),
            ("POINT(180 10.25)", *b"FF0"),
        ] {
            assert_eq!(relation(&drawn, wkt), expected);
        }
        assert_eq!(
            ready(run(vec![drawn.clone(), parse("POINT(0 20)")], i, LIMIT).unwrap()),
            parse("POINT ZM(0 20 70 20)")
        );
        assert!(ready(run(vec![drawn, parse("POINT(180 0)")], i, LIMIT).unwrap()).is_empty());
    }
    // Both source and drawn rims own this meridian, but the independent
    // point occupied the open annulus before rounding.
    assert_eq!(relation(&moved, "POINT(177.375 0)"), *b"0FF");
    assert_eq!(
        ready(run(vec![moved.clone(), parse("POINT(177.375 0)")], i, LIMIT).unwrap()),
        parse("POINT(177.5 0)")
    );
    for (hole, side) in [
        (
            "POLYGON ZM((177.5 -4.25 0 20,-180 -5 0 20,-177.5 -5 0 20,-177.5 5 100 20,180 5.25 100 20,177.5 5 100 20,177.5 -4.25 0 20))",
            SurfaceSide::Right,
        ),
        (
            "POLYGON ZM((177.5 -4.25 0 20,177.5 5 100 20,180 5.25 100 20,-177.5 5 100 20,-177.5 -5 0 20,-180 -5 0 20,177.5 -4.25 0 20))",
            SurfaceSide::Left,
        ),
    ] {
        let measured = Shape::Polygon(Polygon::surface(
            ring(
                "POLYGON((170 -10,180 -10,-170 -10,-170 10,-180 10.25,170 10,170 -10))",
                SurfaceSide::Left,
            ),
            vec![ring(hole, side)],
        ));
        assert_eq!(relation(&measured, "POINT(177.375 0)"), *b"0FF");
        let root = parse("POINT ZM(177.375 0 20 20)");
        let result = ready(run(vec![measured, root], i, LIMIT).unwrap());
        let Shape::Point(point) = result else {
            panic!("{result:?}")
        };
        assert_eq!([point.x, point.y], [177.5, 0.]);
        assert_eq!(point.m(), Some(20.));
        // The source rim contributes 100 * 4.25/9.25, not 50 from
        // the drawn +-5 endpoints; the independent stored point adds 20.
        let expected = f64::midpoint(20., 100. * 4.25 / 9.25);
        assert!((point.z().unwrap() - expected).abs() < 1e-9, "{point:?}");
        assert_eq!(
            ready(run(vec![result.clone(), parse("POINT(177.5 0)")], i, LIMIT).unwrap()),
            result
        );
    }
    // A chord hit on a sloping rim is not an invariant meridian. Its
    // original arc can visit (175,-5), leaving the point off the rim.
    // One fifth of its angular length from the south is approximately
    // (174.252,-3.0003), strictly inside that literal's inverse cell.
    let slope = Shape::Polygon(Polygon::surface(
        ring(
            "POLYGON((170 -10,180 -10,-170 -10,-170 10,-180 10.25,170 10,170 -10))",
            SurfaceSide::Left,
        ),
        vec![ring(
            "POLYGON((173.5 -5,-180 -5,-177.5 -5,-177.5 5,180 5,177.25 5,173.5 -5))",
            SurfaceSide::Right,
        )],
    ));
    assert_eq!(relation(&slope, "POINT(174.875 0)"), *b"0FF");
    let avoid = Shape::Polygon(Polygon::surface(
        ring(
            "POLYGON((170 -10,180 -10,-170 -10,-170 10,-180 10,170 10,170 -10))",
            SurfaceSide::Left,
        ),
        vec![ring(
            "POLYGON((172.5 -5,-180 -5,-177.5 -5,-177.5 5,180 5,177.5 5,175 -5,172.5 -5))",
            SurfaceSide::Right,
        )],
    ));
    assert!(
        topology::spherical_validity(&avoid, frame)
            .unwrap()
            .is_none()
    );
    assert_eq!(relation(&avoid, "POINT(175 0)"), *b"0FF");
    let probe = parse("POINT ZM(174.875 0 20 20)");
    let selected = run(vec![slope, probe], u, LIMIT).unwrap();
    let GridOutcome::Ready(drawn) = selected else {
        panic!("{selected:?}");
    };
    assert_eq!(relation(&drawn, "POINT(175 0)"), *b"0FF");
    assert!(
        topology::spherical_relate(&drawn, &avoid, frame)
            .unwrap()
            .is_equal_topo()
    );
    assert!(matches!(
        run(vec![moved, line], u, 30).unwrap_err().kind(),
        crate::error::ErrorKind::Geometry(GeometryErrorKind::GeographicGridWorkLimit { .. })
    ));
}

#[test]
fn spherical_grid_admits_aligned_seam_holes_on_the_original_atlas() {
    use crate::geometry::types::{SurfaceRing, SurfaceSide};
    use crate::geometry::{Polygon, TopologyDomain};
    let frame = crate::geographic::GeographicFrame::crs84();
    let sphere = geographiclib_rs::Geodesic::new(6_371_000., 0.);
    let metric = crate::crs::EllipsoidMetric::for_geodesic_at_frame(&sphere, 0, frame);
    let access = || Ok(&metric);
    let context = SourceArcContext::new(TopologyDomain::Spherical(frame), Some(&access));
    let ring = |wkt, side| {
        let Shape::Polygon(raw) = parse(wkt) else {
            unreachable!()
        };
        SurfaceRing::new(raw.shell().unwrap().clone(), side)
    };
    let shell = "POLYGON((170 -10,180 -10,-170 -10,-170 10,-180 10,170 10,170 -10))";
    let cut_hole = "POLYGON((177.5 -5,-180 -5,-177.5 -5,-177.5 5,180 5,177.5 5,177.5 -5))";
    let polygon = |side, hole| {
        Shape::Polygon(Polygon::surface(ring(shell, side), vec![ring(
            hole,
            SurfaceSide::Right,
        )]))
    };
    let bounded = polygon(SurfaceSide::Left, cut_hole);
    let line = parse("LINESTRING ZM(0 20 70 20,10 20 90 20)");
    let marks = parse("MULTIPOINT((180 0),(175 0),(-180 -5),(0 20))");
    let valid = |s: &Shape| topology::spherical_validity(s, frame).unwrap().is_none();
    let relation = |a: &Shape, b: &Shape| topology::spherical_relate(a, b, frame).unwrap().0;
    assert!(valid(&bounded));
    for (wkt, i) in [
        ("POINT(180 0)", 6),
        ("POINT(175 0)", 0),
        ("POINT(-180 -5)", 3),
    ] {
        assert_eq!(relation(&bounded, &parse(wkt))[i], b'0');
    }
    let run = |input, op| {
        let mut work = GridWork::new("unaltered signed rings with holes", 1_000_000);
        GeographicGrid {
            size: (2.5, 5.),
            origin: (0., 0.),
            context: &context,
            work: &mut work,
        }
        .aggregate(&rows(input, &[]), op)
        .unwrap()
    };
    let mixed = Shape::geometry_collection(vec![bounded, line.clone()]).unwrap();
    let expected = parse("MULTIPOINT((175 0),(-180 -5),(0 20))");
    let hit = ready(run(
        vec![mixed.clone(), marks.clone()],
        OverlayOp::Intersection,
    ));
    assert!(!hit.any_point(|p| !expected.any_point(|q| p.x == q.x && p.y == q.y)));
    assert!(!expected.any_point(|p| !hit.any_point(|q| p.x == q.x && p.y == q.y)));
    let union = ready(run(vec![mixed], OverlayOp::Union));
    assert_eq!(relation(&union, &parse("POINT(180 0)"))[6], b'0');
    assert_eq!(relation(&union, &parse("POINT(175 0)"))[0], b'0');
    let measured = ready(run(
        vec![union.clone(), parse("POINT(0 20)")],
        OverlayOp::Intersection,
    ));
    assert_eq!(measured, parse("POINT ZM(0 20 70 20)"));
    assert!(
        ready(run(
            vec![union, parse("POINT(180 0)")],
            OverlayOp::Intersection
        ))
        .is_empty()
    );
    let complement = polygon(SurfaceSide::Right, "POLYGON((-5 -5,5 -5,5 5,-5 5,-5 -5))");
    assert!(valid(&complement));
    let excluded = parse("POINT(0 0)");
    let elsewhere = parse("POINT(30 0)");
    assert_eq!(relation(&complement, &excluded)[6], b'0');
    assert_eq!(relation(&complement, &elsewhere)[0], b'0');
    let complement = Shape::geometry_collection(vec![complement, line.clone()]).unwrap();
    let probes = parse("MULTIPOINT((0 0),(30 0),(180 0))");
    for input in [
        complement.clone(),
        ready(run(vec![complement], OverlayOp::Union)),
    ] {
        assert_eq!(
            ready(run(vec![input, probes.clone()], OverlayOp::Intersection)),
            elsewhere
        );
    }
    let mixed =
        Shape::geometry_collection(vec![polygon(SurfaceSide::Right, cut_hole), line]).unwrap();
    let ordinary =
        topology::spherical_overlay(&[&mixed, &marks], OverlayOp::Intersection, false, &context)
            .unwrap();
    assert_eq!(relation(&ordinary, &parse("POINT(0 20)"))[0], b'0');
    assert!(matches!(
        run(vec![mixed, marks], OverlayOp::Intersection),
        GridOutcome::Unresolved(_)
    ));
    let antipodal = parse("LINESTRING(0 0,180 0)");
    assert!(matches!(
        topology::spherical_overlay(&[&antipodal], OverlayOp::Union, false, &context)
            .unwrap_err()
            .kind(),
        crate::error::ErrorKind::Geometry(GeometryErrorKind::AntipodalSphericalEdge)
    ));

    let pin = parse("POINT(0 0)");
    let batch = rows(vec![pin.clone(), antipodal], &[]);
    let mut work = GridWork::new("spherical terminal batch", 1_000_000);
    let mut grid = GeographicGrid {
        size: (2.5, 5.),
        origin: (0., 0.),
        context: &context,
        work: &mut work,
    };
    let binary = grid
        .binary(
            Column::Scalar((&pin).into()),
            Column::Array(&batch),
            OverlayOp::Union,
        )
        .unwrap_err();
    assert!(
        matches!(binary, BatchError::Row { row: 1, error } if matches!(error.kind(), crate::error::ErrorKind::Geometry(GeometryErrorKind::AntipodalSphericalEdge)))
    );
    let grouped = grid.grouped(&batch, &[7, 3]).unwrap_err();
    assert!(
        matches!(grouped, BatchError::Row { row: 1, error } if matches!(error.kind(), crate::error::ErrorKind::Geometry(GeometryErrorKind::AntipodalSphericalEdge)))
    );
}

#[test]
fn spherical_grid_transports_moved_grad_rim_ports_without_noding_the_cut() {
    use crate::geographic::{AngularFactor, GeographicAxisOrientation, GeographicFrame};
    use crate::geometry::types::{SurfaceRing, SurfaceSide};
    use crate::geometry::{Polygon, TopologyDomain};
    let grad = AngularFactor::try_new("grad", std::f64::consts::PI / 200.).unwrap();
    let frame = GeographicFrame::try_new_with_orientation(
        grad,
        grad,
        0.27,
        GeographicAxisOrientation::from_axis_directions(false, false),
    )
    .unwrap();
    let sphere = geographiclib_rs::Geodesic::new(6_371_000., 0.);
    let metric = crate::crs::EllipsoidMetric::for_geodesic_at_frame(&sphere, 0, frame);
    let access = || Ok(&metric);
    let context = SourceArcContext::new(TopologyDomain::Spherical(frame), Some(&access));
    let surface = |wkt, side| {
        let Shape::Polygon(raw) = parse(wkt) else {
            unreachable!()
        };
        Shape::Polygon(Polygon::surface(
            SurfaceRing::new(raw.shell().unwrap().clone(), side),
            vec![],
        ))
    };
    let inside = parse("POINT(200 0)");
    let outside = parse("POINT(0 0)");
    let relate = |a: &Shape, b: &Shape| topology::spherical_relate(a, b, frame).unwrap();
    let draw = "POLYGON((190 -10,-200 -10,-190 -10,-190 10,200 10,190 10,190 -10))";
    for (raw, side, output_side) in [
        (
            "POLYGON ZM((188.5 -11 10 7,200 -11 30 7,-188.5 -11 40 7,-188.5 11 50 7,-200 11 60 7,188.5 11 70 7,188.5 -11 10 7))",
            SurfaceSide::Left,
            SurfaceSide::Left,
        ),
        (
            "POLYGON ZM((188.5 -11 10 7,188.5 11 70 7,200 11 60 7,-188.5 11 50 7,-188.5 -11 40 7,-200 -11 30 7,188.5 -11 10 7))",
            SurfaceSide::Right,
            SurfaceSide::Left,
        ),
        (
            "POLYGON ZM((188.5 -11 10 7,200 -11 30 7,-188.5 -11 40 7,-188.5 11 50 7,-200 11 60 7,188.5 11 70 7,188.5 -11 10 7))",
            SurfaceSide::Right,
            SurfaceSide::Right,
        ),
    ] {
        let original = surface(raw, side);
        let mut work = GridWork::new("authored grad rim ports", 1_000_000);
        let result = GeographicGrid {
            size: (5., 5.),
            origin: (0., 0.),
            context: &context,
            work: &mut work,
        }
        .aggregate(&rows(vec![original.clone()], &[]), OverlayOp::Union)
        .unwrap();
        let GridOutcome::Ready(drawn) = result else {
            panic!("{result:?}");
        };
        assert!(relate(&drawn, &surface(draw, output_side)).is_equal_topo());
        for probe in [&inside, &outside] {
            assert_eq!(relate(&original, probe).0[0], relate(&drawn, probe).0[0]);
        }
        assert!(!drawn.any_point(|p| p.x.abs() == 200. && p.y == 0.));
        for x in [-200., 200.] {
            let seam = parse(&format!("POINT({x} -10)"));
            let read = topology::spherical_overlay(
                &[&drawn, &seam],
                OverlayOp::Intersection,
                false,
                &context,
            )
            .unwrap();
            let Shape::Point(p) = read else {
                panic!("{read:?}");
            };
            assert_eq!((p.z(), p.m()), (Some(30.), Some(7.)));
        }
    }
}

#[test]
fn spherical_grid_reuses_aligned_authored_seam_rings_with_their_selected_side() {
    use crate::geometry::types::{SurfaceRing, SurfaceSide};
    use crate::geometry::{Polygon, TopologyDomain};
    let frame = crate::geographic::GeographicFrame::crs84();
    let context =
        SourceArcContext::<crate::crs::GeodesicMetric>::new(TopologyDomain::Spherical(frame), None);
    let surface = |wkt, side| {
        let Shape::Polygon(raw) = parse(wkt) else {
            unreachable!()
        };
        Shape::Polygon(Polygon::surface(
            SurfaceRing::new(raw.shell().unwrap().clone(), side),
            vec![],
        ))
    };
    let wkt = "POLYGON((170 -10,180 -10,-170 -10,-170 10,-180 10,170 10,170 -10))";
    let bounded = surface(wkt, SurfaceSide::Left);
    let inside = parse("POINT(180 0)");
    let outside = parse("POINT(0 0)");
    let boundary = parse("POINT(-180 -10)");
    let relation = |a: &Shape, b: &Shape| topology::spherical_relate(a, b, frame).unwrap().0;
    assert!(
        topology::spherical_validity(&bounded, frame)
            .unwrap()
            .is_none()
    );
    assert_eq!(relation(&bounded, &inside)[0], b'0');
    assert_eq!(relation(&bounded, &outside)[6], b'0');
    assert_eq!(relation(&bounded, &boundary)[3], b'0');
    let run = |input, op| {
        let mut work = GridWork::new("aligned authored seam rings", 1_000_000);
        GeographicGrid {
            size: (5., 5.),
            origin: (0., 0.),
            context: &context,
            work: &mut work,
        }
        .aggregate(&rows(input, &[]), op)
        .unwrap()
    };
    let complement = surface(wkt, SurfaceSide::Right);
    assert_eq!(relation(&complement, &inside)[6], b'0');
    assert_eq!(relation(&complement, &outside)[0], b'0');
    assert_eq!(relation(&complement, &boundary)[3], b'0');
    let reversed = surface(
        "POLYGON((170 -10,170 10,180 10,-170 10,-170 -10,-180 -10,170 -10))",
        SurfaceSide::Right,
    );
    let line = parse("LINESTRING(0 20,10 20)");
    let marks = parse("MULTIPOINT((180 0),(0 0),(-180 -10))");
    let bounded_marks = parse("MULTIPOINT((-180 0),(-180 -10))");
    let complementary_marks = parse("MULTIPOINT((0 0),(-180 -10))");
    for (area, expected) in [
        (&bounded, &bounded_marks),
        (&reversed, &bounded_marks),
        (&complement, &complementary_marks),
    ] {
        let mixed = Shape::geometry_collection(vec![area.clone(), line.clone()]).unwrap();
        let selected = ready(run(
            vec![marks.clone(), mixed.clone()],
            OverlayOp::Intersection,
        ));
        assert_eq!(selected.normalize().unwrap(), expected.normalize().unwrap());
        let published = ready(run(vec![mixed], OverlayOp::Union));
        assert_eq!(relation(&published, &inside)[0], relation(area, &inside)[0]);
        assert_eq!(
            relation(&published, &outside)[0],
            relation(area, &outside)[0]
        );
        let reread = ready(run(vec![published, marks.clone()], OverlayOp::Intersection));
        assert_eq!(reread.normalize().unwrap(), expected.normalize().unwrap());
    }
    let near = parse("POINT(179.9 -10.1)");
    assert_eq!(relation(&bounded, &near)[6], b'0');
    assert!(matches!(
        run(vec![bounded, line, near], OverlayOp::Intersection),
        GridOutcome::Unresolved(_)
    ));
}

#[test]
fn spherical_grid_selects_one_original_physical_seam_crossing() {
    use crate::geometry::types::{SurfaceRing, SurfaceSide};
    use crate::geometry::{Polygon, TopologyDomain};
    let frame = crate::geographic::GeographicFrame::crs84();
    let sphere = geographiclib_rs::Geodesic::new(6_371_000., 0.);
    let metric = crate::crs::EllipsoidMetric::for_geodesic_at_frame(&sphere, 0, frame);
    let access = || Ok(&metric);
    let context = SourceArcContext::new(TopologyDomain::Spherical(frame), Some(&access));
    let Shape::Polygon(raw) =
        parse("POLYGON ZM((0 -20 900 99,10 -20 900 99,0 -10 900 99,0 -20 900 99))")
    else {
        unreachable!()
    };
    let area = Shape::Polygon(Polygon::surface(
        SurfaceRing::new(raw.shell().unwrap().clone(), SurfaceSide::Left),
        vec![],
    ));
    let a = parse("LINESTRING ZM(170 -10 0 20,-170 10 100 20)");
    let b = parse("LINESTRING ZM(176 8 30 20,-176 -8 110 20)");
    let opposite = parse("POINT(180 0)");
    let near = parse("POINT ZM(179.9 0.1 900 99)");
    let relate = |a: &Shape, b: &Shape| topology::spherical_relate(a, b, frame).unwrap().0;
    assert_eq!(relate(&a, &b)[0], b'0');
    for line in [&a, &b] {
        assert_eq!(relate(line, &opposite)[0], b'0');
        assert_eq!(relate(line, &near)[0], b'F');
        assert_eq!(relate(line, &area)[0], b'F');
    }
    let other = Shape::geometry_collection(vec![b, area.clone()]).unwrap();
    let run = |input, op| {
        let mut work = GridWork::new("mixed physical seam crossing", 1_000_000);
        GeographicGrid {
            size: (2., 2.),
            origin: (0., 0.),
            context: &context,
            work: &mut work,
        }
        .aggregate(&rows(input, &[]), op)
        .unwrap()
    };
    // Both original arcs are symmetric about the seam. Their midpoint
    // Z votes are 50 and 70; constant M supplies provable agreement.
    let reversed = parse("LINESTRING ZM(-170 10 100 20,170 -10 0 20)");
    for operands in [vec![a.clone(), other.clone()], vec![
        other.clone(),
        reversed,
    ]] {
        let hit = ready(run(operands.clone(), OverlayOp::Intersection));
        let Shape::Point(point) = &hit else {
            panic!("expected one physical seam point: {hit:?}");
        };
        assert_eq!((point.x, point.y, point.m()), (-180., 0., Some(20.)));
        assert!((point.z().unwrap() - 60.).abs() < 1e-10, "{point:?}");
        let union = ready(run(operands, OverlayOp::Union));
        assert_eq!(relate(&union, &opposite)[0], b'0');
        for spelling in [opposite.clone(), parse("POINT(-180 0)")] {
            let reused = ready(run(vec![union.clone(), spelling], OverlayOp::Intersection));
            let Shape::Point(p) = reused else {
                panic!("missing stored seam port: {reused:?}");
            };
            assert_eq!((p.x, p.y, p.m()), (-180., 0., Some(20.)));
            assert!((p.z().unwrap() - 60.).abs() < 1e-10, "{p:?}");
        }
        assert!(matches!(
            run(vec![union, near.clone()], OverlayOp::Intersection),
            GridOutcome::Unresolved(_)
        ));
        assert_eq!(
            ready(run(
                vec![hit.clone(), opposite.clone()],
                OverlayOp::Intersection
            )),
            hit
        );
    }
    let stored = parse("LINESTRING ZM(176 8 30 20,180 0 70 20)");
    let authored = parse("POINT ZM(-180 0 100 20)");
    assert_eq!(relate(&stored, &authored)[3], b'0');
    let row = Shape::geometry_collection(vec![stored, area]).unwrap();
    assert_eq!(
        ready(run(vec![row, authored], OverlayOp::Intersection)),
        parse("POINT ZM(-180 0 85 20)")
    );
    assert!(matches!(
        run(vec![a, other, near], OverlayOp::Union),
        GridOutcome::Unresolved(_)
    ));
}

#[test]
fn spherical_grid_selects_real_wrapped_crossings_on_both_signed_sides() {
    use crate::geometry::types::{SurfaceRing, SurfaceSide};
    use crate::geometry::{Polygon, TopologyDomain};
    let frame = crate::geographic::GeographicFrame::crs84();
    let sphere = geographiclib_rs::Geodesic::new(6_371_000., 0.);
    let metric = crate::crs::EllipsoidMetric::for_geodesic_at_frame(&sphere, 0, frame);
    let access = || Ok(&metric);
    let context = SourceArcContext::new(TopologyDomain::Spherical(frame), Some(&access));
    let Shape::Polygon(raw) = parse("POLYGON((0 -20,10 -20,0 -10,0 -20))") else {
        unreachable!()
    };
    let area = Shape::Polygon(Polygon::surface(
        SurfaceRing::new(raw.shell().unwrap().clone(), SurfaceSide::Left),
        vec![],
    ));
    let west = parse("LINESTRING ZM(175 10 40 7,175 30 40 7)");
    let east = parse("LINESTRING ZM(-175 10 60 7,-175 30 60 7)");
    let bow = parse("LINESTRING ZM(170 20 0 7,-170 20 100 7)");
    let relate = |a: &Shape, b: &Shape| topology::spherical_relate(a, b, frame).unwrap().0;
    assert_eq!(relate(&bow, &west)[0], b'0');
    assert_eq!(relate(&bow, &east)[0], b'0');
    assert_eq!(relate(&bow, &area)[0], b'F');
    let other = Shape::geometry_collection(vec![west, east, area]).unwrap();
    let run = |input, op| {
        let mut work = GridWork::new("wrapped transverse rows", 1_000_000);
        GeographicGrid {
            size: (5., 10.),
            origin: (0., 0.),
            context: &context,
            work: &mut work,
        }
        .aggregate(&rows(input, &[]), op)
        .unwrap()
    };
    // Independent great-circle calculation: the symmetric bow is
    // y(lon) = atan(tan(20°) cos(lon-180°)/cos(10°)).
    let direction = |longitude: f64, latitude: f64| {
        let (s, c) = latitude.to_radians().sin_cos();
        let (x, y) = longitude.to_radians().sin_cos();
        [c * y, c * x, s]
    };
    let angle =
        |a: [f64; 3], b: [f64; 3]| a.into_iter().zip(b).map(|(a, b)| a * b).sum::<f64>().acos();
    let start = direction(170., 20.);
    let end = direction(-170., 20.);
    let duration = angle(start, end);
    let crossing_latitude = (20_f64.to_radians().tan() * 5_f64.to_radians().cos()
        / 10_f64.to_radians().cos())
    .atan()
    .to_degrees();
    assert!((20. ..25.).contains(&crossing_latitude));
    let expect = [175., -175.].map(|x| {
        let line_value = if x > 0. { 40. } else { 60. };
        (
            x,
            f64::midpoint(
                line_value,
                100. * angle(start, direction(x, crossing_latitude)) / duration,
            ),
        )
    });
    let reverse = parse("LINESTRING ZM(-170 20 100 7,170 20 0 7)");
    let readback = parse("MULTIPOINT((175 20),(-175 20))");
    for operands in [vec![bow, other.clone()], vec![other, reverse]] {
        let hit = ready(run(operands.clone(), OverlayOp::Intersection));
        let Shape::MultiPoint(points) = &hit else {
            panic!("missing signed crossings: {hit:?}");
        };
        assert_eq!(points.len(), 2);
        for (x, z) in expect {
            assert!(hit.any_point(|p| p.x == x
                && p.y == 20.
                && p.m() == Some(7.)
                && (p.z().unwrap() - z).abs() < 1e-8));
        }
        let union = ready(run(operands, OverlayOp::Union));
        assert!(!union.any_point(|p| p.x.abs() == 180.));
        let reread = ready(run(vec![union, readback.clone()], OverlayOp::Intersection));
        assert_eq!(reread.normalize().unwrap(), hit.normalize().unwrap());
    }
}

#[test]
fn spherical_grid_reuses_the_boundary_of_a_moved_transverse_overlay() {
    const LIMIT: u64 = 1_000_000;
    use crate::geometry::types::{SurfaceRing, SurfaceSide};
    use crate::geometry::{Coordinates as _, Polygon, TopologyDomain};
    let frame = crate::geographic::GeographicFrame::crs84();
    let context =
        SourceArcContext::<crate::crs::GeodesicMetric>::new(TopologyDomain::Spherical(frame), None);
    let directed = |wkt: &str, side| {
        let Shape::Polygon(p) = parse(wkt) else {
            unreachable!()
        };
        Shape::Polygon(Polygon::surface(
            SurfaceRing::new(p.shell().unwrap().clone(), side),
            vec![],
        ))
    };
    let a = directed("POLYGON((0 0,20 0,0 20.25,0 0))", SurfaceSide::Left);
    let reverse_a = directed("POLYGON((0 0,0 20.25,20 0,0 0))", SurfaceSide::Right);
    let b = directed("POLYGON((4.3 -3,8 -3,8 3,5.3 3,4.3 -3))", SurfaceSide::Left);
    let reverse_b = directed(
        "POLYGON((4.3 -3,5.3 3,8 3,8 -3,4.3 -3))",
        SurfaceSide::Right,
    );
    let run = |shapes, op, limit| {
        let mut work = GridWork::new("spherical moved transverse contacts", limit);
        GeographicGrid {
            size: (1., 1.),
            origin: (0., 0.),
            context: &context,
            work: &mut work,
        }
        .aggregate(&rows(shapes, &[]), op)
    };
    let location = |shape: &Shape, probe: &str| {
        let m = topology::spherical_relate(shape, &parse(probe), frame)
            .unwrap()
            .0;
        [m[0], m[3], m[6]]
    };
    let probes = parse("MULTIPOINT((2 2),(6 1),(6 -1),(5 0),(8 0),(25 5))");
    let [inside, on, out] = [*b"0FF", *b"F0F", *b"FF0"];
    for (probe, first, second) in [
        ("POINT(2 2)", inside, out),
        ("POINT(6 1)", inside, inside),
        ("POINT(6 -1)", out, inside),
        ("POINT(5 0)", on, inside),
        ("POINT(8 0)", on, on),
        ("POINT(25 5)", out, out),
    ] {
        assert_eq!(location(&a, probe), first);
        assert_eq!(location(&b, probe), second);
    }
    // The newly selected literal is on neither the original carrier
    // nor the straight chord of its snapped endpoints.
    for carrier in ["LINESTRING(4.3 -3,5.3 3)", "LINESTRING(4 -3,5 3)"] {
        assert_eq!(location(&parse(carrier), "POINT(5 0)"), out);
    }
    let [u, i, d] = [
        OverlayOp::Union,
        OverlayOp::Intersection,
        OverlayOp::Difference,
    ];
    for (op, expected) in [
        (u, "MULTIPOINT((2 2),(6 1),(6 -1),(5 0),(8 0))"),
        (i, "MULTIPOINT((6 1),(5 0),(8 0))"),
        (d, "MULTIPOINT((2 2),(5 0),(8 0))"),
    ] {
        for operands in [
            vec![a.clone(), b.clone()],
            if op == d {
                vec![reverse_a.clone(), reverse_b.clone()]
            } else {
                vec![reverse_b.clone(), reverse_a.clone()]
            },
        ] {
            let result = ready(run(operands, op, LIMIT).unwrap());
            assert!(
                matches!(&result,Shape::Polygon(p) if p.shell().unwrap().coords().coord_count()>4)
            );
            assert_eq!(location(&result, "POINT(0 20.125)"), out);
            assert_eq!(location(&result, "POINT(5 0)"), on);
            let reuse = ready(run(vec![result, probes.clone()], i, LIMIT).unwrap());
            assert_eq!(
                reuse.normalize().unwrap(),
                parse(expected).normalize().unwrap()
            );
        }
    }
    // A detached ring lives in the overlap face. A real point in the
    // same row lives in that face but outside the ring; it must survive
    // Intersection independently. Neither input changes row identity.
    let island = directed("POLYGON((6 1,7 1,7 2,6 1))", SurfaceSide::Left);
    let mixed =
        Shape::geometry_collection(vec![island.clone(), parse("MULTIPOINT((6.1 2.1),(8 0))")])
            .unwrap();
    for shape in [&a, &b] {
        assert_eq!(location(shape, "POINT(6.1 2.1)"), inside);
        assert_eq!(location(shape, "POINT(6 2)"), inside);
    }
    assert_eq!(location(&island, "POINT(6 2)"), out);
    for (op, expected) in [
        (u, "MULTIPOINT((2 2),(6 2),(7 1),(6 -1),(8 0))"),
        (i, "MULTIPOINT((6 2),(7 1),(8 0))"),
    ] {
        let selected = ready(run(vec![a.clone(), b.clone(), mixed.clone()], op, LIMIT).unwrap());
        let reuse = ready(
            run(
                vec![
                    selected,
                    parse("MULTIPOINT((2 2),(6 2),(7 1),(6 -1),(25 5),(8 0))"),
                ],
                i,
                LIMIT,
            )
            .unwrap(),
        );
        assert_eq!(
            reuse.normalize().unwrap(),
            parse(expected).normalize().unwrap()
        );
    }
    // Originally inside B and outside A. Its literal is outside both,
    // without touching any routed boundary or any other station.
    let detached = "POINT(4.49 -2.1)";
    assert_eq!(location(&b, detached), inside);
    let drawn_b = directed("POLYGON((4 -3,8 -3,8 3,5 3,5 0,4 -3))", SurfaceSide::Left);
    assert_eq!(location(&drawn_b, "POINT(4 -2)"), out);
    assert_eq!(location(&a, detached), out);
    // Every original B edge is the short minor arc of rays in the
    // longitude wedge [4.3,8], within four degrees of the equator:
    // positive endpoint combinations preserve that wedge and have
    // |tan(latitude)| <= tan(3 degrees)/cos(2 degrees). Their eligible
    // literals thus have x in [4,8] and |y| <= 3. The same positive-cone
    // argument bounds every legal drawn link, not only its waypoints.
    // The connected western open side stays in B's unselected background
    // (the original B chooses the bounded, not complementary, side).
    // Hence (4,-2) cannot stay interior, regardless of legal refinements.
    // Contact is nevertheless optional: the original arc visits the
    // interior of (4,-2)'s cell at one sixth of its source arc length.
    let unit = |x: f64, y: f64| {
        let (sx, cx) = x.to_radians().sin_cos();
        let (sy, cy) = y.to_radians().sin_cos();
        [cy * cx, cy * sx, sy]
    };
    let [aa, bb] = [unit(4.3, -3.), unit(5.3, 3.)];
    let angle = aa
        .into_iter()
        .zip(bb)
        .map(|(x, y)| x * y)
        .sum::<f64>()
        .acos();
    let [x, y, z] =
        std::array::from_fn(|k| aa[k] * (angle * 5. / 6.).sin() + bb[k] * (angle / 6.).sin());
    assert!((3.5..4.5).contains(&y.atan2(x).to_degrees()));
    assert!((-2.5..-1.5).contains(&z.atan2(x.hypot(y)).to_degrees()));
    let optional = directed(
        "POLYGON((4 -3,8 -3,8 3,5 3,5 0,4 -2,4 -3))",
        SurfaceSide::Left,
    );
    assert!(
        topology::spherical_validity(&optional, frame)
            .unwrap()
            .is_none()
    );
    assert_eq!(location(&optional, "POINT(4 -2)"), on);
    assert_eq!(location(&optional, "POINT(4 0)"), out);
    assert_eq!(location(&optional, "POINT(5 0)"), on);
    let drawn_a = directed("POLYGON((0 0,5 0,8 0,20 0,0 20,0 0))", SurfaceSide::Left);
    let expected_union = directed(
        "POLYGON((0 0,5 0,4 -2,4 -3,8 -3,8 0,20 0,0 20,0 0))",
        SurfaceSide::Left,
    );
    let expected_overlap = directed("POLYGON((5 0,8 0,8 3,5 3,5 0))", SurfaceSide::Left);
    let ordinary =
        |shapes: &[&Shape], op| topology::spherical_overlay(shapes, op, false, &context).unwrap();
    let relate = |a: &Shape, b: &Shape| topology::spherical_relate(a, b, frame).unwrap();
    assert_eq!(relate(&a, &b).0, relate(&drawn_a, &optional).0);
    let stored = parse("POINT(4 -2)");
    assert_eq!(location(&drawn_a, "POINT(4 -2)"), out);
    assert!(
        relate(
            &ordinary(&[&drawn_a, &optional, &stored], u),
            &expected_union
        )
        .is_equal_topo()
    );
    assert!(relate(&ordinary(&[&drawn_a, &optional], i), &expected_overlap).is_equal_topo());
    assert!(relate(&ordinary(&[&optional, &stored], i), &stored).is_equal_topo());
    assert!(ordinary(&[&drawn_a, &optional, &stored], i).is_empty());
    assert!(relate(&ordinary(&[&b, &parse(detached)], i), &parse(detached)).is_equal_topo());
    assert!(ordinary(&[&a, &b, &parse(detached)], i).is_empty());
    // A constructive example, not a selection rule: if this one-sixth
    // source witness is retained, a Z0-to-Z60 edge votes Z10, once.
    let measured = directed(
        "POLYGON ZM((4 -3 0 7,8 -3 0 7,8 3 0 7,5 3 60 7,5 0 30 7,4 -2 10 7,4 -3 0 7))",
        SurfaceSide::Left,
    );
    let measured_root = parse("POINT ZM(4 -2 20 7)");
    assert_eq!(
        ordinary(&[&measured, &measured_root], i),
        parse("POINT ZM(4 -2 15 7)")
    );
    let sphere = geographiclib_rs::Geodesic::new(6_371_000., 0.);
    let metric = crate::crs::EllipsoidMetric::for_geodesic_at_frame(&sphere, 0, frame);
    let access = || Ok(&metric);
    let measured_context = SourceArcContext::new(TopologyDomain::Spherical(frame), Some(&access));
    let measured_a = directed(
        "POLYGON ZM((0 0 0 7,20 0 0 7,0 20.25 0 7,0 0 0 7))",
        SurfaceSide::Left,
    );
    let point = parse("POINT ZM(4.49 -2.1 20 7)");
    let measured_run = |inputs, op| {
        let mut work = GridWork::new("transverse closure membership", LIMIT);
        ready(
            GeographicGrid {
                size: (1., 1.),
                origin: (0., 0.),
                context: &measured_context,
                work: &mut work,
            }
            .aggregate(&rows(inputs, &[]), op)
            .unwrap(),
        )
    };
    let mut clock_z: Option<f64> = None;
    for (reverse, shape) in [
        (
            false,
            directed(
                "POLYGON ZM((4.3 -3 0 7,8 -3 0 7,8 3 0 7,5.3 3 60 7,4.3 -3 0 7))",
                SurfaceSide::Left,
            ),
        ),
        (
            true,
            directed(
                "POLYGON ZM((4.3 -3 0 7,5.3 3 60 7,8 3 0 7,8 -3 0 7,4.3 -3 0 7))",
                SurfaceSide::Right,
            ),
        ),
    ] {
        let mut bp = vec![shape.clone(), point.clone()];
        let mut all = vec![measured_a.clone(), shape, point.clone()];
        if reverse {
            bp.reverse();
            all.reverse();
        }
        let hits = measured_run(bp.clone(), i);
        let Shape::Point(sample) = hits else {
            panic!("{hits:?}");
        };
        assert_eq!([sample.x, sample.y], [4., -2.]);
        assert_eq!(sample.m(), Some(7.));
        let z = sample.z().unwrap();
        if let Some(prior) = clock_z {
            assert!((prior - z).abs() < 1e-8);
        }
        clock_z = Some(z);
        let t = (2. * z - 20.) / 60.;
        let [x, y, z] =
            std::array::from_fn(|k| aa[k] * (angle * (1. - t)).sin() + bb[k] * (angle * t).sin());
        assert!((3.5..=4.5).contains(&y.atan2(x).to_degrees()));
        assert!((-2.5..=-1.5).contains(&z.atan2(x.hypot(y)).to_degrees()));
        assert_eq!(location(&measured_run(bp, u), "POINT(4 -2)"), on);
        let union = measured_run(all.clone(), u);
        assert!(relate(&union, &expected_union).is_equal_topo());
        assert_eq!(location(&union, "POINT(4 -2)"), on);
        assert!(measured_run(all, i).is_empty());
    }
    assert!(matches!(
        run(vec![a, b], u, 20).unwrap_err().kind(),
        crate::error::ErrorKind::Geometry(GeometryErrorKind::GeographicGridWorkLimit { .. })
    ));
}

#[test]
fn ordinary_overlay_distinguishes_original_and_tangent_apex() {
    use crate::geometry::types::{SurfaceRing, SurfaceSide};
    use crate::geometry::{Polygon, TopologyDomain};
    let frame = crate::geographic::GeographicFrame::crs84();
    let context =
        SourceArcContext::<crate::crs::GeodesicMetric>::new(TopologyDomain::Spherical(frame), None);
    let directed = |wkt: &str, side| {
        let Shape::Polygon(p) = parse(wkt) else {
            unreachable!()
        };
        Shape::Polygon(Polygon::surface(
            SurfaceRing::new(p.shell().unwrap().clone(), side),
            vec![],
        ))
    };
    let a = directed("POLYGON((0 0,20 0,0 20.25,0 0))", SurfaceSide::Left);

    let location = |shape: &Shape, probe: &str| {
        let m = topology::spherical_relate(shape, &parse(probe), frame)
            .unwrap()
            .0;
        [m[0], m[3], m[6]]
    };
    let [u, i, d] = [
        OverlayOp::Union,
        OverlayOp::Intersection,
        OverlayOp::Difference,
    ];
    let [inside, out] = [*b"0FF", *b"FF0"];
    let apex = directed("POLYGON((4 -0.2,7 4,2 4,4 -0.2))", SurfaceSide::Left);
    assert_eq!(location(&apex, "POINT(4 0)"), inside);
    assert_eq!(location(&a, "POINT(4 -0.2)"), out);
    let apex_drawn = directed("POLYGON((4 0,7 4,2 4,4 0))", SurfaceSide::Left);
    let shell_drawn = directed("POLYGON((0 0,4 0,20 0,0 20,0 0))", SurfaceSide::Left);
    let ordinary_union =
        topology::spherical_overlay(&[&shell_drawn, &apex_drawn], u, false, &context).unwrap();
    assert!(
        topology::spherical_relate(&ordinary_union, &shell_drawn, frame)
            .unwrap()
            .is_equal_topo()
    );
    let ordinary_intersection =
        topology::spherical_overlay(&[&shell_drawn, &apex_drawn], i, false, &context).unwrap();
    assert!(
        topology::spherical_relate(&ordinary_intersection, &apex_drawn, frame)
            .unwrap()
            .is_equal_topo()
    );
    let original_fringe = topology::spherical_overlay(&[&apex, &a], d, false, &context).unwrap();
    assert!(matches!(original_fringe, Shape::Polygon(_)));
    assert_eq!(location(&original_fringe, "POINT(4 -0.1)"), inside);
}

#[rstest::rstest]
#[case::union(OverlayOp::Union, false, false)]
#[case::union_reversed(OverlayOp::Union, true, true)]
#[case::intersection(OverlayOp::Intersection, false, true)]
#[case::intersection_reversed(OverlayOp::Intersection, true, false)]
#[case::difference(OverlayOp::Difference, false, true)]
#[case::difference_reversed(OverlayOp::Difference, true, true)]
fn spherical_grid_returns_the_forced_tangent_apex(
    #[case] op: OverlayOp,
    #[case] reverse: bool,
    #[case] swap: bool,
) {
    const LIMIT: u64 = 1_000_000;
    use crate::geometry::types::{SurfaceRing, SurfaceSide};
    use crate::geometry::{Polygon, TopologyDomain};
    let frame = crate::geographic::GeographicFrame::crs84();
    let context =
        SourceArcContext::<crate::crs::GeodesicMetric>::new(TopologyDomain::Spherical(frame), None);
    let directed = |wkt: &str, side| {
        let Shape::Polygon(p) = parse(wkt) else {
            unreachable!()
        };
        Shape::Polygon(Polygon::surface(
            SurfaceRing::new(p.shell().unwrap().clone(), side),
            vec![],
        ))
    };
    let a = directed("POLYGON((0 0,20 0,0 20.25,0 0))", SurfaceSide::Left);
    let reverse_a = directed("POLYGON((0 0,0 20.25,20 0,0 0))", SurfaceSide::Right);
    let run = |shapes, op, limit| {
        let mut work = GridWork::new("spherical moved transverse contacts", limit);
        GeographicGrid {
            size: (1., 1.),
            origin: (0., 0.),
            context: &context,
            work: &mut work,
        }
        .aggregate(&rows(shapes, &[]), op)
    };
    let location = |shape: &Shape, probe: &str| {
        let m = topology::spherical_relate(shape, &parse(probe), frame)
            .unwrap()
            .0;
        [m[0], m[3], m[6]]
    };
    let [u, _, d] = [
        OverlayOp::Union,
        OverlayOp::Intersection,
        OverlayOp::Difference,
    ];
    let [inside, out] = [*b"0FF", *b"FF0"];
    let apex = directed("POLYGON((4 -0.2,7 4,2 4,4 -0.2))", SurfaceSide::Left);
    assert_eq!(location(&apex, "POINT(4 0)"), inside);
    assert_eq!(location(&a, "POINT(4 -0.2)"), out);
    let apex_drawn = directed("POLYGON((4 0,7 4,2 4,4 0))", SurfaceSide::Left);
    let shell_drawn = directed("POLYGON((0 0,4 0,20 0,0 20,0 0))", SurfaceSide::Left);
    let (shell, triangle) = if reverse {
        (
            reverse_a,
            directed("POLYGON((4 -0.2,2 4,7 4,4 -0.2))", SurfaceSide::Right),
        )
    } else {
        (a, apex)
    };
    let pair = if swap {
        vec![triangle, shell]
    } else {
        vec![shell, triangle]
    };
    let result = ready(run(pair, op, LIMIT).unwrap());
    if op == d {
        assert!(result.is_empty());
    } else {
        let expected = if op == u { &shell_drawn } else { &apex_drawn };
        assert!(
            topology::spherical_relate(&result, expected, frame)
                .unwrap()
                .is_equal_topo()
        );
    }
}

#[test]
fn spherical_grid_preserves_a_transverse_apex_with_a_surviving_tip() {
    const LIMIT: u64 = 1_000_000;
    use crate::geometry::types::{SurfaceRing, SurfaceSide};
    use crate::geometry::{Polygon, TopologyDomain};
    let frame = crate::geographic::GeographicFrame::crs84();
    let context =
        SourceArcContext::<crate::crs::GeodesicMetric>::new(TopologyDomain::Spherical(frame), None);
    let directed = |wkt: &str, side| {
        let Shape::Polygon(p) = parse(wkt) else {
            unreachable!()
        };
        Shape::Polygon(Polygon::surface(
            SurfaceRing::new(p.shell().unwrap().clone(), side),
            vec![],
        ))
    };
    let a = directed("POLYGON((0 0,20 0,0 20.25,0 0))", SurfaceSide::Left);
    let run = |shapes, op, limit| {
        let mut work = GridWork::new("spherical moved transverse contacts", limit);
        GeographicGrid {
            size: (1., 1.),
            origin: (0., 0.),
            context: &context,
            work: &mut work,
        }
        .aggregate(&rows(shapes, &[]), op)
    };
    let location = |shape: &Shape, probe: &str| {
        let m = topology::spherical_relate(shape, &parse(probe), frame)
            .unwrap()
            .0;
        [m[0], m[3], m[6]]
    };
    let deeper = directed("POLYGON((4 -1,7 4,2 4,4 -1))", SurfaceSide::Left);
    let retained = ready(run(vec![deeper, a], OverlayOp::Difference, LIMIT).unwrap());
    assert_eq!(location(&retained, "POINT(4 -1)"), *b"F0F");
}

#[test]
fn spherical_grid_composes_independent_original_closure_hosts() {
    use crate::geometry::types::{SurfaceRing, SurfaceSide};
    use crate::geometry::{Polygon, TopologyDomain};
    let frame = crate::geographic::GeographicFrame::crs84();
    let sphere = geographiclib_rs::Geodesic::new(6_371_000., 0.);
    let metric = crate::crs::EllipsoidMetric::for_geodesic_at_frame(&sphere, 0, frame);
    let access = || Ok(&metric);
    let context = SourceArcContext::new(TopologyDomain::Spherical(frame), Some(&access));
    let area = |offset: f64, pinned| {
        let vertices = if pinned {
            vec![
                [4., -3., 0.],
                [8., -3., 0.],
                [8., 3., 0.],
                [5., 3., 60.],
                [4., -2., 10.],
                [4., -3., 0.],
            ]
        } else {
            vec![
                [4.3, -3., 0.],
                [8., -3., 0.],
                [8., 3., 0.],
                [5.3, 3., 60.],
                [4.3, -3., 0.],
            ]
        };
        let text = vertices
            .into_iter()
            .map(|[x, y, z]| format!("{} {y} {z} 7", x + offset))
            .collect::<Vec<_>>()
            .join(",");
        let Shape::Polygon(p) = parse(&format!("POLYGON ZM(({text}))")) else {
            unreachable!()
        };
        Shape::Polygon(Polygon::surface(
            SurfaceRing::new(p.shell().unwrap().clone(), SurfaceSide::Left),
            vec![],
        ))
    };
    let relation = |a: &Shape, b: &Shape| topology::spherical_relate(a, b, frame).unwrap();
    let polys = [area(0., false), area(30., false)];
    let expected = [area(0., true), area(30., true)];
    let roots = [
        parse("POINT ZM(4.49 -2.1 20 7)"),
        parse("POINT ZM(34.49 -2.1 40 7)"),
    ];
    let pins = [parse("POINT(4 -2)"), parse("POINT(34 -2)")];
    for k in 0..2 {
        assert_eq!(relation(&polys[k], &roots[k]).0[0], b'0');
        assert_eq!(relation(&expected[k], &pins[k]).0[3], b'0');
        assert!(!relation(&expected[1 - k], &pins[k]).is_intersects());
    }
    assert!(!relation(&expected[0], &expected[1]).is_intersects());
    let pack = |shapes: &[Shape]| Shape::geometry_collection(shapes.to_vec()).unwrap();
    let run = |shapes, op| {
        let mut work = GridWork::new("independent closure hosts", 1_000_000);
        GeographicGrid {
            size: (1., 1.),
            origin: (0., 0.),
            context: &context,
            work: &mut work,
        }
        .aggregate(&rows(shapes, &[]), op)
        .unwrap()
    };
    let selected = |shapes, op| {
        let result = run(shapes, op);
        let GridOutcome::Ready(shape) = result else {
            panic!("{result:?}");
        };
        shape
    };
    let individual = std::array::from_fn::<_, 2, _>(|k| {
        selected(
            vec![polys[k].clone(), roots[k].clone()],
            OverlayOp::Intersection,
        )
    });
    let expected_hits = pack(&individual);
    for order in [[0, 1], [1, 0]] {
        let mut rows = vec![
            pack(&order.map(|k| polys[k].clone())),
            pack(&order.map(|k| roots[k].clone())),
        ];
        if order[0] == 1 {
            rows.reverse();
        }
        let hits = selected(rows.clone(), OverlayOp::Intersection);
        assert!(relation(&hits, &expected_hits).is_equal_topo());
        for k in 0..2 {
            let read = topology::spherical_overlay(
                &[&hits, &pins[k]],
                OverlayOp::Intersection,
                false,
                &context,
            )
            .unwrap();
            assert_eq!(read, individual[k]);
        }
        assert!(relation(&selected(rows, OverlayOp::Union), &pack(&expected)).is_equal_topo());
    }
}

#[test]
fn spherical_grid_routes_distinct_crossing_occurrences_of_one_line() {
    use crate::geometry::types::{SurfaceRing, SurfaceSide};
    use crate::geometry::{Polygon, TopologyDomain};
    let frame = crate::geographic::GeographicFrame::crs84();
    let sphere = geographiclib_rs::Geodesic::new(6_371_000., 0.);
    let metric = crate::crs::EllipsoidMetric::for_geodesic_at_frame(&sphere, 0, frame);
    let access = || Ok(&metric);
    let context = SourceArcContext::new(TopologyDomain::Spherical(frame), Some(&access));
    let Shape::Polygon(poly) = parse("POLYGON ZM((4.3 -3 10 7,8 -3 10 7,5.3 3 10 7,4.3 -3 10 7))")
    else {
        unreachable!()
    };
    let area = Shape::Polygon(Polygon::surface(
        SurfaceRing::new(poly.shell().unwrap().clone(), SurfaceSide::Left),
        vec![],
    ));
    // The two opposite-latitude arcs intersect the equator at their
    // common longitude midpoint -2.3, strictly inside column -2.
    let xy = |a: &Shape, b: &Shape| topology::spherical_relate(a, b, frame).unwrap();
    let run = |inputs, op| {
        let mut work = GridWork::new("original self-crossing line occurrences", 1_000_000);
        ready(
            GeographicGrid {
                size: (1., 1.),
                origin: (0., 0.),
                context: &context,
                work: &mut work,
            }
            .aggregate(&rows(inputs, &[]), op)
            .unwrap(),
        )
    };
    for raw in [
        "LINESTRING ZM(-3.8 -2 0 7,-0.8 2 40 7,-3.8 2 80 7,-0.8 -2 120 7,0 0 0 7,10 0 100 7)",
        "LINESTRING ZM(10 0 100 7,0 0 0 7,-0.8 -2 120 7,-3.8 2 80 7,-0.8 2 40 7,-3.8 -2 0 7)",
    ] {
        let line = parse(raw);
        let got = run(vec![line.clone(), area.clone()], OverlayOp::Intersection);
        assert!(xy(&got, &parse("LINESTRING(5 0,7 0)")).is_equal_topo());
        let union = run(vec![area.clone(), line], OverlayOp::Union);
        let sample = topology::spherical_overlay(
            &[&union, &parse("POINT(-2 0)")],
            OverlayOp::Intersection,
            false,
            &context,
        )
        .unwrap();
        let Shape::Point(p) = sample else {
            panic!("{sample:?}");
        };
        assert!(
            (p.z().unwrap() - 60.).abs() < 1e-8 && p.m() == Some(7.),
            "{p:?}"
        );
    }
}

#[test]
fn spherical_grid_reuses_a_hole_between_moved_nested_rims() {
    const LIMIT: u64 = 1_000_000;
    use crate::geometry::types::{SurfaceRing, SurfaceSide};
    use crate::geometry::{Polygon, TopologyDomain};
    let frame = crate::geographic::GeographicFrame::crs84();
    let context =
        SourceArcContext::<crate::crs::GeodesicMetric>::new(TopologyDomain::Spherical(frame), None);
    let directed = |wkt: &str, side| {
        let Shape::Polygon(p) = parse(wkt) else {
            unreachable!()
        };
        Shape::Polygon(Polygon::surface(
            SurfaceRing::new(p.shell().unwrap().clone(), side),
            vec![],
        ))
    };
    let ring = "POLYGON((3 3,8.25 3,3 8,3 3))";
    let outer = directed("POLYGON((0 0,20 0,0 20.25,0 0))", SurfaceSide::Left);
    let inner = directed(ring, SurfaceSide::Left);
    let outside_inner = directed(ring, SurfaceSide::Right);
    let run = |shapes, op, limit| {
        let mut work = GridWork::new("nested spherical grid rims", limit);
        GeographicGrid {
            size: (1., 1.),
            origin: (0., 0.),
            context: &context,
            work: &mut work,
        }
        .aggregate(&rows(shapes, &[]), op)
    };
    let [u, i, d] = [
        OverlayOp::Union,
        OverlayOp::Intersection,
        OverlayOp::Difference,
    ];
    let locate = |shape: &Shape, probe: &str| {
        let m = topology::spherical_relate(shape, &parse(probe), frame)
            .unwrap()
            .0;
        [m[0], m[3], m[6]]
    };
    let [inside, boundary, outside] = [*b"0FF", *b"F0F", *b"FF0"];
    let probes = [
        ("POINT(1 1)", inside, outside, inside),
        ("POINT(4 4)", inside, inside, outside),
        ("POINT(3 5)", inside, boundary, boundary),
        ("POINT(8 0)", boundary, outside, boundary),
        ("POINT(20 20)", outside, outside, outside),
    ];
    for (probe, a, b, _) in probes {
        assert_eq!(locate(&outer, probe), a);
        assert_eq!(locate(&inner, probe), b);
    }
    for order in [vec![outer.clone(), inner.clone()], vec![
        inner.clone(),
        outer.clone(),
    ]] {
        let union = ready(run(order.clone(), u, LIMIT).unwrap());
        assert_eq!(locate(&union, "POINT(0 20.125)"), outside);
        let intersection = ready(run(order, i, LIMIT).unwrap());
        for (probe, a, b, _) in probes {
            assert_eq!(locate(&union, probe), a);
            assert_eq!(locate(&intersection, probe), b);
        }
    }
    let difference = ready(run(vec![outer.clone(), inner.clone()], d, LIMIT).unwrap());
    let by_complement = ready(run(vec![outside_inner, outer.clone()], i, LIMIT).unwrap());
    assert_eq!(
        ready(run(vec![inner.clone(), outer.clone()], d, LIMIT).unwrap()),
        parse("POLYGON EMPTY")
    );
    for annulus in [difference, by_complement] {
        assert!(matches!(&annulus, Shape::Polygon(p) if p.rings().len() == 2));
        for (probe, _, _, wanted) in probes {
            assert_eq!(locate(&annulus, probe), wanted);
        }
        let points = parse("MULTIPOINT((1 1),(4 4),(3 5),(8 0),(20 20))");
        let selection = ready(run(vec![annulus, points], i, LIMIT).unwrap());
        assert_eq!(
            selection.normalize().unwrap(),
            parse("MULTIPOINT((1 1),(3 5),(8 0))").normalize().unwrap()
        );
    }
    let carried_to_contact = directed("POLYGON((0.25 3,6 3,0.25 7,0.25 3))", SurfaceSide::Left);
    assert_eq!(locate(&outer, "POINT(0.25 3)"), inside);
    assert_eq!(locate(&outer, "POINT(0 3)"), boundary);
    // Both source meridians force x=0, but only rows 3 through 7
    // coincide. The exterior west rim survives above and below them.
    let outer_drawn = directed("POLYGON((0 0,20 0,0 20,0 7,0 3,0 0))", SurfaceSide::Left);
    let inner_drawn = directed("POLYGON((0 3,6 3,0 7,0 3))", SurfaceSide::Left);
    let notch = directed(
        "POLYGON((0 0,20 0,0 20,0 7,6 3,0 3,0 0))",
        SurfaceSide::Left,
    );
    let ordinary = spherical_overlay(&[&outer_drawn, &inner_drawn], d, false, &context).unwrap();
    assert!(
        spherical_relate(&ordinary, &notch, frame)
            .unwrap()
            .is_equal_topo()
    );
    let reverse_outer = directed("POLYGON((0 0,0 20.25,20 0,0 0))", SurfaceSide::Right);
    let reverse_inner = directed("POLYGON((0.25 3,0.25 7,6 3,0.25 3))", SurfaceSide::Right);
    for (shell, hole) in [
        (outer.clone(), carried_to_contact),
        (reverse_outer, reverse_inner),
    ] {
        let actual = ready(run(vec![shell, hole], d, LIMIT).unwrap());
        assert!(
            spherical_relate(&actual, &notch, frame)
                .unwrap()
                .is_equal_topo()
        );
    }
    let neighbor = directed("POLYGON((0.75 3,6 3,0.75 7,0.75 3))", SurfaceSide::Left);
    let neighbor = ready(run(vec![outer.clone(), neighbor], d, LIMIT).unwrap());
    assert!(matches!(&neighbor, Shape::Polygon(p) if p.rings().len() == 2));
    assert_eq!(locate(&neighbor, "POINT(0 5)"), boundary);
    assert!(matches!(
        run(vec![outer, inner], d, 20).unwrap_err().kind(),
        crate::error::ErrorKind::Geometry(GeometryErrorKind::GeographicGridWorkLimit { .. })
    ));
}

#[test]
fn spherical_grid_reuses_distinct_aligned_rims_without_losing_rows() {
    const LIMIT: u64 = 1_000_000;
    use crate::geometry::types::{SurfaceRing, SurfaceSide};
    use crate::geometry::{Polygon, TopologyDomain};
    let frame = crate::geographic::GeographicFrame::crs84();
    let context =
        SourceArcContext::<crate::crs::GeodesicMetric>::new(TopologyDomain::Spherical(frame), None);
    let surface = |text: &str| {
        let Shape::Polygon(p) = parse(text) else {
            unreachable!()
        };
        Shape::Polygon(Polygon::surface(
            SurfaceRing::new(p.shell().unwrap().clone(), SurfaceSide::Left),
            vec![],
        ))
    };
    let run = |shapes, op, limit| {
        let mut work = GridWork::new("distinct aligned spherical rims", limit);
        GeographicGrid {
            size: (1., 1.),
            origin: (0., 0.),
            context: &context,
            work: &mut work,
        }
        .aggregate(&rows(shapes, &[]), op)
    };
    let [u, i, d] = [
        OverlayOp::Union,
        OverlayOp::Intersection,
        OverlayOp::Difference,
    ];
    // The first member has four actual carriers; Union must preserve it
    // and re-ingress the two-member result, not decompose it into rows.
    let quad = surface("POLYGON((0 0,10 0,10 8,0 8,0 0))");
    let triangle = surface("POLYGON((24 0,34 0,24 8,24 0))");
    let probes = parse("MULTIPOINT((2 2),(26 2),(5 0),(28 0),(17 2))");
    let location = |shape: &Shape, probe: &str| {
        let m = topology::spherical_relate(shape, &parse(probe), frame)
            .unwrap()
            .0;
        [m[0], m[3], m[6]]
    };
    for (x, a, b) in [
        ("POINT(2 2)", *b"0FF", *b"FF0"),
        ("POINT(26 2)", *b"FF0", *b"0FF"),
        ("POINT(5 0)", *b"F0F", *b"FF0"),
        ("POINT(28 0)", *b"FF0", *b"F0F"),
        ("POINT(17 2)", *b"FF0", *b"FF0"),
    ] {
        assert_eq!(location(&quad, x), a);
        assert_eq!(location(&triangle, x), b);
    }
    for (a, b, rest) in [
        (&quad, &triangle, "MULTIPOINT((2 2),(5 0))"),
        (&triangle, &quad, "MULTIPOINT((26 2),(28 0))"),
    ] {
        let original = || vec![a.clone(), b.clone()];
        let union = ready(run(original(), u, LIMIT).unwrap());
        assert!(matches!(&union, Shape::MultiPolygon(parts) if parts.iter().count() == 2));
        assert_eq!(
            ready(run(original(), i, LIMIT).unwrap()),
            parse("POLYGON EMPTY")
        );
        let difference = ready(run(original(), d, LIMIT).unwrap());
        for (shape, expected) in [
            (union, "MULTIPOINT((2 2),(26 2),(5 0),(28 0))"),
            (difference, rest),
        ] {
            let picked = ready(run(vec![shape, probes.clone()], i, LIMIT).unwrap());
            assert_eq!(
                picked.normalize().unwrap(),
                parse(expected).normalize().unwrap()
            );
        }
    }
    let full = Shape::Polygon(Polygon::full());
    let world = ready(run(vec![quad.clone(), triangle.clone(), full], u, LIMIT).unwrap());
    assert!(matches!(world, Shape::Polygon(p) if p.is_full()));
    assert!(matches!(
        run(
            vec![quad.clone(), triangle.clone(), parse("POINT(28 -0.25)")],
            i,
            LIMIT
        )
        .unwrap(),
        GridOutcome::Unresolved(_)
    ));
    assert!(matches!(
        run(vec![quad, triangle], u, 20).unwrap_err().kind(),
        crate::error::ErrorKind::Geometry(GeometryErrorKind::GeographicGridWorkLimit { .. })
    ));
}

#[test]
fn spherical_grid_composes_dead_and_live_members_in_original_rows() {
    use crate::geometry::types::{SurfaceRing, SurfaceSide};
    use crate::geometry::{Polygon, TopologyDomain};
    let frame = crate::geographic::GeographicFrame::crs84();
    let context =
        SourceArcContext::<crate::crs::GeodesicMetric>::new(TopologyDomain::Spherical(frame), None);
    let surface = |text: &str, side| {
        let Shape::Polygon(p) = parse(text) else {
            unreachable!()
        };
        Shape::Polygon(Polygon::surface(
            SurfaceRing::new(p.shell().unwrap().clone(), side),
            vec![],
        ))
    };
    let run = |shapes, size, op| {
        let mut work = GridWork::new("mixed spherical grid polygons", 1_000_000);
        GeographicGrid {
            size,
            origin: (0., 0.),
            context: &context,
            work: &mut work,
        }
        .aggregate(&rows(shapes, &[]), op)
        .unwrap()
    };
    let u = OverlayOp::Union;
    let i = OverlayOp::Intersection;
    let size = (1., 1.);
    let live = surface("POLYGON((0 0,12 0,0 12.25,0 0))", SurfaceSide::Left);
    let dead_rim = "POLYGON((20.1 0.1,20.2 0.1,20.1 0.2,20.1 0.1))";
    let dead = surface(dead_rim, SurfaceSide::Left);
    let full = surface(dead_rim, SurfaceSide::Right);
    let membership = |shape: &Shape, point| {
        let relation = topology::spherical_relate(shape, &parse(point), frame).unwrap();
        [relation.0[0], relation.0[3], relation.0[6]]
    };
    let on = "POINT(6 0)";
    let inner = "POINT(2 2)";
    let former_pin = "POINT(20 0)";
    assert_eq!(membership(&live, on), *b"F0F");
    assert_eq!(membership(&live, inner), *b"0FF");
    assert_eq!(membership(&live, former_pin), *b"FF0");
    assert_eq!(membership(&dead, "POINT(20.12 0.12)"), *b"0FF");
    assert_eq!(membership(&full, "POINT(20.12 0.12)"), *b"FF0");
    let check_live = |result: Shape| {
        for probe in [on, inner, former_pin] {
            assert_eq!(membership(&result, probe), membership(&live, probe));
        }
        assert_eq!(membership(&result, "POINT(0 12.125)"), *b"FF0");
        let selected = ready(run(
            vec![result, parse("MULTIPOINT((2 2),(6 0),(20 0))")],
            size,
            i,
        ));
        assert_eq!(
            selected.normalize().unwrap(),
            parse("MULTIPOINT((2 2),(6 0))").normalize().unwrap()
        );
    };
    for swap in [false, true] {
        let operands = |other: &Shape| {
            if swap {
                vec![other.clone(), live.clone()]
            } else {
                vec![live.clone(), other.clone()]
            }
        };
        check_live(ready(run(operands(&dead), size, u)));
        assert_eq!(ready(run(operands(&dead), size, i)), parse("POLYGON EMPTY"));
        check_live(ready(run(operands(&full), size, i)));
        assert!(matches!(ready(run(operands(&full), size, u)), Shape::Polygon(p) if p.is_full()));
        let mut components = operands(&dead);
        components.push(parse(former_pin));
        let collection = Shape::geometry_collection(components).unwrap();
        let mixed = ready(run(vec![collection], size, u));
        assert!(matches!(&mixed, Shape::GeometryCollection(_)));
        let probes = parse("MULTIPOINT((2 2),(6 0),(20 0),(21 0))");
        let picked = ready(run(vec![mixed, probes], size, i));
        assert_eq!(
            picked.normalize().unwrap(),
            parse("MULTIPOINT((2 2),(6 0),(20 0))").normalize().unwrap()
        );
    }
    let wide = surface("POLYGON((0 0,100 0,0 10,0 0))", SurfaceSide::Left);
    let bowed = surface("POLYGON((-40 30,40 30,0 31,-40 30))", SurfaceSide::Right);
    let expected = ready(run(vec![wide.clone()], (100., 10.), u));
    assert!(!expected.is_empty());
    // The long arc bows north of the third vertex; Right is bounded.
    assert_eq!(membership(&bowed, "POINT(0 80)"), *b"FF0");
    for rows in [vec![wide.clone(), bowed.clone()], vec![bowed, wide]] {
        assert_eq!(
            ready(run(rows, (100., 10.), u)).normalize().unwrap(),
            expected.clone().normalize().unwrap()
        );
    }
}

#[test]
fn spherical_grid_keeps_the_background_of_a_forced_one_site_rim() {
    const LIMIT: u64 = 500_000;
    use crate::geometry::types::{SurfaceRing, SurfaceSide};
    use crate::geometry::{Polygon, TopologyDomain};
    let frame = crate::geographic::GeographicFrame::crs84();
    let context =
        SourceArcContext::<crate::crs::GeodesicMetric>::new(TopologyDomain::Spherical(frame), None);
    let pair = |text: &str| {
        let Shape::Polygon(polygon) = parse(text) else {
            unreachable!()
        };
        [SurfaceSide::Left, SurfaceSide::Right].map(|side| {
            Shape::Polygon(Polygon::surface(
                SurfaceRing::new(polygon.shell().unwrap().clone(), side),
                Vec::new(),
            ))
        })
    };
    let run = |shapes, size, op, limit| {
        let mut work = GridWork::new("spherical rim confinement", limit);
        GeographicGrid {
            size,
            origin: (0., 0.),
            context: &context,
            work: &mut work,
        }
        .aggregate(&rows(shapes, &[]), op)
    };
    let [disk, complement] = pair("POLYGON((0.1 0.1,0.2 0.1,0.1 0.2,0.1 0.1))");
    for (text, column) in [
        ("POINT(0.12 0.12)", 0),
        ("POINT(0.1 0.1)", 3),
        ("POINT(2 -2)", 6),
    ] {
        let point = parse(text);
        let locate = |shape| topology::spherical_relate(shape, &point, frame).unwrap().0;
        assert_eq!(locate(&disk)[column], b'0');
        assert_eq!(locate(&complement)[6 - column], b'0');
    }
    let u = OverlayOp::Union;
    let i = OverlayOp::Intersection;
    let size = (1., 1.);
    let empty = parse("POLYGON EMPTY");
    let gone = ready(run(vec![disk.clone()], size, u, LIMIT).unwrap());
    assert_eq!(gone, empty);
    let world = ready(run(vec![complement.clone()], size, u, LIMIT).unwrap());
    assert!(matches!(&world, Shape::Polygon(polygon) if polygon.is_full()));
    assert_eq!(
        ready(run(vec![disk.clone(), complement.clone()], size, i, LIMIT).unwrap()),
        empty
    );
    // If either owner cannot retire, the same original separator may
    // not be withdrawn unilaterally for its sibling. An authored rim
    // point is not an isolated host and still blocks retirement.
    assert!(matches!(
        run(
            vec![disk.clone(), complement.clone(), parse("POINT(0.1 0.1)")],
            size,
            u,
            LIMIT
        )
        .unwrap(),
        GridOutcome::Unresolved(_)
    ));
    let probes = parse("MULTIPOINT((0 0),(2 -2))");
    for (shape, output) in [
        (disk.clone(), false),
        (complement, true),
        (gone, false),
        (world, true),
    ] {
        let selected = ready(run(vec![shape, probes.clone()], size, i, LIMIT).unwrap());
        if output {
            assert_eq!(
                selected.normalize().unwrap(),
                probes.clone().normalize().unwrap()
            );
        } else {
            assert!(selected.is_empty());
        }
    }
    // Preserve a real point row at the literal, without a fabricated rim
    // point or residual line. The re-ingress probes above distinguish it
    // from a blanket point substitute for the discarded polygon.
    let real = parse("POINT(0 0)");
    assert_eq!(
        ready(run(vec![disk.clone(), real.clone()], size, u, LIMIT).unwrap()),
        real
    );
    assert!(matches!(
        run(vec![disk], size, u, 20).unwrap_err().kind(),
        crate::error::ErrorKind::Geometry(GeometryErrorKind::GeographicGridWorkLimit { .. })
    ));
    let [outside, bounded] = pair("POLYGON((-40 30,40 30,0 31,-40 30))");
    // The long minor arc bows north of the third vertex, reversing
    // the orientation one would infer from the longitude/latitude chord.
    // The excursion cannot add a longitude site, so both sides collapse.
    let probe = parse("POINT(0 80)");
    let membership = |shape| topology::spherical_relate(shape, &probe, frame).unwrap().0[0];
    assert_eq!(membership(&outside), b'0');
    assert_eq!(membership(&bounded), b'F');
    assert_eq!(
        ready(run(vec![bounded], (100., 10.), u, LIMIT).unwrap()),
        empty
    );
    assert!(
        matches!(ready(run(vec![outside], (100., 10.), u, LIMIT).unwrap()), Shape::Polygon(p) if p.is_full())
    );
}

#[test]
fn spherical_grid_rebuilds_a_moved_rim_and_its_complement() {
    const LIMIT: u64 = 1_000_000;
    use crate::geometry::relate::Loc;
    use crate::geometry::types::{SurfaceRing, SurfaceSide};
    use crate::geometry::{Point, Polygon, TopologyDomain};
    let frame = crate::geographic::GeographicFrame::crs84();
    let domain = TopologyDomain::Spherical(frame);
    let context = SourceArcContext::<crate::crs::GeodesicMetric>::new(domain, None);
    let surface = |wkt: &str, side| {
        let Shape::Polygon(polygon) = parse(wkt) else {
            unreachable!()
        };
        Shape::Polygon(Polygon::surface(
            SurfaceRing::new(polygon.shell().unwrap().clone(), side),
            Vec::new(),
        ))
    };
    let run = |shapes, size, op, limit| {
        let mut work = GridWork::new("spherical triangular grid", limit);
        GeographicGrid {
            size,
            origin: (0., 0.),
            context: &context,
            work: &mut work,
        }
        .aggregate(&rows(shapes, &[]), op)
    };
    let locate = |shape: &Shape, (x, y)| {
        let point = Shape::Point(Point::new_raw_xy(x, y));
        let matrix = topology::spherical_relate(shape, &point, frame).unwrap().0;
        [Loc::Interior, Loc::Boundary, Loc::Exterior]
            .into_iter()
            .find(|&loc| matrix[(loc as usize) * 3] == b'0')
            .unwrap()
    };
    let u = OverlayOp::Union;
    let i = OverlayOp::Intersection;
    let size = (1., 1.);
    let empty = parse("POLYGON EMPTY");
    // The equatorial facet has a true mid-edge point both before and
    // after the move of the northern vertex from 12.25 to 12 degrees.
    for (north, aligned) in [(12., true), (12.25, false)] {
        let raw = format!("POLYGON((0 0,12 0,0 {north},0 0))");
        let reversed = format!("POLYGON((0 0,0 {north},12 0,0 0))");
        let disk = surface(&raw, SurfaceSide::Left);
        let other = surface(&reversed, SurfaceSide::Left);
        for (probe, inside, outside) in [
            ((2., 2.), Loc::Interior, Loc::Exterior),
            ((15., 4.), Loc::Exterior, Loc::Interior),
            ((6., 0.), Loc::Boundary, Loc::Boundary),
            ((-6., 0.), Loc::Exterior, Loc::Interior),
        ] {
            assert_eq!(locate(&disk, probe), inside);
            assert_eq!(locate(&other, probe), outside);
        }
        let disk_out = ready(run(vec![disk.clone(), empty.clone()], size, u, LIMIT).unwrap());
        assert_eq!(
            locate(&disk, (0., 12.125)),
            if aligned {
                Loc::Exterior
            } else {
                Loc::Boundary
            }
        );
        assert_eq!(locate(&disk_out, (0., 12.125)), Loc::Exterior);
        assert_eq!(locate(&disk_out, (0., 12.)), Loc::Boundary);
        let full = ready(run(vec![other.clone(), disk.clone()], size, u, LIMIT).unwrap());
        assert!(matches!(&full, Shape::Polygon(polygon) if polygon.is_full()));
        let rim = ready(run(vec![disk.clone(), other.clone()], size, i, LIMIT).unwrap());
        assert!(
            matches!(rim, Shape::LineString(_) | Shape::MultiLineString(_)),
            "expected the true common rim: {rim:?}"
        );
        assert_eq!(locate(&rim, (6., 0.)), Loc::Interior);
        assert_eq!(locate(&rim, (2., 2.)), Loc::Exterior);
        let other_out = ready(run(vec![other, empty.clone()], size, u, LIMIT).unwrap());
        let probes = parse("MULTIPOINT((2 2),(15 4),(6 0),(-6 0))");
        for (shape, expected) in [
            (disk_out, "MULTIPOINT((2 2),(6 0))"),
            (other_out, "MULTIPOINT((15 4),(6 0),(-6 0))"),
            (full, "MULTIPOINT((2 2),(15 4),(6 0),(-6 0))"),
        ] {
            let selected = ready(run(vec![shape, probes.clone()], size, i, LIMIT).unwrap());
            assert_eq!(
                selected.normalize().unwrap(),
                parse(expected).normalize().unwrap()
            );
        }
        let empty_result = ready(run(vec![disk.clone(), empty.clone()], size, i, LIMIT).unwrap());
        assert_eq!(empty_result, empty);
        assert!(matches!(
            run(vec![disk.clone(), parse("POINT(6 -0.25)")], size, i, LIMIT).unwrap(),
            GridOutcome::Unresolved(_)
        ));
        assert!(matches!(
            run(vec![disk], size, u, 16).unwrap_err().kind(),
            crate::error::ErrorKind::Geometry(GeometryErrorKind::GeographicGridWorkLimit { .. })
        ));
    }
    let blocked = surface("POLYGON((0 84,12 84,0 89,0 84))", SurfaceSide::Left);
    // The mandatory authored latitude rounds to 100, independently of
    // any route between pins. This is not a collapsed ring or work limit.
    assert!(matches!(
        run(vec![blocked.clone()], (1., 100.), u, LIMIT).unwrap(),
        GridOutcome::Incompatible(_)
    ));
    let fielded_blocked = surface(
        "POLYGON Z((0 84 2,12 84 3,0 89 4,0 84 2))",
        SurfaceSide::Left,
    );
    let in_domain = surface("POLYGON((0 4,12 4,0 9,0 4))", SurfaceSide::Left);
    let collapsed = parse("LINESTRING(1 0,1.125 0.125)");
    let ordinary = parse("LINESTRING(0 0,8 0,10 5)");
    for line in [ordinary, collapsed.clone()] {
        for blocked in [&blocked, &fielded_blocked] {
            for rows in [vec![blocked.clone(), line.clone()], vec![
                line.clone(),
                blocked.clone(),
            ]] {
                assert!(matches!(
                    run(rows, (1., 100.), u, LIMIT).unwrap(),
                    GridOutcome::Incompatible(_)
                ));
            }
        }
    }
    for rows in [vec![in_domain.clone(), collapsed.clone()], vec![
        collapsed, in_domain,
    ]] {
        let selected = ready(run(rows, (1., 1.), u, LIMIT).unwrap());
        assert!(matches!(selected, Shape::Polygon(_)));
    }
}

/// Common measured spherical grid and disjoint area for the fold workflows.
fn mixed_fold_fixture() -> (Shape, impl Fn(Vec<Shape>, OverlayOp) -> GridOutcome<Shape>) {
    use crate::geometry::types::SurfaceRing;
    use crate::geometry::{Polygon, TopologyDomain};
    let Shape::Polygon(polygon) = parse("POLYGON((0 0,100 0,0 10,0 0))") else {
        unreachable!()
    };
    let area = Shape::Polygon(Polygon::surface(
        SurfaceRing::new(polygon.shell().unwrap().clone(), SurfaceSide::Left),
        Vec::new(),
    ));
    let frame = crate::geographic::GeographicFrame::crs84();
    let sphere = geographiclib_rs::Geodesic::new(6_371_000., 0.);
    (area, move |input, op| {
        let metric = crate::crs::EllipsoidMetric::for_geodesic_at_frame(&sphere, 0, frame);
        let access = || Ok(&metric);
        let context = SourceArcContext::new(TopologyDomain::Spherical(frame), Some(&access));
        let mut work = GridWork::new("mixed measured excursion", 1_000_000);
        GeographicGrid {
            size: (100., 10.),
            origin: (0., 0.),
            context: &context,
            work: &mut work,
        }
        .aggregate(&rows(input, &[]), op)
        .unwrap()
    })
}

/// Exact source or routed support relation in the fold fixture's frame.
fn mixed_fold_relation(a: &Shape, b: &Shape) -> crate::geometry::De9im {
    topology::spherical_relate(a, b, crate::geographic::GeographicFrame::crs84()).unwrap()
}

#[test]
fn spherical_grid_mixed_fold_preserves_excursion_without_false_tip() {
    let (area, run) = mixed_fold_fixture();
    let [u, i] = [OverlayOp::Union, OverlayOp::Intersection];
    let excursion = parse("LINESTRING ZM(-40 30 10 20,40 30 110 20)");
    let reverse = parse("LINESTRING ZM(40 30 110 20,-40 30 10 20)");
    let support = parse("LINESTRING(0 30,0 40)");
    assert!(!mixed_fold_relation(&area, &excursion).is_intersects());
    assert_eq!(mixed_fold_relation(&area, &support).0[0], b'F');
    let crest = (30_f64.to_radians().tan() / 40_f64.to_radians().cos())
        .atan()
        .to_degrees();
    assert!((35. ..45.).contains(&crest));
    for rows in [vec![area.clone(), excursion.clone()], vec![
        reverse,
        area.clone(),
    ]] {
        let combined = ready(run(rows.clone(), u));
        assert!(matches!(&combined, Shape::GeometryCollection(_)));
        assert!(ready(run(rows, i)).is_empty());
        for (y, z) in [(30., 60.), (40., 60.)] {
            let selected = ready(run(
                vec![combined.clone(), parse(&format!("POINT(0 {y})"))],
                i,
            ));
            let Shape::Point(p) = selected else {
                panic!("{selected:?}")
            };
            assert_eq!((p.x, p.y, p.m()), (0., y, Some(20.)));
            assert!((p.z().unwrap() - z).abs() < 1e-8, "{p:?}");
        }
    }
    let false_tip = parse("POINT(0 43)");
    assert!(!mixed_fold_relation(&excursion, &false_tip).is_intersects());
    assert!(matches!(
        run(vec![area, excursion, false_tip], u),
        GridOutcome::Unresolved(_)
    ));
}

#[test]
fn spherical_grid_mixed_fold_preserves_endpoint_excursion_without_false_join() {
    let (area, run) = mixed_fold_fixture();
    let [u, i] = [OverlayOp::Union, OverlayOp::Intersection];
    let forward = parse("LINESTRING ZM(-40 30 10 20,40 30 110 20,125 30 510 20)");
    let reverse = parse("LINESTRING ZM(125 30 510 20,40 30 110 20,-40 30 10 20)");
    let expected_support = parse("LINESTRING(0 40,0 30,100 30)");
    for pair in [vec![area.clone(), forward.clone()], vec![
        reverse,
        area.clone(),
    ]] {
        let combined = ready(run(pair.clone(), u));
        let Shape::GeometryCollection(parts) = &combined else {
            panic!("{combined:?}")
        };
        let mut lines = parts.iter().filter(|p| matches!(p, Shape::LineString(_)));
        let line = lines.next().unwrap_or_else(|| panic!("{combined:?}"));
        assert!(lines.next().is_none(), "{combined:?}");
        assert_eq!(
            mixed_fold_relation(line, &expected_support).0,
            *b"1FFF0FFF2"
        );
        assert!(ready(run(pair, i)).is_empty());
        for (x, y, z) in [(0., 30., 60.), (0., 40., 60.), (100., 30., 510.)] {
            let selected = ready(run(
                vec![combined.clone(), parse(&format!("POINT({x} {y})"))],
                i,
            ));
            let Shape::Point(p) = selected else {
                panic!("{selected:?}")
            };
            assert_eq!((p.x, p.y, p.m()), (x, y, Some(20.)));
            assert!((p.z().unwrap() - z).abs() < 1e-8, "{p:?}");
        }
    }
    let false_join = parse("POINT ZM(0 43 900 20)");
    assert!(!mixed_fold_relation(&forward, &false_join).is_intersects());
    assert!(matches!(
        run(vec![area, forward, false_join], u),
        GridOutcome::Unresolved(_)
    ));
}

#[test]
fn spherical_grid_mixed_fold_preserves_interior_excursion_without_false_branch() {
    let (area, run) = mixed_fold_fixture();
    let [u, i] = [OverlayOp::Union, OverlayOp::Intersection];
    let middle = parse("LINESTRING ZM(-125 30 310 20,-40 30 10 20,40 30 110 20,125 30 510 20)");
    let mid_reverse =
        parse("LINESTRING ZM(125 30 510 20,40 30 110 20,-40 30 10 20,-125 30 310 20)");
    let fork = parse("MULTILINESTRING((-100 30,0 30),(0 30,0 40),(0 30,100 30))");
    assert!(!mixed_fold_relation(&area, &middle).is_intersects());
    for pair in [vec![area.clone(), middle.clone()], vec![
        mid_reverse,
        area.clone(),
    ]] {
        let combined = ready(run(pair.clone(), u));
        let Shape::GeometryCollection(parts) = &combined else {
            panic!("{combined:?}")
        };
        let drawn_line = Shape::geometry_collection(
            parts
                .iter()
                .filter(|p| matches!(p, Shape::LineString(_) | Shape::MultiLineString(_)))
                .cloned()
                .collect(),
        )
        .unwrap();
        assert_eq!(mixed_fold_relation(&drawn_line, &fork).0, *b"1FFF0FFF2");
        assert!(ready(run(pair, i)).is_empty());
        for (x, y, z) in [
            (-100., 30., 310.),
            (0., 30., 60.),
            (0., 40., 60.),
            (100., 30., 510.),
        ] {
            let selected = ready(run(
                vec![combined.clone(), parse(&format!("POINT({x} {y})"))],
                i,
            ));
            let Shape::Point(p) = selected else {
                panic!("{selected:?}")
            };
            assert_eq!((p.x, p.y, p.m()), (x, y, Some(20.)));
            assert!((p.z().unwrap() - z).abs() < 1e-8, "{p:?}");
        }
    }
    let false_branch = parse("POINT ZM(0 43 900 20)");
    assert!(!mixed_fold_relation(&middle, &false_branch).is_intersects());
    assert!(matches!(
        run(vec![area, middle, false_branch], u),
        GridOutcome::Unresolved(_)
    ));
}

#[test]
fn geographic_groups_hold_one_work_account_and_never_return_a_prefix() {
    use crate::geometry::topology::grid_recovery::GridWork;
    use crate::geometry::{SourceArcContext, TopologyDomain};
    let frame = crate::geographic::GeographicFrame::crs84();
    let domain = TopologyDomain::Spherical(frame);
    let model = crate::crs::metric_model(Some("OGC:CRS84")).unwrap();
    let metric = crate::crs::GeodesicMetric::from_model(&model).unwrap();
    let access = || Ok(&metric);
    let context = SourceArcContext::new(domain, Some(&access));
    let point = parse("POINT(0 0)");
    let first = rows(vec![point.clone()], &[]);
    let input = rows(
        vec![
            point.clone(),
            parse("POINT EMPTY"),
            parse("LINESTRING M(-101 1.55 0,68 -1.45 169)"),
            parse("MULTIPOINT((0 90),(45 0))"),
        ],
        &[1],
    );
    let run = |rows: &ArrayRows, keys: &[u32], work: &mut GridWork| {
        GeographicGrid {
            size: (45.0, 1.0),
            origin: (0.0, 0.0),
            context: &context,
            work,
        }
        .grouped(rows, keys)
    };
    let mut first_work = GridWork::new("group grid", 1_000_000);
    assert_eq!(ready(run(&first, &[1], &mut first_work).unwrap()), [(
        1, point
    )]);
    // Fund the first group and the full logical-row scan, but no second group.
    let limit = first_work.spent() + u64::try_from(input.len() - first.len()).unwrap();
    let mut low = GridWork::new("group grid", limit);
    let error = run(&input, &[1, 99, 2, 2], &mut low).unwrap_err();
    assert!(
        matches!(
            &error,
            BatchError::Row { row: 1, error }
                if matches!(error.kind(), crate::error::ErrorKind::Geometry(GeometryErrorKind::GeographicGridWorkLimit { .. }))
        ),
        "{error:?}"
    );
    let mut adequate = GridWork::new("group grid", 1_000_000);
    let output = ready(run(&input, &[1, 99, 2, 2], &mut adequate).unwrap());
    assert_eq!(output.len(), 2);
    assert!(output[1].1.any_point(|p| {
        p.x == 0.0
            && p.y == 0.0
            && p.m()
                .is_some_and(|m| (m - 117.494_429_729_261_28).abs() < 1e-7)
    }));
}

#[test]
fn spherical_grid_requires_an_admissible_point_literal_before_mixed_selection() {
    use crate::geometry::TopologyDomain;
    use crate::geometry::types::SurfaceSide;
    let frame = crate::geographic::GeographicFrame::crs84();
    let sphere = geographiclib_rs::Geodesic::new(6_371_000., 0.);
    let metric = crate::crs::EllipsoidMetric::for_geodesic_at_frame(&sphere, 0, frame);
    let access = || Ok(&metric);
    let context = SourceArcContext::new(TopologyDomain::Spherical(frame), Some(&access));
    let run = |input, size, origin, op, budget| {
        let mut work = GridWork::new("spherical mandatory latitude", budget);
        let result = GeographicGrid {
            size,
            origin,
            context: &context,
            work: &mut work,
        }
        .aggregate(&rows(input, &[]), op);
        (result, work.spent())
    };
    let Shape::Polygon(raw) = parse("POLYGON((-4 -6,4 -6,4 4,-4 4,-4 -6))") else {
        unreachable!()
    };
    let shell = Shape::Polygon(raw.with_surface_sides(vec![SurfaceSide::Left]).unwrap());
    let line = parse("LINESTRING(20 4,30 4)");
    let size = (1., 10.);
    let origin = (0., 4.);
    let allowance = 1_000_000;
    let shifted = |input, op| run(input, size, origin, op, allowance).0.unwrap();
    let valid = parse("POINT(0 84)");
    let union = ready(shifted(
        vec![shell.clone(), valid.clone()],
        OverlayOp::Union,
    ));
    assert!(union.any_point(|p| p.xy() == crate::geometry::XY::new(0., 84.)));
    assert!(ready(shifted(vec![shell.clone(), valid], OverlayOp::Intersection)).is_empty());
    for wkt in ["POINT(0 89.75)", "POINT(155 90)", "POINT(-41 90)"] {
        let point = parse(wkt);
        for input in [vec![point.clone()], vec![point.clone(), line.clone()]] {
            assert!(
                matches!(
                    shifted(input, OverlayOp::Union),
                    GridOutcome::Incompatible(0)
                ),
                "{wkt}"
            );
        }
        for op in [
            OverlayOp::Union,
            OverlayOp::Intersection,
            OverlayOp::Difference,
            OverlayOp::SymmetricDifference,
        ] {
            for input in [
                vec![shell.clone(), point.clone()],
                vec![point.clone(), shell.clone()],
                vec![shell.clone(), line.clone(), point.clone()],
            ] {
                assert!(
                    matches!(shifted(input, op), GridOutcome::Incompatible(0)),
                    "{wkt} {op:?}"
                );
            }
        }
    }
    let bad = parse("POINT(0 89.75)");
    let (outcome, spent) = run(vec![bad.clone()], size, origin, OverlayOp::Union, allowance);
    assert!(matches!(outcome.unwrap(), GridOutcome::Incompatible(0)));
    let err = run(vec![bad], size, origin, OverlayOp::Union, spent - 1)
        .0
        .unwrap_err();
    assert!(matches!(
        err.kind(),
        crate::error::ErrorKind::Geometry(GeometryErrorKind::GeographicGridWorkLimit { .. })
    ));
    // Input ingress admits one exterior ULP for a derived pole, but
    // the closed spherical lattice does not certify publishing it.
    let exterior = 90.0_f64.next_up();
    let shift = exterior - 90.;
    let raw = parse("POINT(0 89.75)");
    assert_eq!(90. + shift, exterior);
    crate::geographic::Latitude::try_new(frame, exterior).unwrap();
    assert!(matches!(
        run(
            vec![raw],
            (1., 1.),
            (0., shift),
            OverlayOp::Union,
            allowance
        )
        .0
        .unwrap(),
        GridOutcome::Unresolved(0)
    ));
    let pole = ready(
        run(
            vec![parse("POINT(155 90)"), parse("POINT(-41 90)")],
            (7., 1.),
            (1., 0.),
            OverlayOp::Intersection,
            allowance,
        )
        .0
        .unwrap(),
    );
    assert_eq!(pole, parse("POINT(1 90)"));
}

#[test]
fn geographic_binary_has_pair_local_marks_and_preserves_missing_rows() {
    use crate::geometry::TopologyDomain;
    let context = SourceArcContext::<crate::crs::GeodesicMetric>::new(
        TopologyDomain::Spherical(crate::geographic::GeographicFrame::crs84()),
        None,
    );
    let line = parse("LINESTRING(-10 0,10 0)");
    let points = rows(
        vec![
            parse("POINT(2 0.2)"),
            parse("POINT(0 0)"),
            parse("POINT(3 0.2)"),
        ],
        &[1],
    );
    let gather = points.select([2, 1, 0].into_iter()).unwrap();
    let mut work = GridWork::new("geographic binary", 100_000);
    let result = ready(
        GeographicGrid {
            size: (1.0, 1.0),
            origin: (0.0, 0.0),
            context: &context,
            work: &mut work,
        }
        .binary(
            Column::Scalar((&line).into()),
            Column::Array(&gather),
            OverlayOp::Intersection,
        )
        .unwrap(),
    );
    assert_eq!(result, vec![
        Some(parse("POINT(3 0)")),
        None,
        Some(parse("POINT(2 0)"))
    ]);
    let bad = rows(vec![parse("POINT(2 0.2)"), parse("POINT(3 89)")], &[]);
    assert!(matches!(
        GeographicGrid {
            size: (1.0, 100.0),
            origin: (0.0, 0.0),
            context: &context,
            work: &mut work
        }
        .binary(
            Column::Scalar((&line).into()),
            Column::Array(&bad),
            OverlayOp::Intersection
        )
        .unwrap(),
        GridOutcome::Incompatible(1)
    ));
}

#[test]
fn geographic_aggregate_crosses_a_shared_run_without_pairwise_reduction() {
    let domain =
        crate::geometry::TopologyDomain::Spherical(crate::geographic::GeographicFrame::crs84());
    let model = crate::crs::metric_model(Some("OGC:CRS84")).unwrap();
    let metric = crate::crs::GeodesicMetric::from_model(&model).unwrap();
    let access = || Ok(&metric);
    let context = SourceArcContext::new(domain, Some(&access));
    for words in [
        [
            "LINESTRING Z(0 0 0,4 0 0)",
            "LINESTRING Z(2 0 30,6 0 30)",
            "LINESTRING Z(3 -2 80,3 2 100)",
        ],
        [
            "LINESTRING Z(3 2 100,3 -2 80)",
            "LINESTRING Z(6 0 30,2 0 30)",
            "LINESTRING Z(4 0 0,0 0 0)",
        ],
    ] {
        let input = rows(words.into_iter().map(parse).collect(), &[]);
        let mut work = GridWork::new("cross a shared interval", 100_000);
        let mut grid = GeographicGrid {
            size: (1.0, 1.0),
            origin: (0.0, 0.0),
            context: &context,
            work: &mut work,
        };
        let Shape::Point(point) = ready(grid.aggregate(&input, OverlayOp::Intersection).unwrap())
        else {
            panic!("both shared occurrences must meet the crossing occurrence");
        };
        assert_eq!([point.x, point.y], [3.0, 0.0]);
        assert!((point.z().unwrap() - 40.0).abs() < 1e-11);
    }
}

#[test]
fn geographic_aggregate_keeps_original_participants_on_a_wrapped_shared_run() {
    let domain =
        crate::geometry::TopologyDomain::Spherical(crate::geographic::GeographicFrame::crs84());
    let model = crate::crs::metric_model(Some("OGC:CRS84")).unwrap();
    let metric = crate::crs::GeodesicMetric::from_model(&model).unwrap();
    let access = || Ok(&metric);
    let context = SourceArcContext::new(domain, Some(&access));
    for words in [
        [
            "LINESTRING Z(160 0 0,-176 0 0)",
            "LINESTRING Z(170 0 30,-170 0 30)",
            "LINESTRING Z(176 0 90,-160 0 90)",
        ],
        [
            "LINESTRING Z(-160 0 90,176 0 90)",
            "LINESTRING Z(-176 0 0,160 0 0)",
            "LINESTRING Z(-170 0 30,170 0 30)",
        ],
    ] {
        let mut work = GridWork::new("wrapped shared runs", 100_000);
        let mut grid = GeographicGrid {
            size: (1.0, 1.0),
            origin: (0.0, 0.0),
            context: &context,
            work: &mut work,
        };
        let operands = words.into_iter().map(parse).collect::<Vec<_>>();
        let input = rows(operands.clone(), &[]);
        let Shape::LineString(common) =
            ready(grid.aggregate(&input, OverlayOp::Intersection).unwrap())
        else {
            panic!("only the ABC interval is selected");
        };
        let mut points = common
            .points()
            .map(|p| [p.x, p.y, p.z().unwrap()])
            .collect::<Vec<_>>();
        points.sort_unstable_by(|a, b| a[0].total_cmp(&b[0]));
        assert_eq!(points, [[-176.0, 0.0, 40.0], [176.0, 0.0, 40.0]]);
        let input = rows(
            operands
                .into_iter()
                .chain([parse("POINT Z(180 0 120)")])
                .collect(),
            &[],
        );
        let Shape::Point(mark) = ready(grid.aggregate(&input, OverlayOp::Intersection).unwrap())
        else {
            panic!("the actual seam point joins all three originals");
        };
        assert_eq!([mark.x, mark.y, mark.z().unwrap()], [-180.0, 0.0, 60.0]);
    }
}

#[test]
fn geographic_aggregate_certifies_an_unpinned_wrapped_crossing() {
    let domain =
        crate::geometry::TopologyDomain::Spherical(crate::geographic::GeographicFrame::crs84());
    let model = crate::crs::metric_model(Some("OGC:CRS84")).unwrap();
    let metric = crate::crs::GeodesicMetric::from_model(&model).unwrap();
    let access = || Ok(&metric);
    let context = SourceArcContext::new(domain, Some(&access));
    for operands in [
        [
            "LINESTRING Z(170 0 0,-170 0 20)",
            "LINESTRING Z(-180 -10 40,-180 10 60)",
        ],
        [
            "LINESTRING Z(-180 10 60,-180 -10 40)",
            "LINESTRING Z(-170 0 20,170 0 0)",
        ],
    ] {
        let input = rows(operands.into_iter().map(parse).collect(), &[]);
        let run = |spacing| {
            let mut work = GridWork::new("unpinned wrapped crossing", 100_000);
            GeographicGrid {
                size: (spacing, 1.0),
                origin: (0.0, 0.0),
                context: &context,
                work: &mut work,
            }
            .aggregate(&input, OverlayOp::Intersection)
            .unwrap()
        };
        let Shape::Point(point) = ready(run(1.0)) else {
            panic!("expected one wrapped crossing");
        };
        assert_eq!([point.x, point.y], [-180.0, 0.0]);
        // Equatorial arc and symmetric meridian each have their own
        // ellipsoidal midpoint, contributing ten and fifty respectively.
        assert!((point.z().unwrap() - 30.0).abs() < 1e-11);
        assert!(matches!(run(8.0), GridOutcome::Unresolved(_)));
    }
}

#[test]
fn geographic_aggregate_binds_one_seam_node_in_opposite_authored_lifts() {
    let domain =
        crate::geometry::TopologyDomain::Spherical(crate::geographic::GeographicFrame::crs84());
    let context = SourceArcContext::<crate::crs::GeodesicMetric>::new(domain, None);
    let point = parse("POINT Z(180 0 100)");
    let east = parse("LINESTRING Z(170 0 0,180 0 10)");
    let west = parse("LINESTRING Z(-180 0 20,-170 0 0)");
    let north = parse("LINESTRING Z(-180 0 30,-180 10 0)");
    let east_reversed = parse("LINESTRING Z(180 0 10,170 0 0)");
    let west_reversed = parse("LINESTRING Z(-170 0 0,-180 0 20)");
    let north_reversed = parse("LINESTRING Z(-180 10 0,-180 0 30)");
    for operands in [vec![east, west, north, point.clone()], vec![
        point,
        north_reversed,
        east_reversed,
        west_reversed,
    ]] {
        let mut work = GridWork::new("three seam arcs", 100_000);
        let mut grid = GeographicGrid {
            size: (1.0, 1.0),
            origin: (0.0, 0.0),
            context: &context,
            work: &mut work,
        };
        let input = rows(operands, &[]);
        let Shape::Point(point) = ready(grid.aggregate(&input, OverlayOp::Intersection).unwrap())
        else {
            panic!("the three directed occurrences and point root share one seam node");
        };
        assert_eq!([point.x, point.y, point.z().unwrap()], [-180.0, 0.0, 40.0]);
    }
}

#[test]
fn geographic_aggregate_keeps_separate_event_roles_on_one_original_arc() {
    use crate::geometry::TopologyDomain;
    let domain = TopologyDomain::Spherical(crate::geographic::GeographicFrame::crs84());
    let model = crate::crs::metric_model(Some("OGC:CRS84")).unwrap();
    let metric = crate::crs::GeodesicMetric::from_model(&model).unwrap();
    let access = || Ok(&metric);
    let context = SourceArcContext::new(domain, Some(&access));
    let input = rows(
        vec![
            parse("LINESTRING Z(-4 0 -40,4 0 40)"),
            parse("LINESTRING Z(-2 0 40,-2 2 40)"),
            parse("LINESTRING Z(2 2 100,2 0 100)"),
        ],
        &[],
    );
    for order in [[0, 1, 2], [2, 0, 1], [1, 2, 0]] {
        let rows = input.select(order.into_iter()).unwrap();
        let mut work = GridWork::new("two distinct original joins", 100_000);
        let mut grid = GeographicGrid {
            size: (1.0, 1.0),
            origin: (0.0, 0.0),
            context: &context,
            work: &mut work,
        };
        let Shape::MultiLineString(lines) = ready(grid.aggregate(&rows, OverlayOp::Union).unwrap())
        else {
            panic!("expected joint line support");
        };
        for (x, z) in [(-2.0, 10.0), (2.0, 60.0)] {
            let fields = lines
                .iter()
                .flat_map(|line| line.points())
                .filter(|p| [p.x, p.y] == [x, 0.0])
                .map(|p| p.z().unwrap())
                .collect::<Vec<_>>();
            assert!(
                fields.len() >= 2 && fields.iter().all(|value| (*value - z).abs() < 1e-11),
                "{fields:?}"
            );
        }
        assert!(ready(grid.aggregate(&rows, OverlayOp::Intersection).unwrap()).is_empty());
    }
}

#[test]
fn geographic_aggregate_checks_changing_participants_on_an_axial_shared_run() {
    use crate::geometry::TopologyDomain;
    let domain = TopologyDomain::Spherical(crate::geographic::GeographicFrame::crs84());
    let model = crate::crs::metric_model(Some("OGC:CRS84")).unwrap();
    let metric = crate::crs::GeodesicMetric::from_model(&model).unwrap();
    let access = || Ok(&metric);
    let context = SourceArcContext::new(domain, Some(&access));
    let input = rows(
        vec![
            parse("LINESTRING Z(0 0 0,4 0 0)"),
            parse("LINESTRING Z(5 0 20,1 0 20)"),
            parse("LINESTRING Z(2 0 100,6 0 100)"),
        ],
        &[],
    );
    let expected = parse("LINESTRING Z(2 0 40,4 0 40)").normalize().unwrap();
    for order in [[0, 1, 2], [2, 0, 1], [1, 2, 0]] {
        let rows = input.select(order.into_iter()).unwrap();
        let mut work = GridWork::new("three overlapping arcs", 100_000);
        let mut grid = GeographicGrid {
            size: (1.0, 1.0),
            origin: (0.0, 0.0),
            context: &context,
            work: &mut work,
        };
        // At 1 only A/B participate, at 5 only B/C. Between 2 and 4
        // all three original occurrences contribute: chaining would
        // replace A/B by Z=10 and incorrectly select Z=55.
        let shape = ready(grid.aggregate(&rows, OverlayOp::Intersection).unwrap());
        assert_eq!(shape.normalize().unwrap(), expected);
    }
}

#[test]
fn geographic_aggregate_selects_three_original_clocks_at_one_wall_join() {
    use crate::geometry::{GeodesicMetric as _, Point, TopologyDomain};
    let domain = TopologyDomain::Spherical(crate::geographic::GeographicFrame::crs84());
    let model = crate::crs::metric_model(Some("OGC:CRS84")).unwrap();
    let metric = crate::crs::GeodesicMetric::from_model(&model).unwrap();
    // The equatorial and meridian source arcs coincide with ellipsoidal
    // geodesics. Derive B's weight using the inverse-distance backend,
    // not the planner's angular inverse or the drawn coordinate.
    let north = Point::new_raw_xy(0.0, 3.0);
    let center = Point::new_raw_xy(0.0, 0.0);
    let south = Point::new_raw_xy(0.0, -1.0);
    let b = 36.0 - 8.0 * metric.segment_length(north, center) / metric.segment_length(north, south);
    let expected_z = (0.0 + b + 90.0) / 3.0;
    let access = || Ok(&metric);
    let context = SourceArcContext::new(domain, Some(&access));
    let input = rows(
        vec![
            parse("LINESTRING Z(-4 0 -8,2 0 4)"),
            parse("LINESTRING Z(0 3 36,0 -1 28)"),
            parse("LINESTRING Z(2 2 999,0 0 90)"),
        ],
        &[],
    );
    let run = |input: &ArrayRows, work: &mut GridWork| {
        GeographicGrid {
            size: (1.0, 1.0),
            origin: (0.5, 0.0),
            context: &context,
            work,
        }
        .aggregate(input, OverlayOp::Intersection)
    };
    let mut work = GridWork::new("three-source wall join", 1_000_000);
    let two = input.select([0, 1].into_iter()).unwrap();
    // The equator and meridian already fix the crossing at (0, 0).
    // A third endpoint there adds one donor, not authority to snap it.
    let Shape::Point(pair) = ready(run(&two, &mut work).unwrap()) else {
        panic!("expected the original two-line crossing");
    };
    assert_eq!([pair.x, pair.y], [-0.5, 0.0]);
    let pair_z = pair.z().unwrap();
    assert!((pair_z - b / 2.0).abs() < 1e-11, "{pair_z} != {}", b / 2.0);
    for order in [[0, 1, 2], [2, 0, 1], [1, 2, 0]] {
        let rows = input.select(order.into_iter()).unwrap();
        let mut low = GridWork::new("three-source wall join", 40);
        assert!(matches!(
            run(&rows, &mut low).unwrap_err().kind(),
            crate::error::ErrorKind::Geometry(
                crate::geometry::GeometryErrorKind::GeographicGridWorkLimit { .. }
            )
        ));
        let Shape::Point(point) = ready(run(&rows, &mut work).unwrap()) else {
            panic!("expected a joint point");
        };
        assert_eq!([point.x, point.y], [-0.5, 0.0]);
        let z = point.z().unwrap();
        assert!((z - expected_z).abs() < 1e-11, "{z} != {expected_z}");
    }
}

#[test]
fn geographic_source_collection_debits_stored_owners_before_catalogue_growth() {
    use crate::geometry::TopologyDomain;
    let domain = TopologyDomain::Spherical(crate::geographic::GeographicFrame::crs84());
    let context = SourceArcContext::<crate::crs::GeodesicMetric>::new(domain, None);
    let child = Shape::geometry_collection(vec![parse("POINT Z(12.125 4.125 10)")]).unwrap();
    let repeated = Shape::geometry_collection(vec![
        child.clone(),
        child,
        parse("POINT Z(12.375 4.375 40)"),
    ])
    .unwrap();
    let operands = [(&repeated).into()];
    let call = |work: &mut GridWork| {
        select_geographic(
            &operands,
            (1.0, 1.0),
            (0.0, 0.0),
            OverlayOp::Union,
            &context,
            work,
        )
    };
    let mut low = GridWork::new("source catalogue", 9);
    assert!(matches!(
        call(&mut low).unwrap_err().kind(),
        crate::error::ErrorKind::Geometry(GeometryErrorKind::GeographicGridWorkLimit { .. })
    ));
    let mut adequate = GridWork::new("source catalogue", 100_000);
    assert_eq!(
        ready(call(&mut adequate).unwrap()),
        parse("POINT Z(12 4 20)")
    );
}
