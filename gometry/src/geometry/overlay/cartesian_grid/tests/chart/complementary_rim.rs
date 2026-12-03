//! Complementary Chart rims must agree on filled faces and on which shared visits carry fields.

use super::*;
use crate::geometry::{Polygon, Strictness, TopologyDomain};

const GAP: &str = "POINT(0 74.5)";

fn south(cap: Shape) -> Shape {
    let Shape::Polygon(p) = cap else {
        unreachable!()
    };
    Shape::Polygon(Polygon::surface(
        SurfaceRing::new(p.shell().unwrap().clone(), SurfaceSide::Right),
        vec![],
    ))
}

fn ordinary(parts: &[Shape], op: OverlayOp) -> Shape {
    overlay_all(
        parts,
        TopologyDomain::Chart(crate::geographic::GeographicFrame::crs84()),
        op,
        Strictness::Lenient,
    )
    .unwrap()
}

fn measured(parts: &[Shape], op: OverlayOp, metric: &crate::crs::GeodesicMetric) -> Shape {
    overlay_all_with_metric(
        parts,
        TopologyDomain::Chart(metric.frame),
        op,
        Strictness::Lenient,
        &|| Ok(metric),
    )
    .unwrap()
}

#[test]
fn shared_words_distinguish_full_and_separated_faces() {
    let cap = parse("POLYGON((-80 74,80 75,180 74,-80 74))");
    let complement = south(cap.clone());
    let west = parse("POLYGON((-108 74,-36 74,108 75,180 74,-108 74))");
    let east = parse("POLYGON((-108 74,36 75,108 75,180 74,-108 74))");
    let authored = parse("MULTIPOINT((-36 73.875),(36 75))");
    let images = parse("MULTIPOINT((-36 74),(36 75))");
    let gap = parse(GAP);
    assert!(
        ordinary(
            &[cap.clone(), complement.clone(), authored],
            OverlayOp::Intersection
        )
        .is_empty()
    );
    let full = ordinary(&[cap, complement], OverlayOp::Union);
    assert_eq!(ordinary(&[full, gap.clone()], OverlayOp::Intersection), gap);
    let separated = ordinary(&[east.clone(), south(west.clone())], OverlayOp::Union);
    assert!(ordinary(&[separated, gap.clone()], OverlayOp::Intersection).is_empty());
    assert_eq!(
        ordinary(
            &[west.clone(), south(east.clone()), gap.clone()],
            OverlayOp::Intersection
        ),
        gap
    );
    for (word, hit) in [
        (west, parse("POINT(-36 74)")),
        (east, parse("POINT(36 75)")),
    ] {
        assert_eq!(
            ordinary(
                &[word.clone(), south(word), images.clone()],
                OverlayOp::Intersection
            ),
            hit
        );
    }
}

#[rstest::rstest]
#[case::west(-36., 74., 45.002_410_903_822_344, 777.)]
#[case::east(36., 75., 117.003_147_440_658_9, 999.)]
fn authored_knot_retains_both_rim_votes(
    #[case] x: f64,
    #[case] y: f64,
    #[case] rim_z: f64,
    #[case] root_z: f64,
) {
    // Author each exact candidate knot with its derived original
    // arclength sample, independently for both original rim owners.
    let metric = crs84_metric();
    let gap = parse(GAP);
    let marks = parse("MULTIPOINT ZM((-36 74 777 200),(36 75 999 300))");
    let cap = parse(&format!(
        "POLYGON ZM((-108 74 0 100,{x} {y} {rim_z} 100,108 75 160 100,180 74 100 100,-108 74 0 100))"
    ));
    let other = rim_z + 200.;
    let complement = south(parse(&format!(
        "POLYGON ZM((-108 74 200 100,{x} {y} {other} 100,108 75 360 100,180 74 300 100,-108 74 200 100))"
    )));
    let mut parts = [cap, complement, marks];
    for reverse in [false, true] {
        if reverse {
            parts.reverse();
        }
        let selected = measured(&parts, OverlayOp::Intersection, &metric);
        let full = measured(&parts, OverlayOp::Union, &metric);
        let Shape::Point(point) = selected else {
            panic!("expected selected isolated contact")
        };
        assert_eq!((point.x, point.y, point.m()), (x, y, None));
        assert!((point.z().unwrap() - (rim_z + other + root_z) / 3.).abs() < 1e-9);
        assert_eq!(ordinary(&[full, gap.clone()], OverlayOp::Intersection), gap);
    }
}

#[rstest::rstest]
#[case::authored_012([0, 1, 2], &[false])]
#[case::reversed_012([0, 1, 2], &[true])]
#[case::order_021([0, 2, 1], &[false, true])]
#[case::order_102([1, 0, 2], &[false, true])]
#[case::order_120([1, 2, 0], &[false, true])]
#[case::order_201([2, 0, 1], &[false, true])]
#[case::order_210([2, 1, 0], &[false, true])]
fn snapped_shared_contact_reenters_in_row_order(
    #[case] order: [usize; 3],
    #[case] windings: &[bool],
) {
    let gap = parse(GAP);
    let metric = crs84_metric();
    let access = || Ok(&metric);
    let domain = TopologyDomain::Chart(metric.frame);
    let context = SourceArcContext::new(domain, Some(&access));
    let run = |parts: Vec<Shape>, op, budget| {
        let mut work = GridWork::new("Chart shared complementary rim", budget);
        let result = GeographicGrid {
            size: (72., 1.),
            origin: (-180., 0.),
            context: &context,
            work: &mut work,
        }
        .aggregate(&rows(parts, &[]), op);
        (result, work.spent())
    };
    let marks = parse("MULTIPOINT ZM((-36 73.875 777 200),(36 75 999 300))");
    let expected_z = 477.668_764_960_439_3;
    for &reverse in windings {
        let cap = parse(if reverse {
            "POLYGON ZM((-80 74 0 100,-180 74 100 100,80 75 160 100,-80 74 0 100))"
        } else {
            "POLYGON ZM((-80 74 0 100,80 75 160 100,180 74 100 100,-80 74 0 100))"
        });
        let south_rim = parse(if reverse {
            "POLYGON ZM((-80 74 200 100,80 75 360 100,180 74 300 100,-80 74 200 100))"
        } else {
            "POLYGON ZM((-80 74 200 100,-180 74 300 100,80 75 360 100,-80 74 200 100))"
        });
        let Shape::Polygon(rim) = south_rim else {
            unreachable!()
        };
        let complement = Shape::Polygon(Polygon::surface(
            SurfaceRing::new(
                rim.shell().unwrap().clone(),
                if reverse {
                    SurfaceSide::Right
                } else {
                    SurfaceSide::Left
                },
            ),
            vec![],
        ));
        let members = [cap, complement, marks.clone()];
        let inputs = order.map(|i| members[i].clone()).to_vec();
        let (result, _) = run(inputs.clone(), OverlayOp::Union, 500_000);
        let full = ready(result.unwrap());
        assert!(matches!(&full, Shape::Polygon(p) if p.is_full()));
        assert_eq!(ordinary(&[full, gap.clone()], OverlayOp::Intersection), gap);
        let (result, spent) = run(inputs.clone(), OverlayOp::Intersection, 500_000);
        let result = ready(result.unwrap());
        for hit in [
            result.clone(),
            measured(
                &[result, parse("POINT(36 75)")],
                OverlayOp::Intersection,
                &metric,
            ),
        ] {
            let Shape::Point(point) = hit else {
                panic!("one selected shared rim contact")
            };
            assert_eq!((point.x, point.y, point.m()), (36., 75., None));
            assert!((point.z().unwrap() - expected_z).abs() < 1e-8, "{point:?}");
        }
        if !reverse && order == [0, 1, 2] {
            // A second authored point visits a different signed
            // rim atom at (108,74), but that atom can retain its
            // unedited chord and keep the original strict host.
            let mut with_avoidable = inputs.clone();
            with_avoidable[2] =
                parse("MULTIPOINT ZM((-36 73.875 777 200),(36 75 999 300),(110 74 555 400))");
            assert!(ordinary(&with_avoidable, OverlayOp::Intersection).is_empty());
            let (result, _) = run(with_avoidable, OverlayOp::Intersection, 500_000);
            let Shape::Point(hit) = ready(result.unwrap()) else {
                panic!("the independent avoidable rim visit must not join the forced choice");
            };
            assert_eq!((hit.x, hit.y, hit.m()), (36., 75., None));
            assert!((hit.z().unwrap() - expected_z).abs() < 1e-8);
            let short = spent
                .checked_sub(1)
                .expect("the intersection consumed work");
            let (limited, _) = run(inputs, OverlayOp::Intersection, short);
            assert!(matches!(
                limited.unwrap_err().kind(),
                crate::error::ErrorKind::Geometry(
                    GeometryErrorKind::GeographicGridWorkLimit { .. }
                )
            ));
        }
    }
}
