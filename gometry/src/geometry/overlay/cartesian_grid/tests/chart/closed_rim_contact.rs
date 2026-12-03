//! Closed cap/complement selection keeps the original point vote distinct from the rim clock.

use super::*;
use crate::geometry::{Point, Polygon, Strictness, TopologyDomain};

#[derive(Clone, Copy, Debug)]
enum OccupiedSide {
    Cap,
    Complement,
}

#[rstest::rstest]
#[case::authored_cap(false, OccupiedSide::Cap)]
#[case::authored_complement(false, OccupiedSide::Complement)]
#[case::reversed_cap(true, OccupiedSide::Cap)]
#[case::reversed_complement(true, OccupiedSide::Complement)]
fn closed_contact_retains_the_original_positive_point(
    #[case] reverse: bool,
    #[case] side: OccupiedSide,
) {
    let frame = crate::geographic::GeographicFrame::crs84();
    let metric = crs84_metric();
    let access = || Ok(&metric);
    let context = SourceArcContext::new(TopologyDomain::Chart(frame), Some(&access));
    let run = |parts, op, budget| {
        let mut work = GridWork::new("Chart fixed-interval point contact", budget);
        GeographicGrid {
            size: (72., 1.),
            origin: (-180., 0.),
            context: &context,
            work: &mut work,
        }
        .aggregate(&rows(parts, &[]), op)
    };
    let east = parse("POINT ZM(36 75 999 300)");
    let marks = parse("MULTIPOINT ZM((-36 73.875 777 200),(36 75 999 300))");
    let rim = crate::crs::ChartEdge::new(
        Point::new_raw_xy(-80., 74.),
        Point::new_raw_xy(80., 75.),
        frame,
    )
    .unwrap();
    let length = metric.chart_edge_interval_length(&rim, 0., 1.).unwrap();
    let cap = parse(if reverse {
        "POLYGON ZM((-80 74 0 100,-180 74 100 100,80 75 160 100,-80 74 0 100))"
    } else {
        "POLYGON ZM((-80 74 0 100,80 75 160 100,180 74 100 100,-80 74 0 100))"
    });
    let (shape, authored_z, outside, occupied, empty, xy, clock, probe) = match side {
        OccupiedSide::Cap => (
            cap.clone(),
            999.,
            parse("POINT ZM(-36 74 777 200)"),
            "POINT(0 80)",
            "POINT(0 70)",
            (36., 75.),
            29. / 40.,
            "POINT(36 75)",
        ),
        OccupiedSide::Complement => {
            let Shape::Polygon(poly) = &cap else {
                unreachable!()
            };
            let complement = Shape::Polygon(Polygon::surface(
                SurfaceRing::new(
                    poly.shell().unwrap().clone(),
                    if reverse {
                        SurfaceSide::Left
                    } else {
                        SurfaceSide::Right
                    },
                ),
                vec![],
            ));
            (
                complement,
                777.,
                east.clone(),
                "POINT(0 70)",
                "POINT(0 80)",
                (-36., 74.),
                11. / 40.,
                "POINT(-36 74)",
            )
        },
    };
    // The original point and original arclength sample are distinct
    // donors. Neither replaces the other or records a crossing.
    let expected_z = f64::midpoint(
        authored_z,
        160. * metric.chart_edge_interval_length(&rim, 0., clock).unwrap() / length,
    );
    let check_contact = |shape| {
        let Shape::Point(point) = shape else {
            panic!("expected selected contact {xy:?}")
        };
        assert_eq!((point.x, point.y, point.m()), (xy.0, xy.1, None));
        assert!(
            (point.z().unwrap() - expected_z).abs() < 1e-8,
            "{point:?}, expected {expected_z}"
        );
    };
    let read = |area, mark: &Shape| {
        overlay_all_with_metric(
            &[area, mark.clone()],
            TopologyDomain::Chart(frame),
            OverlayOp::Intersection,
            Strictness::Lenient,
            &access,
        )
        .unwrap()
    };
    let (probe, occupied, empty) = (parse(probe), parse(occupied), parse(empty));
    for swap in [false, true] {
        let mut inputs = vec![shape.clone(), marks.clone()];
        if swap {
            inputs.reverse();
        }
        check_contact(ready(
            run(inputs.clone(), OverlayOp::Intersection, 500_000).unwrap(),
        ));
        let union = ready(run(inputs.clone(), OverlayOp::Union, 500_000).unwrap());
        let Shape::GeometryCollection(parts) = union else {
            panic!("area and one detached point")
        };
        assert_eq!(parts.len(), 2);
        assert!(parts.contains(&outside));
        let area = parts
            .iter()
            .find_map(|part| {
                if let Shape::Polygon(p) = part {
                    Some(p)
                } else {
                    None
                }
            })
            .unwrap();
        assert!(area.shell().unwrap().points().any(|p| (p.x, p.y) == xy));
        let area = Shape::Polygon(area.clone());
        check_contact(read(area.clone(), &probe));
        assert!(!read(area.clone(), &occupied).is_empty());
        assert!(read(area, &empty).is_empty());
        assert!(matches!(
            run(inputs, OverlayOp::Union, 40).unwrap_err().kind(),
            crate::error::ErrorKind::Geometry(GeometryErrorKind::GeographicGridWorkLimit { .. })
        ));
    }
    if matches!(side, OccupiedSide::Cap) {
        // The west visit is unmarked here. The authored east point
        // can keep its strict inside host and must not be attached.
        let strict = ready(run(vec![cap, east], OverlayOp::Union, 500_000).unwrap());
        let Shape::Polygon(strict) = strict else {
            panic!("an occupied cap")
        };
        assert!(
            !strict
                .shell()
                .unwrap()
                .points()
                .any(|p| (p.x, p.y) == (36., 75.))
        );
    }
}
