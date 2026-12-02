//! Chart grid reconstruction on periodic lines, rings and occupied regions.

use super::*;
use crate::geometry::overlay::nary::{overlay_all, overlay_all_with_metric};
use crate::geometry::tessellation::exact::ExactRational;
use crate::geometry::types::{CoordIter, SurfaceRing, SurfaceSide};

#[test]
fn chart_grid_terminal_set_matrix() {
    let frame = crate::geographic::GeographicFrame::crs84();
    let context = SourceArcContext::<crate::crs::GeodesicMetric>::new(
        crate::geometry::TopologyDomain::Chart(frame),
        None,
    );
    let crossing = parse("POLYGON((0 0,8 0,8 8,0 8,0 0),(7 3,9 3,9 5,7 5,7 3))");
    let bad = parse("POINT(0 89.75)");
    let ok = parse("POINT(0 4)");
    let mut work = GridWork::new("Chart terminal set matrix", 500_000);
    let mut grid = GeographicGrid {
        size: (1., 10.),
        origin: (0., 4.),
        context: &context,
        work: &mut work,
    };
    let union = OverlayOp::Union;
    assert!(matches!(
        grid.aggregate(&rows(vec![crossing.clone(), bad.clone()], &[]), union)
            .unwrap(),
        GridOutcome::Incompatible(0)
    ));
    let left = rows(
        vec![crossing.clone(), ok.clone(), crossing.clone(), ok.clone()],
        &[0],
    );
    let right = rows(vec![bad.clone(), ok.clone(), bad.clone(), bad.clone()], &[]);
    assert!(matches!(
        grid.binary(Column::Array(&left), Column::Array(&right), union)
            .unwrap(),
        GridOutcome::Incompatible(2)
    ));
    let input = rows(vec![ok.clone(), ok.clone(), crossing, bad, ok.clone()], &[
        0,
    ]);
    let keys = [99, 7, 42, 42, 3];
    assert!(matches!(
        grid.grouped(&input, &keys).unwrap(),
        GridOutcome::Incompatible(1)
    ));
    let clean = rows(
        vec![ok.clone(), ok.clone(), ok.clone(), ok.clone(), ok.clone()],
        &[0],
    );
    assert_eq!(ready(grid.grouped(&clean, &keys).unwrap()), [
        (7, ok.clone()),
        (42, ok.clone()),
        (3, ok.clone())
    ]);
    let empty = parse("POINT EMPTY");
    assert_eq!(
        ready(
            grid.aggregate(&rows(vec![ok, empty.clone()], &[]), OverlayOp::Intersection)
                .unwrap()
        ),
        empty
    );
}

#[test]
fn chart_grid_admits_mandatory_wire_endpoint_latitude_before_selection() {
    use crate::geometry::{Strictness, TopologyDomain};
    let frame = crate::geographic::GeographicFrame::crs84();
    let domain = TopologyDomain::Chart(frame);
    let metric = crate::crs::metric_model(Some("OGC:CRS84")).unwrap();
    let metric = crate::crs::GeodesicMetric::from_model(&metric).unwrap();
    let access = || Ok(&metric);
    let context = SourceArcContext::new(domain, Some(&access));
    let line = parse("LINESTRING ZM(0 74 91 20,0 89.75 92 21)");
    let neighbor = parse("LINESTRING ZM(0 74 91 20,0 84 92 21)");
    let empty = parse("LINESTRING EMPTY");
    let grid = PlanarGrid::new((1., 10.), (0., 4.));
    let literal = grid
        .axis_literal_with_work(
            1,
            &ExactRational::from_f64(89.75),
            &mut crate::work::Unmetered,
        )
        .unwrap();
    assert_eq!(literal, 94.);
    let ordinary = overlay_all_with_metric(
        &[line.clone(), parse("POINT(0 89.75)")],
        domain,
        OverlayOp::Intersection,
        Strictness::Lenient,
        &access,
    )
    .unwrap();
    assert_eq!(ordinary, parse("POINT ZM(0 89.75 92 21)"));
    let run = |parts, op, limit| {
        let mut work = GridWork::new("Chart mandatory wire latitude", limit);
        let result = GeographicGrid {
            size: (1., 10.),
            origin: (0., 4.),
            context: &context,
            work: &mut work,
        }
        .aggregate(&rows(parts, &[]), op);
        (result, work.spent())
    };
    let allow = 500_000;
    assert_eq!(
        ready(
            run(vec![neighbor.clone()], OverlayOp::Union, allow)
                .0
                .unwrap()
        ),
        neighbor
    );
    assert!(
        ready(
            run(
                vec![neighbor, empty.clone()],
                OverlayOp::Intersection,
                allow
            )
            .0
            .unwrap()
        )
        .is_empty()
    );
    let unsupported = parse("LINESTRING(0 89.25,0 89.75)");
    // Both ends have the same invalid image, so this does not prove
    // that a distinct terminal station is mandatory after cleanup.
    assert!(matches!(
        run(vec![unsupported], OverlayOp::Union, allow).0.unwrap(),
        GridOutcome::Unresolved(_)
    ));
    let (union, spent) = run(vec![line.clone()], OverlayOp::Union, allow);
    assert!(matches!(union.unwrap(), GridOutcome::Incompatible(0)));
    assert!(matches!(
        run(vec![line.clone(), empty], OverlayOp::Intersection, allow)
            .0
            .unwrap(),
        GridOutcome::Incompatible(0)
    ));
    let error = run(vec![line], OverlayOp::Union, spent - 1).0.unwrap_err();
    assert!(matches!(
        error.kind(),
        crate::error::ErrorKind::Geometry(GeometryErrorKind::GeographicGridWorkLimit { .. })
    ));
}

#[test]
fn chart_grid_requires_an_admissible_point_literal_before_mixed_selection() {
    use crate::geographic::{AngularFactor, GeographicAxisOrientation, GeographicFrame};
    use crate::geometry::TopologyDomain;
    let frame = GeographicFrame::crs84();
    let context =
        SourceArcContext::<crate::crs::GeodesicMetric>::new(TopologyDomain::Chart(frame), None);
    let size = (1., 10.);
    let origin = (0., 4.);
    let allowance = 500_000;
    let run = |input, op, limit| {
        let mut work = GridWork::new("Chart mandatory latitude", limit);
        let result = GeographicGrid {
            size,
            origin,
            context: &context,
            work: &mut work,
        }
        .aggregate(&rows(input, &[]), op);
        (result, work.spent())
    };
    let cap = parse("POLYGON((0 74,90 74,180 74,-90 74,0 74))");
    let valid = parse("POINT ZM(32 84 999 300)");
    let bad = parse("POINT ZM(32 89.5 999 300)");
    assert_eq!(
        ready(
            run(
                vec![cap.clone(), valid.clone()],
                OverlayOp::Intersection,
                allowance
            )
            .0
            .unwrap()
        ),
        valid,
    );
    let (outcome, spent) = run(vec![bad.clone()], OverlayOp::Union, allowance);
    assert!(matches!(outcome.unwrap(), GridOutcome::Incompatible(0)));
    let err = run(vec![bad.clone()], OverlayOp::Union, spent - 1)
        .0
        .unwrap_err();
    assert!(matches!(
        err.kind(),
        crate::error::ErrorKind::Geometry(GeometryErrorKind::GeographicGridWorkLimit { .. })
    ));
    for op in [
        OverlayOp::Union,
        OverlayOp::Intersection,
        OverlayOp::Difference,
        OverlayOp::SymmetricDifference,
    ] {
        for (a, b) in [(&cap, &bad), (&bad, &cap)] {
            let mut work = GridWork::new("Chart mandatory latitude pair", allowance);
            let actual = GeographicGrid {
                size,
                origin,
                context: &context,
                work: &mut work,
            }
            .binary(Column::Scalar(a.into()), Column::Scalar(b.into()), op)
            .unwrap();
            assert!(
                matches!(actual, GridOutcome::Incompatible(0)),
                "{op:?}: {actual:?}"
            );
        }
        let actual = run(
            vec![cap.clone(), parse("POINT EMPTY"), bad.clone()],
            op,
            allowance,
        )
        .0
        .unwrap();
        assert!(
            matches!(actual, GridOutcome::Incompatible(0)),
            "{op:?}: {actual:?}"
        );
    }
    // Native south-positive grads: [-100, 100], not CRS84's [-90, 90].
    // On this grid 96 rounds to 94 (admitted) and 99.5 rounds to 104.
    let grad = AngularFactor::try_new("grad", std::f64::consts::PI / 200.).unwrap();
    let frame = GeographicFrame::try_new_with_orientation(
        grad,
        grad,
        std::f64::consts::FRAC_PI_4,
        GeographicAxisOrientation::from_axis_directions(false, false),
    )
    .unwrap();
    let context =
        SourceArcContext::<crate::crs::GeodesicMetric>::new(TopologyDomain::Chart(frame), None);
    let grad_point = |wkt| {
        let mut work = GridWork::new("south-positive grad latitude", allowance);
        let shape = parse(wkt);
        select_geographic(
            &[(&shape).into()],
            size,
            origin,
            OverlayOp::Union,
            &context,
            &mut work,
        )
        .unwrap()
    };
    assert_eq!(
        ready(grad_point("POINT M(32 96 300)")),
        parse("POINT M(32 94 300)")
    );
    assert!(matches!(
        grad_point("POINT(32 99.5)"),
        GridOutcome::Incompatible(0)
    ));
}

#[test]
fn chart_grid_puntal_rows_use_native_selection() {
    use crate::geometry::topology::grid_recovery::GridWork;
    use crate::geometry::{SourceArcContext, TopologyDomain};
    let context = SourceArcContext::<crate::crs::GeodesicMetric>::new(
        TopologyDomain::Chart(crate::geographic::GeographicFrame::crs84()),
        None,
    );
    let a = parse("POINT Z(12.125 4.125 10)");
    let b = parse("POINT Z(12.375 4.375 30)");
    let mut work = GridWork::new("chart grid intersection", 1000);
    assert_eq!(
        ready(
            select_geographic(
                &[(&a).into(), (&b).into()],
                (1.0, 1.0),
                (0.0, 0.0),
                OverlayOp::Intersection,
                &context,
                &mut work
            )
            .unwrap()
        ),
        parse("POINT Z(12 4 20)")
    );
    let bad = parse("POINT(12 89)");
    assert!(matches!(
        select_geographic(
            &[(&bad).into()],
            (1.0, 100.0),
            (0.0, 0.0),
            OverlayOp::Union,
            &context,
            &mut work
        )
        .unwrap(),
        GridOutcome::Incompatible(0)
    ));
}

#[test]
fn geographic_aggregate_keeps_original_donors_and_present_empty_rows() {
    use crate::geometry::TopologyDomain;
    let context = SourceArcContext::<crate::crs::GeodesicMetric>::new(
        TopologyDomain::Chart(crate::geographic::GeographicFrame::crs84()),
        None,
    );
    let input = rows(
        vec![
            parse("POINT Z(12.125 4.125 5)"),
            parse("POINT Z(0 0 999)"),
            parse("POINT Z(12.25 4.25 15)"),
            parse("POINT Z(12.375 4.375 100)"),
            parse("POINT Z EMPTY"),
        ],
        &[1],
    );
    let mut work = GridWork::new("geographic aggregate", 100_000);
    let mut grid = GeographicGrid {
        size: (1.0, 1.0),
        origin: (0.0, 0.0),
        context: &context,
        work: &mut work,
    };
    for order in [[0, 1, 2, 3], [3, 2, 1, 0]] {
        let present = input.select(order.into_iter()).unwrap();
        let result = ready(grid.aggregate(&present, OverlayOp::Intersection).unwrap());
        assert_eq!(result, parse("POINT Z(12 4 40)"));
    }
    assert_eq!(
        ready(grid.aggregate(&input, OverlayOp::Intersection).unwrap()),
        parse("POINT Z EMPTY")
    );
}

#[test]
fn chart_grid_keeps_two_polygon_members_under_one_row() {
    let frame = crate::geographic::GeographicFrame::crs84();
    let model = crate::crs::metric_model(Some("OGC:CRS84")).unwrap();
    let metric = crate::crs::GeodesicMetric::from_model(&model).unwrap();
    let access = || Ok(&metric);
    let context =
        SourceArcContext::new(crate::geometry::TopologyDomain::Chart(frame), Some(&access));
    // The two source members are disjoint, but their adjacent vertical
    // edges are both forced onto x=3. The row still counts only once.
    let multi = "MULTIPOLYGON(((0.25 0.25,3.125 0.25,3.125 4.25,0.25 4.25,0.25 0.25)),((3.375 0.25,6.25 0.25,6.25 4.25,3.375 4.25,3.375 0.25)))";
    let middle = "POLYGON((2.25 0.25,4.25 0.25,4.25 4.25,2.25 4.25,2.25 0.25))";
    let extent = |polygon: &crate::geometry::Polygon| {
        let mut bounds = [f64::INFINITY, f64::NEG_INFINITY];
        for point in polygon.shell().unwrap().coords().points() {
            assert!(point.y == 0.0 || point.y == 4.0);
            bounds = [bounds[0].min(point.x), bounds[1].max(point.x)];
        }
        bounds
    };
    for words in [[multi, middle], [middle, multi]] {
        let input = rows(words.into_iter().map(parse).collect(), &[]);
        let run = |op| {
            let mut work = GridWork::new("Chart polygon members and row selection", 200_000);
            ready(
                GeographicGrid {
                    size: (1.0, 1.0),
                    origin: (0.0, 0.0),
                    context: &context,
                    work: &mut work,
                }
                .aggregate(&input, op)
                .unwrap(),
            )
        };
        for (op, bounds) in [
            (OverlayOp::Intersection, [2.0, 4.0]),
            (OverlayOp::Union, [0.0, 6.0]),
        ] {
            let Shape::Polygon(region) = run(op) else {
                panic!("the former seam is internal to the selected area");
            };
            assert_eq!(extent(&region), bounds);
        }
        let Shape::MultiPolygon(outer) = run(OverlayOp::SymmetricDifference) else {
            panic!("the two unshared outer strips survive");
        };
        let mut spans = outer.iter().map(extent).collect::<Vec<_>>();
        spans.sort_unstable_by(|a, b| a[0].total_cmp(&b[0]));
        assert_eq!(spans, [[0.0, 2.0], [4.0, 6.0]]);
    }
}

#[test]
fn chart_grid_selects_three_area_rows_on_one_shared_boundary_graph() {
    let domain =
        crate::geometry::TopologyDomain::Chart(crate::geographic::GeographicFrame::crs84());
    let model = crate::crs::metric_model(Some("OGC:CRS84")).unwrap();
    let metric = crate::crs::GeodesicMetric::from_model(&model).unwrap();
    let access = || Ok(&metric);
    let context = SourceArcContext::new(domain, Some(&access));
    let a = "POLYGON((0.25 0.25,5.25 0.25,5.25 4.25,0.25 4.25,0.25 0.25))";
    let b = "POLYGON((2.25 0.25,7.25 0.25,7.25 4.25,2.25 4.25,2.25 0.25))";
    let c = "POLYGON((3.25 0.25,8.25 0.25,8.25 4.25,3.25 4.25,3.25 0.25))";
    let span = |polygon: &crate::geometry::Polygon| {
        let mut bounds = [f64::INFINITY, f64::NEG_INFINITY];
        for point in polygon.shell().unwrap().coords().points() {
            assert!(point.y == 0.0 || point.y == 4.0);
            bounds = [bounds[0].min(point.x), bounds[1].max(point.x)];
        }
        bounds
    };
    for words in [[a, b, c], [c, a, b], [b, c, a]] {
        let input = rows(words.into_iter().map(parse).collect(), &[]);
        let run = |op| {
            let mut work = GridWork::new("Chart three-row areal overlay", 200_000);
            ready(
                GeographicGrid {
                    size: (1.0, 1.0),
                    origin: (0.0, 0.0),
                    context: &context,
                    work: &mut work,
                }
                .aggregate(&input, op)
                .unwrap(),
            )
        };
        for (op, expected) in [
            (OverlayOp::Intersection, [3.0, 5.0]),
            (OverlayOp::Union, [0.0, 8.0]),
        ] {
            let Shape::Polygon(result) = run(op) else {
                panic!("the selected area must be one connected strip");
            };
            assert_eq!(span(&result), expected);
        }
        let Shape::MultiPolygon(result) = run(OverlayOp::SymmetricDifference) else {
            panic!("one or three source rows select three separate strips");
        };
        let mut spans = result.iter().map(span).collect::<Vec<_>>();
        spans.sort_unstable_by(|a, b| a[0].total_cmp(&b[0]));
        assert_eq!(spans, [[0.0, 2.0], [3.0, 5.0], [7.0, 8.0]]);
    }
}

#[test]
fn chart_grid_selects_overlapping_polygons_with_independent_holes() {
    let domain =
        crate::geometry::TopologyDomain::Chart(crate::geographic::GeographicFrame::crs84());
    let model = crate::crs::metric_model(Some("OGC:CRS84")).unwrap();
    let metric = crate::crs::GeodesicMetric::from_model(&model).unwrap();
    let access = || Ok(&metric);
    let context = SourceArcContext::new(domain, Some(&access));
    let a = "POLYGON((0.25 0.25,10.25 0.25,10.25 10.25,0.25 10.25,0.25 0.25),(2.25 2.25,4.25 2.25,4.25 4.25,2.25 4.25,2.25 2.25))";
    let b = "POLYGON((3.25 1.25,8.25 1.25,8.25 7.25,3.25 7.25,3.25 1.25),(5.25 3.25,7.25 3.25,7.25 5.25,5.25 5.25,5.25 3.25))";
    for pair in [[a, b], [b, a]] {
        let input = rows(pair.into_iter().map(parse).collect(), &[]);
        for (op, twice_area) in [(OverlayOp::Intersection, 48.0), (OverlayOp::Union, 196.0)] {
            let mut work = GridWork::new("Chart independent source polygon faces", 200_000);
            let Shape::Polygon(result) = ready(
                GeographicGrid {
                    size: (1.0, 1.0),
                    origin: (0.0, 0.0),
                    context: &context,
                    work: &mut work,
                }
                .aggregate(&input, op)
                .unwrap(),
            ) else {
                panic!("the selected area is one component");
            };
            assert_eq!(result.rings().len(), 2);
            let by_ring = result
                .rings()
                .map(|ring| {
                    let points = ring.coords().points().collect::<Vec<_>>();
                    points
                        .array_windows()
                        .map(|[a, b]| a.x * b.y - a.y * b.x)
                        .sum::<f64>()
                        .abs()
                })
                .collect::<Vec<_>>();
            assert_eq!(by_ring[0] - by_ring[1], twice_area);
            assert_eq!(
                by_ring[1],
                if op == OverlayOp::Intersection {
                    8.0
                } else {
                    4.0
                }
            );
        }
    }

    // Difference declares only the first row's axes; the cutter still
    // participates in the joint drawing, but its Z is not a result axis.
    let minuend = parse(a);
    let cutter = parse(
        "POLYGON Z((3.25 1.25 99,8.25 1.25 99,8.25 7.25 99,3.25 7.25 99,3.25 1.25 99),(5.25 3.25 99,7.25 3.25 99,7.25 5.25 99,5.25 5.25 99,5.25 3.25 99))",
    );
    assert!(cutter.axes().has_z());
    let mut work = GridWork::new("Chart XY difference with XYZ cutter", 200_000);
    let mut result = ready(
        GeographicGrid {
            size: (1.0, 1.0),
            origin: (0.0, 0.0),
            context: &context,
            work: &mut work,
        }
        .binary(
            Column::Scalar((&minuend).into()),
            Column::Scalar((&cutter).into()),
            OverlayOp::Difference,
        )
        .unwrap(),
    );
    assert_eq!(result.len(), 1);
    let Some(Shape::MultiPolygon(parts)) = result.pop().unwrap() else {
        panic!("the cutter's hole must remain an island inside the cut");
    };
    let mut ring_areas = parts
        .iter()
        .map(|polygon| {
            polygon
                .rings()
                .map(|ring| {
                    let coords = ring.coords();
                    assert_eq!(coords.axes(), CoordinateAxes::XY);
                    let points = coords.points().collect::<Vec<_>>();
                    assert!(
                        points
                            .iter()
                            .all(|p| p.z().is_none() && p.x.fract() == 0.0 && p.y.fract() == 0.0)
                    );
                    points
                        .array_windows()
                        .map(|[a, b]| a.x * b.y - a.y * b.x)
                        .sum::<f64>()
                        .abs()
                })
                .collect::<Vec<_>>()
        })
        .collect::<Vec<_>>();
    ring_areas.sort_unstable_by_key(Vec::len);
    assert_eq!(ring_areas, [vec![8.0], vec![200.0, 64.0]]);
}

#[test]
fn chart_grid_selects_two_overlapping_slanted_shells_jointly() {
    let domain =
        crate::geometry::TopologyDomain::Chart(crate::geographic::GeographicFrame::crs84());
    let model = crate::crs::metric_model(Some("OGC:CRS84")).unwrap();
    let metric = crate::crs::GeodesicMetric::from_model(&model).unwrap();
    let access = || Ok(&metric);
    let context = SourceArcContext::new(domain, Some(&access));
    let left = "POLYGON((0.25 0.25,8.25 0.25,0.25 8.25,0.25 0.25))";
    let right = "POLYGON((2.25 2.25,10.25 2.25,2.25 10.25,2.25 2.25))";
    let reversed = "POLYGON((2.25 2.25,2.25 10.25,10.25 2.25,2.25 2.25))";
    for pair in [[left, right], [reversed, left]] {
        let input = rows(pair.into_iter().map(parse).collect(), &[]);
        for (op, twice_area) in [(OverlayOp::Intersection, 16.0), (OverlayOp::Union, 112.0)] {
            let mut work = GridWork::new("Chart separate source shell winding", 200_000);
            let Shape::Polygon(result) = ready(
                GeographicGrid {
                    size: (1.0, 1.0),
                    origin: (0.0, 0.0),
                    context: &context,
                    work: &mut work,
                }
                .aggregate(&input, op)
                .unwrap(),
            ) else {
                panic!("the selected faces form one polygon");
            };
            assert_eq!(result.rings().len(), 1);
            let points = result
                .shell()
                .unwrap()
                .coords()
                .points()
                .collect::<Vec<_>>();
            assert!(
                points
                    .iter()
                    .all(|p| p.x.fract() == 0.0 && p.y.fract() == 0.0)
            );
            assert_eq!(
                points
                    .array_windows()
                    .map(|[a, b]| a.x * b.y - a.y * b.x)
                    .sum::<f64>()
                    .abs(),
                twice_area
            );
        }
    }
}

#[test]
fn chart_grid_selects_overlapping_rectangles_and_separate_xor_components() {
    let domain =
        crate::geometry::TopologyDomain::Chart(crate::geographic::GeographicFrame::crs84());
    let model = crate::crs::metric_model(Some("OGC:CRS84")).unwrap();
    let metric = crate::crs::GeodesicMetric::from_model(&model).unwrap();
    let access = || Ok(&metric);
    let context = SourceArcContext::new(domain, Some(&access));
    let doubled_area = |polygon: &crate::geometry::Polygon| {
        assert_eq!(polygon.rings().len(), 1);
        let points = polygon
            .shell()
            .unwrap()
            .coords()
            .points()
            .collect::<Vec<_>>();
        points
            .array_windows()
            .map(|[a, b]| a.x * b.y - a.y * b.x)
            .sum::<f64>()
            .abs()
    };
    let left = "POLYGON((0.25 0.25,4.25 0.25,4.25 4.25,0.25 4.25,0.25 0.25))";
    let right = "POLYGON((2.25 2.25,6.25 2.25,6.25 6.25,2.25 6.25,2.25 2.25))";
    for words in [[left, right], [right, left]] {
        let input = rows(words.into_iter().map(parse).collect(), &[]);
        let mut work = GridWork::new("Chart ordered rectangular arrangements", 100_000);
        let mut grid = GeographicGrid {
            size: (1.0, 1.0),
            origin: (0.0, 0.0),
            context: &context,
            work: &mut work,
        };
        for (op, area) in [(OverlayOp::Intersection, 8.0), (OverlayOp::Union, 56.0)] {
            let Shape::Polygon(polygon) = ready(grid.aggregate(&input, op).unwrap()) else {
                panic!("the selected open faces form one polygon");
            };
            assert_eq!(doubled_area(&polygon), area);
        }
        let Shape::MultiPolygon(xor) = ready(
            grid.aggregate(&input, OverlayOp::SymmetricDifference)
                .unwrap(),
        ) else {
            panic!("point-touching open faces must publish as distinct components");
        };
        assert_eq!(xor.iter().map(doubled_area).collect::<Vec<_>>(), [
            24.0, 24.0
        ]);
    }
}

#[test]
fn chart_grid_selects_shared_edge_and_both_adjacent_faces() {
    let domain =
        crate::geometry::TopologyDomain::Chart(crate::geographic::GeographicFrame::crs84());
    let model = crate::crs::metric_model(Some("OGC:CRS84")).unwrap();
    let metric = crate::crs::GeodesicMetric::from_model(&model).unwrap();
    let access = || Ok(&metric);
    let context = SourceArcContext::new(domain, Some(&access));
    for words in [
        [
            "POLYGON((0.25 0.25,3.25 0.25,3.25 4.25,0.25 4.25,0.25 0.25))",
            "POLYGON((3.25 0.25,6.25 0.25,6.25 4.25,3.25 4.25,3.25 0.25))",
        ],
        [
            "POLYGON((3.25 0.25,3.25 4.25,6.25 4.25,6.25 0.25,3.25 0.25))",
            "POLYGON((0.25 0.25,0.25 4.25,3.25 4.25,3.25 0.25,0.25 0.25))",
        ],
    ] {
        let input = rows(words.into_iter().map(parse).collect(), &[]);
        let mut work = GridWork::new("Chart adjacent area faces", 100_000);
        let mut grid = GeographicGrid {
            size: (1.0, 1.0),
            origin: (0.0, 0.0),
            context: &context,
            work: &mut work,
        };
        let Shape::LineString(common) =
            ready(grid.aggregate(&input, OverlayOp::Intersection).unwrap())
        else {
            panic!("the adjacent regions share an edge but no open face");
        };
        let mut points = common.points().map(|p| (p.x, p.y)).collect::<Vec<_>>();
        points.sort_unstable_by(|a, b| a.1.total_cmp(&b.1));
        assert_eq!(points, [(3.0, 0.0), (3.0, 4.0)]);
        let Shape::Polygon(union) = ready(grid.aggregate(&input, OverlayOp::Union).unwrap()) else {
            panic!("the selected adjacent faces form one polygon");
        };
        assert_eq!(union.rings().len(), 1);
        let ring = union.shell().unwrap();
        let points = ring.coords().points().collect::<Vec<_>>();
        let area: f64 = points
            .array_windows()
            .map(|[a, b]| a.x * b.y - a.y * b.x)
            .sum();
        assert_eq!(area.abs(), 48.0);
    }
}

#[test]
fn chart_grid_selects_single_slanted_shell_without_arbitrary_collapse() {
    let domain =
        crate::geometry::TopologyDomain::Chart(crate::geographic::GeographicFrame::crs84());
    let model = crate::crs::metric_model(Some("OGC:CRS84")).unwrap();
    let metric = crate::crs::GeodesicMetric::from_model(&model).unwrap();
    let access = || Ok(&metric);
    let context = SourceArcContext::new(domain, Some(&access));
    let run = |shell: &str, point: &str, swap, operation, budget| {
        let mut shapes = vec![parse(shell), parse(point)];
        if swap {
            shapes.swap(0, 1);
        }
        let mut work = GridWork::new("Chart slanted shell", budget);
        GeographicGrid {
            size: (1.0, 1.0),
            origin: (0.0, 0.0),
            context: &context,
            work: &mut work,
        }
        .aggregate(&rows(shapes, &[]), operation)
    };
    let shell = "POLYGON((0.25 0.25,6.25 0.25,0.25 4.25,0.25 0.25))";
    let reversed = "POLYGON((0.25 0.25,0.25 4.25,6.25 0.25,0.25 0.25))";
    let point = "POINT(1.25 1.25)";
    assert!(matches!(
        run(shell, point, false, OverlayOp::Union, 40)
            .unwrap_err()
            .kind(),
        crate::error::ErrorKind::Geometry(
            crate::geometry::GeometryErrorKind::GeographicGridWorkLimit { .. }
        )
    ));
    for (shell, swap) in [(shell, false), (reversed, true)] {
        let Shape::Polygon(area) =
            ready(run(shell, point, swap, OverlayOp::Union, 100_000).unwrap())
        else {
            panic!("an occupied face must survive the slanted boundary");
        };
        assert_eq!(area.rings().len(), 1);
        let mut corners = area
            .shell()
            .unwrap()
            .coords()
            .points()
            .skip(1)
            .map(|p| (p.x, p.y))
            .collect::<Vec<_>>();
        corners.sort_unstable_by(|a, b| a.0.total_cmp(&b.0).then(a.1.total_cmp(&b.1)));
        assert_eq!(corners, [(0.0, 0.0), (0.0, 4.0), (6.0, 0.0)]);
        assert_eq!(
            ready(run(shell, point, swap, OverlayOp::Intersection, 100_000).unwrap()),
            parse("POINT(1 1)")
        );
        assert!(
            ready(
                run(
                    shell,
                    "POINT(5.25 3.25)",
                    swap,
                    OverlayOp::Intersection,
                    100_000
                )
                .unwrap()
            )
            .is_empty()
        );
    }
    let chamfer = "POLYGON((0.125 0.25,0.25 0.125,6.25 0.125,0.125 4.25,0.125 0.25))";
    let Shape::Polygon(surviving) =
        ready(run(chamfer, point, false, OverlayOp::Union, 100_000).unwrap())
    else {
        panic!("a forced zero-length ring edge must not erase its surviving occupied piece");
    };
    assert_eq!(surviving.rings().len(), 1);
    let mut sites = surviving
        .shell()
        .unwrap()
        .coords()
        .points()
        .skip(1)
        .map(|p| (p.x, p.y))
        .collect::<Vec<_>>();
    sites.sort_unstable_by(|a, b| a.0.total_cmp(&b.0).then(a.1.total_cmp(&b.1)));
    assert_eq!(sites, [(0.0, 0.0), (0.0, 4.0), (6.0, 0.0)]);
    let flattened = "POLYGON((0.25 0.125,3.25 0.375,6.25 0.125,0.25 0.125))";
    assert_eq!(
        ready(run(flattened, point, false, OverlayOp::Union, 100_000).unwrap()),
        parse("POINT(1 1)")
    );
}

#[test]
fn chart_grid_does_not_publish_a_forced_hole_as_a_line_waypoint() {
    use crate::geometry::types::SurfaceSide;

    let frame = crate::geographic::GeographicFrame::crs84();
    let model = crate::crs::metric_model(Some("OGC:CRS84")).unwrap();
    let metric = crate::crs::GeodesicMetric::from_model(&model).unwrap();
    let access = || Ok(&metric);
    let context =
        SourceArcContext::new(crate::geometry::TopologyDomain::Chart(frame), Some(&access));
    let polygon = "POLYGON((0.125 0.125,8.125 0.125,8.125 8.125,0.125 8.125,0.125 0.125),(3.125 3.25,3.375 3.25,3.25 3.375,3.125 3.25))";
    let touching = "POLYGON((0.125 0.125,8.125 0.125,8.125 8.125,0.125 8.125,0.125 0.125),(0.125 0.25,0.375 0.25,0.25 0.375,0.125 0.25))";
    // This line visits the dead hole's cell, but misses the original hole.
    // Treating the dead literal as a mark would insert (3,3) into its word.
    let line = "LINESTRING(1.25 1,5.25 5)";
    let reversed = "LINESTRING(5.25 5,1.25 1)";
    let run = |pair: [&str; 2], op| {
        let input = rows(pair.into_iter().map(parse).collect(), &[]);
        let mut work = GridWork::new("Chart forced interior hole", 200_000);
        GeographicGrid {
            size: (1.0, 1.0),
            origin: (0.0, 0.0),
            context: &context,
            work: &mut work,
        }
        .aggregate(&input, op)
        .unwrap()
    };
    for pair in [[polygon, line], [reversed, polygon]] {
        let Shape::Polygon(area) = ready(run(pair, OverlayOp::Union)) else {
            panic!("the surviving shell absorbs the interior line");
        };
        assert_eq!(area.rings().len(), 1);
        let Shape::LineString(path) = ready(run(pair, OverlayOp::Intersection)) else {
            panic!("the independent line remains supported by the area");
        };
        let mut sites = path
            .points()
            .map(|point| (point.x, point.y))
            .collect::<Vec<_>>();
        sites.sort_unstable_by(|a, b| a.0.total_cmp(&b.0));
        assert_eq!(sites, [(1.0, 1.0), (5.0, 5.0)]);
    }
    let domain = crate::geometry::TopologyDomain::Chart(frame);
    let ordinary = |parts: &[Shape], op| {
        overlay_all_with_metric(
            parts,
            domain,
            op,
            crate::geometry::Strictness::Strict,
            &access,
        )
        .unwrap()
    };
    let area = parse(touching);
    let wire = parse(line);
    assert!(
        ordinary(
            &[area.clone(), parse("POINT(0.25 0.28125)")],
            OverlayOp::Intersection
        )
        .is_empty()
    );
    assert!(
        !ordinary(
            &[area.clone(), parse("POINT(0.25 0.1875)")],
            OverlayOp::Intersection
        )
        .is_empty()
    );
    assert!(
        ordinary(
            &[
                ordinary(&[area, wire.clone()], OverlayOp::Intersection),
                wire
            ],
            OverlayOp::SymmetricDifference
        )
        .is_empty()
    );
    for pair in [[touching, line], [reversed, touching]] {
        let union = ready(run(pair, OverlayOp::Union));
        let shell = parse("POLYGON((0 0,8 0,8 8,0 8,0 0))");
        assert!(ordinary(&[union, shell], OverlayOp::SymmetricDifference).is_empty());
        let selected = ready(run(pair, OverlayOp::Intersection));
        let Shape::LineString(path) = &selected else {
            panic!("line survives")
        };
        assert_eq!(path.points().count(), 2);
        assert!(
            ordinary(
                &[selected, parse("LINESTRING(1 1,5 5)")],
                OverlayOp::SymmetricDifference
            )
            .is_empty()
        );
    }
    // Both proper crossings on the west shell edge map to its
    // mandatory south endpoint; the complete exclusion fits that cell.
    let crossing = "POLYGON((0.125 0.125,8.125 0.125,8.125 8.125,0.125 8.125,0.125 0.125),(0.0625 0.25,0.375 0.25,0.25 0.375,0.0625 0.25))";
    // Ordinary Chart sees the clipped exclusion before grid retirement.
    let ordinary_crossing = ordinary(&[parse(crossing), parse(line)], OverlayOp::Union);
    assert!(
        ordinary(
            &[ordinary_crossing.clone(), parse("POINT(1 2)")],
            OverlayOp::Intersection
        )
        .any_point(|p| p.x == 1. && p.y == 2.)
    );
    assert!(
        ordinary(
            &[ordinary_crossing, parse("POINT(10 5)")],
            OverlayOp::Intersection
        )
        .is_empty()
    );
    for pair in [[crossing, line], [line, crossing]] {
        let union = ready(run(pair, OverlayOp::Union));
        let shell = parse("POLYGON((0 0,8 0,8 8,0 8,0 0))");
        assert!(ordinary(&[union, shell], OverlayOp::SymmetricDifference).is_empty());
        let selected = ready(run(pair, OverlayOp::Intersection));
        assert_eq!(selected, parse("LINESTRING(1 1,5 5)"));
    }
    let Shape::Polygon(measured) = parse(
        "POLYGON ZM((0.125 0.125 11 101,8.125 0.125 12 102,8.125 8.125 13 103,0.125 8.125 14 104,0.125 0.125 11 101),(0.0625 0.25 900 700,0.375 0.25 900 700,0.25 0.375 900 700,0.0625 0.25 900 700))",
    ) else {
        unreachable!()
    };
    let directed = Shape::Polygon(
        measured
            .with_surface_sides(vec![SurfaceSide::Left, SurfaceSide::Right])
            .unwrap(),
    );
    let wire = parse("LINESTRING ZM(1.25 1 31 301,5.25 5 35 305)");
    let run_directed = |parts, op| {
        let mut work = GridWork::new("Chart confined transverse exclusion", 200_000);
        ready(
            GeographicGrid {
                size: (1., 1.),
                origin: (0., 0.),
                context: &context,
                work: &mut work,
            }
            .aggregate(&rows(parts, &[]), op)
            .unwrap(),
        )
    };
    for (area, line) in [
        (directed.clone(), wire.clone()),
        (directed.reverse().unwrap(), wire.reverse().unwrap()),
    ] {
        let union = run_directed(vec![line.clone(), area.clone()], OverlayOp::Union);
        let Shape::Polygon(polygon) = &union else {
            panic!("expected surviving shell: {union:?}")
        };
        assert_eq!(polygon.rings().len(), 1);
        assert_eq!(
            ordinary(&[union, parse("POINT(0 0)")], OverlayOp::Intersection),
            parse("POINT ZM(0 0 11 101)")
        );
        let hit = run_directed(vec![area, line], OverlayOp::Intersection);
        assert_eq!(
            ordinary(&[hit, parse("POINT(1 1)")], OverlayOp::Intersection),
            parse("POINT ZM(1 1 31 301)")
        );
    }
}

#[test]
fn chart_grid_withdraws_a_measured_hole_but_retains_coalesced_shell_records() {
    let frame = crate::geographic::GeographicFrame::crs84();
    let context = SourceArcContext::<crate::crs::GeodesicMetric>::new(
        crate::geometry::TopologyDomain::Chart(frame),
        None,
    );
    let run = |shapes, op| {
        let input = rows(shapes, &[]);
        let mut work = GridWork::new("Chart measured hole withdrawal", 300_000);
        ready(
            GeographicGrid {
                size: (1.0, 1.0),
                origin: (0.0, 0.0),
                context: &context,
                work: &mut work,
            }
            .aggregate(&input, op)
            .unwrap(),
        )
    };
    let corner = parse("POINT ZM(0.125 0.125 90 100)");
    let detached = parse("POINT ZM(9 3 111 333)");
    for (reverse, m) in [(false, 100), (true, 100), (false, 200), (true, 200)] {
        let shell = if reverse {
            format!(
                "(0.125 0.125 10 100,0.125 8.125 80 100,8.125 8.125 70 100,8.125 0.125 60 100,0.375 0.125 20 {m},0.125 0.125 10 100)"
            )
        } else {
            format!(
                "(0.125 0.125 10 100,0.375 0.125 20 {m},8.125 0.125 60 100,8.125 8.125 70 100,0.125 8.125 80 100,0.125 0.125 10 100)"
            )
        };
        let hole = if reverse {
            "(3.125 3.25 900 700,3.25 3.375 901 701,3.375 3.25 902 702,3.125 3.25 900 700)"
        } else {
            "(3.125 3.25 900 700,3.375 3.25 902 702,3.25 3.375 901 701,3.125 3.25 900 700)"
        };
        let area = parse(&format!("POLYGON ZM({shell},{hole})"));
        let in_withdrawn_cell = parse("POINT ZM(3 3 222 444)");
        // The original hole appears in the input to this operation.
        // Its withdrawn records must not vote even though a real point
        // already owns the same selected literal site.
        assert_eq!(
            run(
                vec![in_withdrawn_cell.clone(), area.clone()],
                OverlayOp::Intersection
            ),
            in_withdrawn_cell
        );
        let line = parse(if reverse {
            "LINESTRING ZM(5.25 5 60 30,1.25 1 40 10)"
        } else {
            "LINESTRING ZM(1.25 1 40 10,5.25 5 60 30)"
        });
        let mut pair = vec![area, line];
        if reverse {
            pair.reverse();
        }
        let Shape::LineString(inside) = run(pair.clone(), OverlayOp::Intersection) else {
            panic!("the withdrawn hole must not carve the line or become its waypoint");
        };
        let mut ports = inside
            .points()
            .map(|p| (p.x, p.y, p.z(), p.m()))
            .collect::<Vec<_>>();
        ports.sort_unstable_by(|a, b| a.0.total_cmp(&b.0));
        assert_eq!(ports, [
            (1.0, 1.0, Some(40.0), Some(10.0)),
            (5.0, 5.0, Some(60.0), Some(30.0))
        ]);

        pair.extend([corner.clone(), detached.clone()]);
        if reverse {
            pair.rotate_right(2);
        }
        let Shape::GeometryCollection(union) = run(pair, OverlayOp::Union) else {
            panic!("the remaining occupied shell and its detached point must survive");
        };
        assert_eq!(union.iter().count(), 2);
        assert!(union.iter().any(|p| p == &detached));
        let area = union
            .iter()
            .find(|p| matches!(p, Shape::Polygon(_)))
            .unwrap();
        let Shape::Polygon(polygon) = area else {
            unreachable!()
        };
        assert_eq!(polygon.rings().len(), 1);
        let mut ports = polygon
            .shell()
            .unwrap()
            .coords()
            .points()
            .skip(1)
            .map(|p| (p.x, p.y, p.z(), p.m()))
            .collect::<Vec<_>>();
        ports.sort_unstable_by(|a, b| a.0.total_cmp(&b.0).then(a.1.total_cmp(&b.1)));
        let retained_m = (m == 100).then_some(100.0);
        // Both original endpoints of the collapsed shell edge remain;
        // closure does not create another copy of its first vertex.
        assert_eq!(ports, [
            (0.0, 0.0, Some(40.0), retained_m),
            (0.0, 8.0, Some(80.0), retained_m),
            (8.0, 0.0, Some(60.0), retained_m),
            (8.0, 8.0, Some(70.0), retained_m)
        ]);
        let readback = run(
            vec![area.clone(), parse("POINT(0 0)")],
            OverlayOp::Intersection,
        );
        assert_eq!(
            readback,
            if m == 100 {
                parse("POINT ZM(0 0 40 100)")
            } else {
                parse("POINT Z(0 0 40)")
            }
        );
        assert_eq!(
            run(
                vec![in_withdrawn_cell.clone(), area.clone()],
                OverlayOp::Intersection
            ),
            in_withdrawn_cell
        );
        assert!(
            run(
                vec![detached.clone(), area.clone()],
                OverlayOp::Intersection
            )
            .is_empty()
        );
    }
}

#[test]
fn chart_grid_selects_line_through_shell_and_hole_without_splitting_area() {
    let domain =
        crate::geometry::TopologyDomain::Chart(crate::geographic::GeographicFrame::crs84());
    let model = crate::crs::metric_model(Some("OGC:CRS84")).unwrap();
    let metric = crate::crs::GeodesicMetric::from_model(&model).unwrap();
    let access = || Ok(&metric);
    let context = SourceArcContext::new(domain, Some(&access));
    let polygon = "POLYGON((0.25 0.25,8.25 0.25,8.25 8.25,0.25 8.25,0.25 0.25),(2.25 2.25,6.25 2.25,6.25 6.25,2.25 6.25,2.25 2.25))";
    let line = "LINESTRING(-2.75 4.25,11.25 4.25)";
    let reversed = "LINESTRING(11.25 4.25,-2.75 4.25)";
    let interval = |line: &crate::geometry::LineSeq| {
        let points = line.points().collect::<Vec<_>>();
        assert!(points.iter().all(|p| p.y == 4.0));
        let a = points[0].x;
        let b = points.last().unwrap().x;
        [a.min(b), a.max(b)]
    };
    let sorted = |mut intervals: Vec<[f64; 2]>| {
        intervals.sort_unstable_by(|a, b| a[0].total_cmp(&b[0]));
        intervals
    };
    for words in [[polygon, line], [reversed, polygon]] {
        let input = rows(words.into_iter().map(parse).collect(), &[]);
        let run = |op, budget| {
            let mut work = GridWork::new("Chart line across polygon and hole", budget);
            GeographicGrid {
                size: (1.0, 1.0),
                origin: (0.0, 0.0),
                context: &context,
                work: &mut work,
            }
            .aggregate(&input, op)
        };
        assert!(matches!(
            run(OverlayOp::Union, 40).unwrap_err().kind(),
            crate::error::ErrorKind::Geometry(
                crate::geometry::GeometryErrorKind::GeographicGridWorkLimit { .. }
            )
        ));
        let Shape::MultiLineString(inside) = ready(run(OverlayOp::Intersection, 200_000).unwrap())
        else {
            panic!("only the two line pieces in occupied area belong to the intersection");
        };
        assert_eq!(sorted(inside.iter().map(interval).collect()), [
            [0.0, 2.0],
            [6.0, 8.0]
        ]);
        let Shape::GeometryCollection(union) = ready(run(OverlayOp::Union, 200_000).unwrap())
        else {
            panic!("the union must retain area and the uncovered line pieces");
        };
        assert_eq!(
            union
                .iter()
                .filter(
                    |part| matches!(part, Shape::Polygon(polygon) if polygon.rings().len() == 2)
                )
                .count(),
            1
        );
        let outside = union
            .iter()
            .filter_map(as_line_string)
            .map(interval)
            .collect();
        assert_eq!(sorted(outside), [[-3.0, 0.0], [2.0, 6.0], [8.0, 11.0]]);
    }
}

#[test]
fn chart_grid_uses_native_grad_limits_and_physical_surface_side() {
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
    let sphere = geographiclib_rs::Geodesic::new(6_371_000.0, 0.0);
    let metric = crate::crs::EllipsoidMetric::for_geodesic_at_frame(&sphere, 0, frame);
    let access = || Ok(&metric);
    let context = SourceArcContext::new(TopologyDomain::Chart(frame), Some(&access));
    let run = |shapes, op, budget| {
        let mut work = GridWork::new("native angular Chart proof", budget);
        GeographicGrid {
            size: (1., 1.),
            origin: (0.25, 0.25),
            context: &context,
            work: &mut work,
        }
        .aggregate(&rows(shapes, &[]), op)
    };
    let Shape::Polygon(raw) = parse(
        "POLYGON ZM((185.125 91.125 10 100,195.125 91.125 30 100,195.125 98.125 30 100,185.125 98.125 10 100,185.125 91.125 10 100))",
    ) else {
        unreachable!()
    };
    let surface = |side| {
        Shape::Polygon(Polygon::surface(
            SurfaceRing::new(raw.shell().unwrap().clone(), side),
            Vec::new(),
        ))
    };
    let disk = surface(SurfaceSide::Right);
    let complement = surface(SurfaceSide::Left);
    let collect = |shape| {
        let Shape::LineString(line) = shape else {
            panic!("expected native clipped interval");
        };
        let mut ports = line.points().collect::<Vec<_>>();
        ports.sort_unstable_by(|a, b| a.x.total_cmp(&b.x));
        assert_eq!(ports.len(), 2);
        for (port, (x, z)) in ports.into_iter().zip([(185.25, 25.0), (195.25, 75.0)]) {
            assert_eq!((port.x, port.y, port.m()), (x, 94.25, Some(100.0)));
            assert!((port.z().unwrap() - z).abs() < 1e-9, "{port:?}");
        }
    };
    let line = parse("LINESTRING ZM(180.125 94.375 0 100,198.375 94.375 146 100)");
    let reverse = parse("LINESTRING ZM(198.375 94.375 146 100,180.125 94.375 0 100)");
    collect(ready(
        run(
            vec![disk.clone(), line.clone()],
            OverlayOp::Intersection,
            500_000,
        )
        .unwrap(),
    ));
    let mut work = GridWork::new("native angular Chart scalar", 500_000);
    let binary = ready(
        GeographicGrid {
            size: (1., 1.),
            origin: (0.25, 0.25),
            context: &context,
            work: &mut work,
        }
        .binary(
            Column::Scalar((&reverse).into()),
            Column::Scalar((&disk).into()),
            OverlayOp::Intersection,
        )
        .unwrap(),
    );
    collect(binary.into_iter().next().flatten().unwrap());
    let selected = ready(run(vec![complement], OverlayOp::Union, 500_000).unwrap());
    assert!(
        ready(
            run(
                vec![selected.clone(), parse("POINT(190.25 94.25)")],
                OverlayOp::Intersection,
                500_000
            )
            .unwrap()
        )
        .is_empty()
    );
    assert_eq!(
        ready(
            run(
                vec![selected, parse("POINT(170.25 94.25)")],
                OverlayOp::Intersection,
                500_000
            )
            .unwrap()
        ),
        parse("POINT(170.25 94.25)")
    );
    let polar = parse("LINESTRING ZM(190 99 0 100,190 100 20 100)");
    let pole_alias = parse("POINT(-37 100)");
    let hit = overlay_all_with_metric(
        &[polar.clone(), pole_alias],
        TopologyDomain::Chart(frame),
        OverlayOp::Intersection,
        crate::geometry::Strictness::Lenient,
        &access,
    )
    .unwrap();
    let Shape::Point(hit) = hit else {
        panic!("longitude does not distinguish native pole aliases")
    };
    assert_eq!((hit.y, hit.z()), (100., Some(20.)));
    // No pole spelling has an on-grid latitude: longitude aliases
    // cannot turn 100.25 into 100 in this north-positive grad frame.
    assert_eq!(frame.pole(), 100.);
    let grid = PlanarGrid::new((1., 1.), (0.25, 0.25));
    for (original, expected) in [(99., 99.25), (100., 100.25)] {
        let literal = grid
            .axis_literal_with_work(
                1,
                &ExactRational::from_f64(original),
                &mut crate::work::Unmetered,
            )
            .unwrap();
        assert_eq!(literal, expected);
    }
    let invalid = parse("POINT(190.25 100.25)");
    crate::geographic::ScalarGeographicView::try_new(frame, &invalid).unwrap_err();
    let outcome = run(vec![disk.clone(), polar], OverlayOp::Union, 500_000).unwrap();
    assert!(
        matches!(outcome, GridOutcome::Incompatible(0)),
        "{outcome:?}"
    );
    assert!(matches!(
        run(vec![disk, line], OverlayOp::Intersection, 30)
            .unwrap_err()
            .kind(),
        crate::error::ErrorKind::Geometry(GeometryErrorKind::GeographicGridWorkLimit { .. })
    ));
}

#[test]
fn chart_grid_wraps_rotated_grad_fields_on_the_signed_native_lattice() {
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
    let sphere = geographiclib_rs::Geodesic::new(6_371_000., 0.);
    let metric = crate::crs::EllipsoidMetric::for_geodesic_at_frame(&sphere, 0, frame);
    let access = || Ok(&metric);
    let context = SourceArcContext::new(TopologyDomain::Chart(frame), Some(&access));
    let run = |shapes, op, size, origin| {
        let mut work = GridWork::new("native grad wrapped Chart fields", 500_000);
        GeographicGrid {
            size,
            origin,
            context: &context,
            work: &mut work,
        }
        .aggregate(&rows(shapes, &[]), op)
        .unwrap()
    };
    let unit = (1., 1.);
    let unit_origin = (0., 0.25);
    let asymmetric = (7., 1.);
    let shifted = (-200., 0.25);
    let detached = parse("POINT ZM(0 2 99 200)");
    for reverse in [false, true] {
        let raw = parse(if reverse {
            "POLYGON ZM((183.75 -9.875 10 100,183.75 9.875 10 100,-183.75 9.875 50 100,-183.75 -9.875 50 100,183.75 -9.875 10 100))"
        } else {
            "POLYGON ZM((183.75 -9.875 10 100,-183.75 -9.875 50 100,-183.75 9.875 50 100,183.75 9.875 10 100,183.75 -9.875 10 100))"
        });
        let Shape::Polygon(raw) = raw else {
            unreachable!()
        };
        let area = Shape::Polygon(Polygon::surface(
            SurfaceRing::new(
                raw.shell().unwrap().clone(),
                if reverse {
                    SurfaceSide::Left
                } else {
                    SurfaceSide::Right
                },
            ),
            Vec::new(),
        ));
        let line = parse(if reverse {
            "LINESTRING ZM(-176.875 4.375 370 100,176.875 4.375 0 100)"
        } else {
            "LINESTRING ZM(176.875 4.375 0 100,-176.875 4.375 370 100)"
        });
        let pair = if reverse {
            vec![line, area.clone()]
        } else {
            vec![area.clone(), line]
        };
        let Shape::LineString(hit) = ready(run(
            pair.clone(),
            OverlayOp::Intersection,
            asymmetric,
            shifted,
        )) else {
            panic!("expected the clipped wrapped original line");
        };
        let mut points = hit.points().collect::<Vec<_>>();
        points.sort_unstable_by(|a, b| a.x.total_cmp(&b.x));
        assert_eq!(points.len(), 2);
        // Original crossings are 6.875 and 39.375 grads from the
        // source start (+8 Z/grad), not distances on the snapped chord.
        for (p, (x, z)) in points.into_iter().zip([(-186., 182.5), (185., 32.5)]) {
            assert_eq!((p.x, p.y, p.m()), (x, 4.25, Some(100.)));
            assert!((p.z().unwrap() - z).abs() < 1e-9, "{p:?}");
        }
        let mut with_prime = pair;
        with_prime.push(detached.clone()); // A real source at the preferred cut forces another.
        let Shape::GeometryCollection(union) =
            ready(run(with_prime, OverlayOp::Union, asymmetric, shifted))
        else {
            panic!("expected the wrapped polygon and detached members");
        };
        let polygon = union
            .iter()
            .find(|part| matches!(part, Shape::Polygon(_)))
            .unwrap();
        let Shape::Polygon(area_output) = polygon else {
            unreachable!()
        };
        assert!(
            area_output
                .shell()
                .unwrap()
                .coords()
                .points()
                .all(|p| p.x == 185.0 || p.x == -186.0)
        );
        assert!(
            union
                .iter()
                .any(|part| part == &parse("POINT ZM(3 2.25 99 200)"))
        );
        let seam = parse(if reverse {
            "POINT ZM(-200 9.875 90 100)"
        } else {
            "POINT ZM(200 9.875 90 100)"
        });
        // In the original lift the top rim spans 183.75..216.25;
        // the seam is its true midpoint, independent of traversal.
        // The snapped lift is 185..214 and the canonical seam literal
        // splits it into ordinary short links of 15 and 14 grads.
        let ordinary = |parts: &[Shape], op| {
            overlay_all_with_metric(
                parts,
                TopologyDomain::Chart(frame),
                op,
                crate::geometry::Strictness::Lenient,
                &access,
            )
            .unwrap()
        };
        let intersection = OverlayOp::Intersection;
        let union = OverlayOp::Union;
        let left = if reverse {
            SurfaceSide::Left
        } else {
            SurfaceSide::Right
        };
        let right = if reverse {
            SurfaceSide::Right
        } else {
            SurfaceSide::Left
        };
        let Shape::Polygon(rim) = &area else {
            unreachable!()
        };
        for (side, backing_side) in [(left, SurfaceSide::Right), (right, SurfaceSide::Left)] {
            let area = Shape::Polygon(Polygon::surface(
                SurfaceRing::new(rim.shell().unwrap().clone(), side),
                Vec::new(),
            ));
            for (stored, x) in [(-200., -200.), (200., 199.)] {
                let root = parse(&format!("POINT ZM({stored} 9.875 90 100)"));
                assert!(matches!(&root, Shape::Point(p) if p.x == stored));
                assert_eq!(
                    ordinary(&[area.clone(), root.clone()], intersection),
                    parse("POINT ZM(-200 9.875 60 100)")
                );
                let Shape::Polygon(backing) = parse(&format!(
                    "POLYGON((185 -9.75,-186 -9.75,-186 10.25,{x} 10.25,185 10.25,185 -9.75))"
                )) else {
                    unreachable!()
                };
                let backing = Shape::Polygon(Polygon::surface(
                    SurfaceRing::new(backing.shell().unwrap().clone(), backing_side),
                    Vec::new(),
                ));
                let expected = parse(&format!("POINT ZM({x} 10.25 60 100)"));
                let pair = if reverse {
                    vec![root, area.clone()]
                } else {
                    vec![area.clone(), root]
                };
                assert_eq!(
                    ready(run(pair.clone(), intersection, asymmetric, shifted)),
                    expected
                );
                let selected = ready(run(pair, union, asymmetric, shifted));
                assert!(
                    ordinary(&[selected.clone(), backing], OverlayOp::SymmetricDifference)
                        .is_empty()
                );
                assert_eq!(
                    ordinary(
                        &[selected.clone(), parse(&format!("POINT({x} 10.25)"))],
                        intersection
                    ),
                    expected
                );
                let Shape::Polygon(polygon) = selected else {
                    panic!("expected a single wrapped surface");
                };
                let ports = polygon
                    .shell()
                    .unwrap()
                    .coords()
                    .points()
                    .skip(1)
                    .collect::<Vec<_>>();
                assert_eq!(ports.len(), 5);
                let anchors = ports
                    .iter()
                    .filter(|p| p.x.abs() > 190.)
                    .collect::<Vec<_>>();
                assert_eq!(anchors.len(), 1);
                assert_eq!((anchors[0].x, anchors[0].y), (x, 10.25));
            }
            // Adjacent distinct original rim clocks cannot borrow
            // one another's authority merely because both pin to +199.
            let coincident = parse("MULTIPOINT ZM((199 9.875 77 100),(200 9.875 90 100))");
            assert!(matches!(
                run(vec![area.clone(), coincident], union, asymmetric, shifted),
                GridOutcome::Unresolved(0)
            ));
            let unrelated = parse("POINT ZM(200 10.375 90 100)");
            assert!(matches!(
                run(vec![area, unrelated], union, asymmetric, shifted),
                GridOutcome::Unresolved(0)
            ));
        }
        let result = ready(run(
            vec![detached.clone(), area, seam],
            OverlayOp::Union,
            unit,
            unit_origin,
        ));
        let Shape::GeometryCollection(parts) = result else {
            panic!("expected a genuinely marked wrapped area");
        };
        let area = parts
            .iter()
            .find(|part| matches!(part, Shape::Polygon(_)))
            .unwrap();
        let probe = parse("POINT(200 10.25)");
        assert_eq!(
            ready(run(
                vec![area.clone(), probe],
                OverlayOp::Intersection,
                unit,
                unit_origin
            )),
            parse("POINT ZM(-200 10.25 60 100)")
        );
        assert!(
            ready(run(
                vec![area.clone(), detached.clone()],
                OverlayOp::Intersection,
                unit,
                unit_origin
            ))
            .is_empty()
        );
    }
}

#[test]
fn chart_grid_reuses_measured_mixed_rows_without_expanding_shared_occurrences() {
    use crate::geometry::Component;
    let frame = crate::geographic::GeographicFrame::crs84();
    let model = crate::crs::metric_model(Some("OGC:CRS84")).unwrap();
    let metric = crate::crs::GeodesicMetric::from_model(&model).unwrap();
    let access = || Ok(&metric);
    let context =
        SourceArcContext::new(crate::geometry::TopologyDomain::Chart(frame), Some(&access));
    let run = |input, op, budget| {
        let mut work = GridWork::new("Chart mixed collection row", budget);
        GeographicGrid {
            size: (1., 1.),
            origin: (0., 0.),
            context: &context,
            work: &mut work,
        }
        .aggregate(input, op)
    };
    let points = |shape: &Shape| {
        let mut result = Vec::new();
        shape
            .try_for_each_component::<()>(&mut |part| {
                if let Component::Point(p) = part {
                    result.push((p.x, p.y, p.z(), p.m()));
                }
                Ok(())
            })
            .unwrap();
        result.sort_unstable_by(|a, b| a.0.total_cmp(&b.0).then(a.1.total_cmp(&b.1)));
        result
    };
    let source = rows(
        vec![
            parse("POLYGON ZM((0 0 10 100,4 0 10 100,4 4 10 100,0 4 10 100,0 0 10 100))"),
            parse("LINESTRING ZM(8 2 50 500,10 2 70 500)"),
            parse("POINT ZM(12 2 90 700)"),
        ],
        &[],
    );
    let selected = ready(run(&source, OverlayOp::Union, 500_000).unwrap());
    assert!(matches!(&selected, Shape::GeometryCollection(parts) if parts.iter().count()==3));
    let probe = parse("MULTIPOINT((2 2),(9 2),(12 2),(7 2))");
    let empty = parse("POINT ZM EMPTY");
    let missing = rows(vec![selected.clone(), probe.clone(), empty.clone()], &[2]);
    let output = ready(run(&missing, OverlayOp::Intersection, 500_000).unwrap());
    assert_eq!(points(&output), [
        (2., 2., None, None),
        (9., 2., Some(60.), Some(500.)),
        (12., 2., Some(90.), Some(700.))
    ]);
    let present = rows(vec![selected.clone(), empty.clone(), probe], &[]);
    assert_eq!(
        ready(run(&present, OverlayOp::Intersection, 500_000).unwrap()),
        empty
    );

    let shared = |leaf: Shape| {
        let mut owner = Shape::geometry_collection(vec![leaf]).unwrap();
        for _ in 0..usize::BITS {
            owner = Shape::geometry_collection(vec![owner.clone(), owner]).unwrap();
        }
        owner
    };
    let low = shared(parse("POINT ZM(13 2 0 99)"));
    let high = shared(parse("POINT ZM(13 2 90 99)"));
    let collection = Shape::geometry_collection(vec![selected, low.clone(), high, low]).unwrap();
    let grouped = rows(
        vec![
            collection,
            parse("POINT ZM(12 2 10 800)"),
            parse("POINT ZM EMPTY"),
            parse("POINT(90 40)"),
        ],
        &[3],
    );
    let mut work = GridWork::new("Chart mixed dissolve", 500_000);
    let output = ready(
        GeographicGrid {
            size: (1., 1.),
            origin: (0., 0.),
            context: &context,
            work: &mut work,
        }
        .grouped(&grouped, &[17, 17, 24, 42])
        .unwrap(),
    );
    assert_eq!(output.iter().map(|(key, _)| *key).collect::<Vec<_>>(), [
        17, 24
    ]);
    assert_eq!(points(&output[0].1), [
        (12., 2., Some(50.), None),
        (13., 2., Some(30.), Some(99.))
    ]);
    assert_eq!(output[1].1, parse("POINT ZM EMPTY"));
    assert!(matches!(
        run(&grouped, OverlayOp::Union, 200).unwrap_err().kind(),
        crate::error::ErrorKind::Geometry(GeometryErrorKind::GeographicGridWorkLimit { .. })
    ));
}

#[test]
fn chart_grid_selects_measured_shell_and_hole_at_original_crossing_clocks() {
    let domain =
        crate::geometry::TopologyDomain::Chart(crate::geographic::GeographicFrame::crs84());
    let model = crate::crs::metric_model(Some("OGC:CRS84")).unwrap();
    let metric = crate::crs::GeodesicMetric::from_model(&model).unwrap();
    let access = || Ok(&metric);
    let context = SourceArcContext::new(domain, Some(&access));
    let run = |shapes, op| {
        let input = rows(shapes, &[]);
        let mut work = GridWork::new("Chart measured shell and hole", 500_000);
        ready(
            GeographicGrid {
                size: (1.0, 1.0),
                origin: (0.0, 0.0),
                context: &context,
                work: &mut work,
            }
            .aggregate(&input, op)
            .unwrap(),
        )
    };
    let shell = [
        "(0.25 0.25 0 100,8.25 0.25 80 100,8.25 8.25 80 100,0.25 8.25 0 100,0.25 0.25 0 100)",
        "(0.25 0.25 0 100,0.25 8.25 0 100,8.25 8.25 80 100,8.25 0.25 80 100,0.25 0.25 0 100)",
    ];
    let check = |point: crate::geometry::Point, x: f64, z: f64| {
        assert_eq!((point.x, point.y), (x, 4.0));
        assert!((point.z().unwrap() - z).abs() < 1e-10, "{point:?}");
    };
    for (reversed, hole_m) in [(false, 100), (true, 100), (false, 200), (true, 200)] {
        let hole = if reversed {
            format!(
                "(2.25 2.25 20 {hole_m},2.25 6.25 20 {hole_m},6.25 6.25 60 {hole_m},6.25 2.25 60 {hole_m},2.25 2.25 20 {hole_m})"
            )
        } else {
            format!(
                "(2.25 2.25 20 {hole_m},6.25 2.25 60 {hole_m},6.25 6.25 60 {hole_m},2.25 6.25 20 {hole_m},2.25 2.25 20 {hole_m})"
            )
        };
        let polygon = parse(&format!(
            "POLYGON ZM({},{hole})",
            shell[usize::from(reversed)]
        ));
        let line = parse(if reversed {
            "LINESTRING ZM(11.375 4.375 114 100,-2.875 4.375 0 100)"
        } else {
            "LINESTRING ZM(-2.875 4.375 0 100,11.375 4.375 114 100)"
        });
        let mut operands = vec![polygon, line];
        if reversed {
            operands.reverse();
        }
        let Shape::MultiLineString(inside) = run(operands.clone(), OverlayOp::Intersection) else {
            panic!("the line must intersect the two occupied pieces, not the hole");
        };
        let mut intersections = inside
            .iter()
            .flat_map(|line| line.points())
            .collect::<Vec<_>>();
        intersections.sort_unstable_by(|a, b| a.x.total_cmp(&b.x));
        // Original line Z at x=0.25,2.25,6.25,8.25 is 25,41,73,89.
        // Reading the output literals against the drawn chord would
        // give a different answer even though both drawings look alike.
        let expected = [(0.0, 12.5), (2.0, 30.5), (6.0, 66.5), (8.0, 84.5)];
        assert_eq!(intersections.len(), expected.len());
        for (&point, (x, z)) in intersections.iter().zip(expected) {
            check(point, x, z);
            assert_eq!(point.m(), (hole_m == 100).then_some(100.0));
        }
        // This whole member vanishes into the left crossing cell. Its
        // fields are not allowed to vote at that retained boundary port.
        operands.push(parse(
            "LINESTRING ZM(-0.125 4.125 999 999,0.125 4.375 999 999)",
        ));
        // A ring vertex owns one authored record even though its two
        // original directed edges meet at the same selected site.
        operands.push(parse("POINT ZM(0.25 0.25 90 100)"));
        let Shape::GeometryCollection(union) = run(operands, OverlayOp::Union) else {
            panic!("union must retain the polygon and only the uncovered line pieces");
        };
        let mut outside = Vec::new();
        let mut selected_polygon = None;
        for member in &union {
            match member {
                Shape::Polygon(polygon) => assert!(selected_polygon.replace(polygon).is_none()),
                Shape::LineString(line) => {
                    let [first, last] = [
                        line.points().next().unwrap(),
                        line.points().next_back().unwrap(),
                    ];
                    let interval = (first.x.min(last.x), first.x.max(last.x));
                    let m = (hole_m == 100 || interval != (2.0, 6.0)).then_some(100.0);
                    assert!(line.points().all(|point| point.y == 4.0 && point.m() == m));
                    outside.push(interval);
                },
                Shape::Point(_)
                | Shape::MultiPoint(_)
                | Shape::MultiLineString(_)
                | Shape::MultiPolygon(_)
                | Shape::GeometryCollection(_)
                | Shape::Empty(..) => panic!("unexpected union member {member:?}"),
                Shape::Extended(_) => unreachable!("test fixtures hold simple features only"),
            }
        }
        outside.sort_unstable_by(|a, b| a.0.total_cmp(&b.0));
        assert_eq!(outside, [(-3.0, 0.0), (2.0, 6.0), (8.0, 11.0)]);
        let polygon = selected_polygon.unwrap();
        assert_eq!(polygon.rings().len(), 2);
        let stored_corner = polygon
            .rings()
            .next()
            .unwrap()
            .coords()
            .points()
            .find(|point| (point.x, point.y) == (0.0, 0.0))
            .unwrap();
        assert_eq!(stored_corner.z(), Some(45.0));
        let mut crossing_sites = polygon
            .rings()
            .flat_map(|ring| ring.coords().points())
            .filter(|point| point.y == 4.0)
            .collect::<Vec<_>>();
        crossing_sites.sort_unstable_by(|a, b| a.x.total_cmp(&b.x));
        crossing_sites.dedup(); // A closed ring writes the start port twice.
        assert_eq!(crossing_sites.len(), expected.len());
        for (point, (x, z)) in crossing_sites.into_iter().zip(expected) {
            check(point, x, z);
        }
        assert!(
            polygon
                .rings()
                .flat_map(|ring| ring.coords().points())
                .all(|p| p.m() == (hole_m == 100).then_some(100.0))
        );
        // Re-ingress through scalar operands must preserve the same
        // selected side and excluded hole as aggregate selection.
        let polygon = Shape::Polygon(polygon.clone());
        let probes = parse("MULTIPOINT((-1 1),(1 1),(4 4))");
        let mut work = GridWork::new("Chart measured polygon scalar reuse", 500_000);
        let reused = ready(
            GeographicGrid {
                size: (1.0, 1.0),
                origin: (0.0, 0.0),
                context: &context,
                work: &mut work,
            }
            .binary(
                Column::Scalar((&polygon).into()),
                Column::Scalar((&probes).into()),
                OverlayOp::Intersection,
            )
            .unwrap(),
        );
        assert_eq!(reused, [Some(parse("POINT(1 1)"))]);
    }
}

#[test]
fn chart_grid_places_each_of_three_holes_in_its_own_empty_face() {
    let domain =
        crate::geometry::TopologyDomain::Chart(crate::geographic::GeographicFrame::crs84());
    let model = crate::crs::metric_model(Some("OGC:CRS84")).unwrap();
    let metric = crate::crs::GeodesicMetric::from_model(&model).unwrap();
    let access = || Ok(&metric);
    let context = SourceArcContext::new(domain, Some(&access));
    let shell = "(0.25 0.25,24.25 0.25,0.25 24.25,0.25 0.25)";
    let holes = [
        "(2.25 2.25,5.25 2.25,2.25 5.25,2.25 2.25)",
        "(14.25 2.25,17.25 2.25,14.25 5.25,14.25 2.25)",
        "(2.25 14.25,5.25 14.25,2.25 17.25,2.25 14.25)",
    ];
    let polygon = format!("POLYGON({shell},{})", holes.join(","));
    let permuted = format!("POLYGON({shell},{},{},{})", holes[2], holes[0], holes[1]);
    let run = |polygon: &str, point: &str, op| {
        let mut work = GridWork::new("Chart distinct hole faces", 200_000);
        GeographicGrid {
            size: (1.0, 1.0),
            origin: (0.0, 0.0),
            context: &context,
            work: &mut work,
        }
        .aggregate(&rows(vec![parse(polygon), parse(point)], &[]), op)
        .unwrap()
    };
    for polygon in [&polygon, &permuted] {
        let Shape::Polygon(output) = ready(run(polygon, "POINT(8.25 8.25)", OverlayOp::Union))
        else {
            panic!("the occupied face must contain all three voids");
        };
        assert_eq!(output.rings().len(), 4);
        assert_eq!(
            ready(run(polygon, "POINT(8.25 8.25)", OverlayOp::Intersection)),
            parse("POINT(8 8)")
        );
        for point in ["POINT(3.25 3.25)", "POINT(15.25 3.25)", "POINT(3.25 15.25)"] {
            assert!(ready(run(polygon, point, OverlayOp::Intersection)).is_empty());
        }
    }
    let nested = format!(
        "POLYGON({shell},(2.25 2.25,10.25 2.25,2.25 10.25,2.25 2.25),(3.25 3.25,5.25 3.25,3.25 5.25,3.25 3.25))"
    );
    assert!(matches!(
        run(&nested, "POINT(8.25 8.25)", OverlayOp::Union),
        GridOutcome::Unresolved(_)
    ));
}

#[test]
fn chart_grid_keeps_a_slanted_hole_inside_its_original_shell() {
    let domain =
        crate::geometry::TopologyDomain::Chart(crate::geographic::GeographicFrame::crs84());
    let model = crate::crs::metric_model(Some("OGC:CRS84")).unwrap();
    let metric = crate::crs::GeodesicMetric::from_model(&model).unwrap();
    let access = || Ok(&metric);
    let context = SourceArcContext::new(domain, Some(&access));
    let run = |shell: &str, point: &str, swap, operation| {
        let mut shapes = vec![parse(shell), parse(point)];
        if swap {
            shapes.swap(0, 1);
        }
        let mut work = GridWork::new("Chart slanted hole", 100_000);
        GeographicGrid {
            size: (1.0, 1.0),
            origin: (0.0, 0.0),
            context: &context,
            work: &mut work,
        }
        .aggregate(&rows(shapes, &[]), operation)
        .unwrap()
    };
    let forward = "POLYGON((0.25 0.25,12.25 0.25,0.25 12.25,0.25 0.25),(2.25 2.25,5.25 2.25,2.25 5.25,2.25 2.25))";
    let backward = "POLYGON((0.25 0.25,0.25 12.25,12.25 0.25,0.25 0.25),(2.25 2.25,2.25 5.25,5.25 2.25,2.25 2.25))";
    let occupied = "POINT(2.25 7.25)";
    for (input, swap) in [(forward, false), (backward, true)] {
        let Shape::Polygon(polygon) = ready(run(input, occupied, swap, OverlayOp::Union)) else {
            panic!("the connected annulus must publish as an area");
        };
        let rings = polygon
            .rings()
            .map(|ring| {
                let mut sites = ring
                    .coords()
                    .points()
                    .skip(1)
                    .map(|p| (p.x, p.y))
                    .collect::<Vec<_>>();
                sites.sort_unstable_by(|a, b| a.0.total_cmp(&b.0).then(a.1.total_cmp(&b.1)));
                sites
            })
            .collect::<Vec<_>>();
        assert_eq!(rings, [[(0.0, 0.0), (0.0, 12.0), (12.0, 0.0)], [
            (2.0, 2.0),
            (2.0, 5.0),
            (5.0, 2.0)
        ]]);
        assert_eq!(
            ready(run(input, occupied, swap, OverlayOp::Intersection)),
            parse("POINT(2 7)")
        );
        assert!(
            ready(run(
                input,
                "POINT(3.25 3.25)",
                swap,
                OverlayOp::Intersection
            ))
            .is_empty()
        );
    }
    let exterior_hole = "POLYGON((0.25 0.25,12.25 0.25,0.25 12.25,0.25 0.25),(8.25 8.25,11.25 8.25,8.25 11.25,8.25 8.25))";
    assert!(matches!(
        run(exterior_hole, occupied, false, OverlayOp::Union),
        GridOutcome::Unresolved(_)
    ));
}

#[test]
fn chart_grid_selects_concave_shell_and_distinguishes_notch_from_hole() {
    let domain =
        crate::geometry::TopologyDomain::Chart(crate::geographic::GeographicFrame::crs84());
    let model = crate::crs::metric_model(Some("OGC:CRS84")).unwrap();
    let metric = crate::crs::GeodesicMetric::from_model(&model).unwrap();
    let access = || Ok(&metric);
    let context = SourceArcContext::new(domain, Some(&access));
    let shell = "(0.25 0.25,8.25 0.25,8.25 4.25,4.25 4.25,4.25 8.25,0.25 8.25,0.25 0.25)";
    let reversed = "(0.25 0.25,0.25 8.25,4.25 8.25,4.25 4.25,8.25 4.25,8.25 0.25,0.25 0.25)";
    let hole = "(1.25 1.25,3.25 1.25,3.25 3.25,1.25 3.25,1.25 1.25)";
    let notch_hole = "(5.25 5.25,7.25 5.25,7.25 7.25,5.25 7.25,5.25 5.25)";
    let polygon = |shell, hole| format!("POLYGON({shell},{hole})");
    let run = |polygon: &str, point: &str, swap, operation, budget| {
        let mut shapes = vec![parse(polygon), parse(point)];
        if swap {
            shapes.swap(0, 1);
        }
        let input = rows(shapes, &[]);
        let mut work = GridWork::new("Chart concave shell/hole", budget);
        GeographicGrid {
            size: (1.0, 1.0),
            origin: (0.0, 0.0),
            context: &context,
            work: &mut work,
        }
        .aggregate(&input, operation)
    };
    let arm = "POINT(2.25 6.25)";
    let low = run(&polygon(shell, hole), arm, false, OverlayOp::Union, 40).unwrap_err();
    assert!(matches!(
        low.kind(),
        crate::error::ErrorKind::Geometry(
            crate::geometry::GeometryErrorKind::GeographicGridWorkLimit { .. }
        )
    ));
    for (shell, swap) in [(shell, false), (reversed, true)] {
        let input = polygon(shell, hole);
        let Shape::Polygon(area) =
            ready(run(&input, arm, swap, OverlayOp::Union, 100_000).unwrap())
        else {
            panic!("the union must retain the open faces, not a boundary loop");
        };
        let twice_area = area
            .rings()
            .map(|ring| {
                let points = ring.coords().points().collect::<Vec<_>>();
                assert!(
                    points
                        .iter()
                        .all(|p| p.x.fract() == 0.0 && p.y.fract() == 0.0)
                );
                points
                    .array_windows()
                    .map(|[a, b]| a.x * b.y - a.y * b.x)
                    .sum::<f64>()
                    .abs()
            })
            .collect::<Vec<_>>();
        assert_eq!(twice_area, [96.0, 8.0]);
        assert_eq!(
            ready(run(&input, arm, swap, OverlayOp::Intersection, 100_000).unwrap()),
            parse("POINT(2 6)")
        );
        for outside in ["POINT(2.25 2.25)", "POINT(6.25 6.25)"] {
            assert!(
                ready(run(&input, outside, swap, OverlayOp::Intersection, 100_000).unwrap())
                    .is_empty()
            );
        }
    }
    assert!(matches!(
        run(
            &polygon(shell, notch_hole),
            arm,
            false,
            OverlayOp::Union,
            100_000
        )
        .unwrap(),
        GridOutcome::Unresolved(_)
    ));
}

#[test]
fn chart_grid_selects_literal_shell_minus_hole_on_one_account() {
    let domain =
        crate::geometry::TopologyDomain::Chart(crate::geographic::GeographicFrame::crs84());
    let model = crate::crs::metric_model(Some("OGC:CRS84")).unwrap();
    let metric = crate::crs::GeodesicMetric::from_model(&model).unwrap();
    let access = || Ok(&metric);
    let context = SourceArcContext::new(domain, Some(&access));
    let shell = "POLYGON((0.25 0.25,6.25 0.25,6.25 6.25,0.25 6.25,0.25 0.25),(2.25 2.25,4.25 2.25,4.25 4.25,2.25 4.25,2.25 2.25))";
    let reverse = "POLYGON((0.25 0.25,0.25 6.25,6.25 6.25,6.25 0.25,0.25 0.25),(2.25 2.25,2.25 4.25,4.25 4.25,4.25 2.25,2.25 2.25))";
    let run = |words: [&str; 2], op, budget| {
        let input = rows(words.into_iter().map(parse).collect(), &[]);
        let mut work = GridWork::new("Chart rectangular shell/hole", budget);
        GeographicGrid {
            size: (1.0, 1.0),
            origin: (0.0, 0.0),
            context: &context,
            work: &mut work,
        }
        .aggregate(&input, op)
    };
    let low = run([shell, "POINT(1.25 1.25)"], OverlayOp::Union, 40).unwrap_err();
    assert!(matches!(
        low.kind(),
        crate::error::ErrorKind::Geometry(
            crate::geometry::GeometryErrorKind::GeographicGridWorkLimit { .. }
        )
    ));
    for words in [[shell, "POINT(1.25 1.25)"], ["POINT(1.25 1.25)", reverse]] {
        assert_eq!(
            ready(run(words, OverlayOp::Intersection, 100_000).unwrap()),
            parse("POINT(1 1)")
        );
        let Shape::Polygon(polygon) = ready(run(words, OverlayOp::Union, 100_000).unwrap()) else {
            panic!("selected open face must publish a polygon, not its boundary");
        };
        let rings = polygon
            .rings()
            .map(|ring| {
                let mut corners = ring
                    .coords()
                    .points()
                    .take(4)
                    .map(|p| (p.x, p.y))
                    .collect::<Vec<_>>();
                corners.sort_unstable_by(|a, b| a.0.total_cmp(&b.0).then(a.1.total_cmp(&b.1)));
                assert_eq!(ring.coords().len(), 5);
                corners
            })
            .collect::<Vec<_>>();
        assert_eq!(rings, [
            vec![(0.0, 0.0), (0.0, 6.0), (6.0, 0.0), (6.0, 6.0)],
            vec![(2.0, 2.0), (2.0, 4.0), (4.0, 2.0), (4.0, 4.0)]
        ]);
    }
    assert!(
        ready(
            run(
                [shell, "POINT(3.25 3.25)"],
                OverlayOp::Intersection,
                100_000
            )
            .unwrap()
        )
        .is_empty()
    );
}

#[test]
fn chart_grid_retires_disjoint_confined_holes_in_one_member() {
    use crate::geometry::{Strictness, TopologyDomain};
    let domain = TopologyDomain::Chart(crate::geographic::GeographicFrame::crs84());
    let model = crate::crs::metric_model(Some("OGC:CRS84")).unwrap();
    let metric = crate::crs::GeodesicMetric::from_model(&model).unwrap();
    let access = || Ok(&metric);
    let context = SourceArcContext::new(domain, Some(&access));
    let area = parse(
        "POLYGON ZM((0 0 10 100,12 0 10 100,12 12 10 100,0 12 10 100,0 0 10 100),(2 2 900 700,2.25 2 900 700,2.25 4 900 700,2 4 900 700,2 2 900 700),(5 5 800 600,7 5 800 600,7 5.25 800 600,5 5.25 800 600,5 5 800 600),(8 8 70 100,10 8 70 100,10 10 70 100,8 10 70 100,8 8 70 100))",
    );
    let pts = parse("MULTIPOINT ZM((2 3 123 321),(6 5 124 322))");
    let ordinary = |parts: &[Shape], op| {
        overlay_all_with_metric(parts, domain, op, Strictness::Strict, &access).unwrap()
    };
    assert!(
        ordinary(
            &[area.clone(), parse("MULTIPOINT((2.125 3),(6 5.125),(9 9))")],
            OverlayOp::Intersection
        )
        .is_empty()
    );
    let run = |parts, op| {
        let mut work = GridWork::new("Chart independent confined holes", 100_000);
        GeographicGrid {
            size: (1., 1.),
            origin: (0., 0.),
            context: &context,
            work: &mut work,
        }
        .aggregate(&rows(parts, &[]), op)
        .unwrap()
    };
    let i = run(vec![area.clone(), pts.clone()], OverlayOp::Intersection);
    let u = run(vec![area.clone(), pts.clone()], OverlayOp::Union);
    let d = run(vec![pts.clone(), area], OverlayOp::Difference);
    assert_eq!(ready(i), pts);
    let Shape::Polygon(polygon) = ready(u) else {
        panic!("expected shell and live hole")
    };
    assert_eq!(polygon.holes().len(), 1);
    assert!(
        polygon
            .holes()
            .next()
            .unwrap()
            .coords()
            .points()
            .all(|p| p.z() == Some(70.) && p.m() == Some(100.))
    );
    assert!(ready(d).is_empty());
}

#[test]
fn chart_grid_retires_one_cell_void_in_directed_bounded_member() {
    use crate::geometry::types::{SurfaceRing, SurfaceSide};
    use crate::geometry::{Strictness, TopologyDomain};
    let domain = TopologyDomain::Chart(crate::geographic::GeographicFrame::crs84());
    let model = crate::crs::metric_model(Some("OGC:CRS84")).unwrap();
    let metric = crate::crs::GeodesicMetric::from_model(&model).unwrap();
    let access = || Ok(&metric);
    let context = SourceArcContext::new(domain, Some(&access));
    let area = parse(
        "POLYGON ZM((0 0 10 100,12 0 10 100,12 12 10 100,0 12 10 100,0 0 10 100),(2.125 2.125 900 700,2.375 2.125 900 700,2.375 2.375 900 700,2.125 2.375 900 700,2.125 2.125 900 700),(8 8 70 100,10 8 70 100,10 10 70 100,8 10 70 100,8 8 70 100))",
    );
    let pts = parse("POINT ZM(2.25 2.25 123 321)");
    let ordinary = |parts: &[Shape], op| {
        overlay_all_with_metric(parts, domain, op, Strictness::Strict, &access).unwrap()
    };
    assert!(
        ordinary(
            &[area.clone(), parse("MULTIPOINT((2.25 2.25),(9 9))")],
            OverlayOp::Intersection
        )
        .is_empty()
    );
    let run = |parts, op| {
        let mut work = GridWork::new("Chart independent confined holes", 100_000);
        GeographicGrid {
            size: (1., 1.),
            origin: (0., 0.),
            context: &context,
            work: &mut work,
        }
        .aggregate(&rows(parts, &[]), op)
        .unwrap()
    };
    let Shape::Polygon(polygon) = &area else {
        unreachable!()
    };
    let directed = Shape::Polygon(crate::geometry::Polygon::surface(
        SurfaceRing::new(polygon.shell().unwrap().clone(), SurfaceSide::Left),
        polygon
            .holes()
            .map(|ring| SurfaceRing::new(ring.clone(), SurfaceSide::Right))
            .collect(),
    ));
    let (u, i, x) = (
        OverlayOp::Union,
        OverlayOp::Intersection,
        OverlayOp::SymmetricDifference,
    );
    assert!(ordinary(&[area.clone(), directed.clone()], x).is_empty());
    assert!(ordinary(&[directed.clone(), pts.clone()], i).is_empty());
    let default_selected = ready(run(vec![area, pts.clone()], u));
    assert_eq!(
        ordinary(
            &[default_selected.clone(), parse("POINT ZM(2 2 123 321)")],
            i
        ),
        parse("POINT ZM(2 2 123 321)")
    );
    let snapped = parse("POINT ZM(2 2 123 321)");
    for member in [directed.clone(), directed.reverse().unwrap()] {
        let selected = ready(run(vec![member.clone(), pts.clone()], u));
        assert!(ordinary(&[selected.clone(), default_selected.clone()], x).is_empty());
        assert_eq!(ordinary(&[selected.clone(), snapped.clone()], i), snapped);
        assert!(ordinary(&[selected.clone(), parse("POINT(9 9)")], i).is_empty());
        for (probe, expected) in [
            ("POINT(0 0)", "POINT ZM(0 0 10 100)"),
            ("POINT(8 8)", "POINT ZM(8 8 70 100)"),
        ] {
            assert_eq!(
                ordinary(&[selected.clone(), parse(probe)], i),
                parse(expected)
            );
        }
        assert_eq!(ready(run(vec![pts.clone(), member.clone()], i)), snapped);
        assert!(ready(run(vec![pts.clone(), member], OverlayOp::Difference)).is_empty());
    }
}

#[test]
fn chart_grid_distinguishes_two_pin_hole_domains() {
    use crate::geometry::{Strictness, TopologyDomain};
    let domain = TopologyDomain::Chart(crate::geographic::GeographicFrame::crs84());
    let model = crate::crs::metric_model(Some("OGC:CRS84")).unwrap();
    let metric = crate::crs::GeodesicMetric::from_model(&model).unwrap();
    let access = || Ok(&metric);
    let context = SourceArcContext::new(domain, Some(&access));
    let run = |parts, op, budget| {
        let mut work = GridWork::new("Chart original hole visit domain", budget);
        GeographicGrid {
            size: (1., 1.),
            origin: (0., 0.),
            context: &context,
            work: &mut work,
        }
        .aggregate(&rows(parts, &[]), op)
    };
    let ordinary = |parts: &[Shape], op| {
        overlay_all_with_metric(parts, domain, op, Strictness::Strict, &access).unwrap()
    };
    let (u, i, d, x) = (
        OverlayOp::Union,
        OverlayOp::Intersection,
        OverlayOp::Difference,
        OverlayOp::SymmetricDifference,
    );
    let collapsed = parse(
        "POLYGON ZM((0 0 10 100,6 0 10 100,6 6 10 100,0 6 10 100,0 0 10 100),(2 2 900 700,2.25 2 900 700,2.25 4 900 700,2 4 900 700,2 2 900 700))",
    );
    let original_void = parse("POINT(2.125 3)");
    assert!(ordinary(&[collapsed.clone(), original_void], i).is_empty());
    let retained = parse("POINT ZM(2 3 123 321)");
    let box_only = parse("POLYGON((0 0,6 0,6 6,0 6,0 0))");
    let survived = parse(
        "POLYGON ZM((0 0 10 100,6 0 10 100,6 6 10 100,0 6 10 100,0 0 10 100),(2.125 2.375 70 100,3.375 3.125 70 100,2.375 2.125 70 100,2.125 2.375 70 100))",
    );
    assert!(ordinary(&[survived.clone(), parse("POINT(2.5 2.5)")], i).is_empty());
    let backed = parse("POLYGON((0 0,6 0,6 6,0 6,0 0),(2 2,2 3,3 3,2 2))");
    assert!(ordinary(&[backed, parse("POINT(2.25 2.75)")], i).is_empty());
    let point = parse("POINT ZM(1 1 44 300)");
    let reversed = parse(
        "POLYGON ZM((0 0 10 100,0 6 10 100,6 6 10 100,6 0 10 100,0 0 10 100),(2 2 900 700,2 4 900 700,2.25 4 900 700,2.25 2 900 700,2 2 900 700))",
    );
    for (pair, area) in [
        (vec![collapsed.clone(), retained.clone()], collapsed),
        (vec![retained.clone(), reversed.clone()], reversed),
    ] {
        let selected = ready(run(pair.clone(), u, 100_000).unwrap());
        assert!(ordinary(&[selected.clone(), box_only.clone()], x).is_empty());
        let Shape::Polygon(published) = selected else {
            panic!("only the shell survives")
        };
        assert!(
            published
                .shell()
                .unwrap()
                .coords()
                .points()
                .all(|p| p.z() == Some(10.) && p.m() == Some(100.))
        );
        assert_eq!(ready(run(pair, i, 100_000).unwrap()), retained);
        assert!(ready(run(vec![retained.clone(), area], d, 100_000).unwrap()).is_empty());
    }
    let selected = ready(run(vec![survived, point], u, 100_000).unwrap());
    let Shape::Polygon(area) = &selected else {
        panic!("expected one surviving excluded face")
    };
    assert_eq!(area.rings().len(), 2);
    assert!(
        area.holes()
            .next()
            .unwrap()
            .coords()
            .points()
            .all(|p| p.z() == Some(70.) && p.m() == Some(100.))
    );
    assert!(ordinary(&[selected, parse("POINT(2.25 2.75)")], i).is_empty());
}

#[test]
fn chart_grid_joint_recovery_resolves_two_independent_shared_chords() {
    let domain =
        crate::geometry::TopologyDomain::Chart(crate::geographic::GeographicFrame::crs84());
    let model = crate::crs::metric_model(Some("OGC:CRS84")).unwrap();
    let metric = crate::crs::GeodesicMetric::from_model(&model).unwrap();
    let access = || Ok(&metric);
    let context = SourceArcContext::new(domain, Some(&access));
    let input = rows(
        [
            "LINESTRING(-0.25 0.25,3.75 4.25)",
            "LINESTRING(1.25 0.75,5.25 4.75)",
            "LINESTRING(-0.25 10.25,3.75 14.25)",
            "LINESTRING(1.25 10.75,5.25 14.75)",
        ]
        .into_iter()
        .map(parse)
        .collect(),
        &[],
    );
    let mut work = GridWork::new("Chart independent shared conflicts", 100_000);
    let mut grid = GeographicGrid {
        size: (1.0, 1.0),
        origin: (0.0, 0.0),
        context: &context,
        work: &mut work,
    };
    let Shape::MultiLineString(lines) = ready(grid.aggregate(&input, OverlayOp::Union).unwrap())
    else {
        panic!("joint recovery must preserve both line cycles without filling them");
    };
    let mut sites = [
        std::collections::BTreeSet::new(),
        std::collections::BTreeSet::new(),
    ];
    let mut edges = [0_usize; 2];
    for line in lines.iter() {
        let band = usize::from(line.first().unwrap().y > 7.0);
        edges[band] += line.len() - 1;
        for p in line.points() {
            assert_eq!(usize::from(p.y > 7.0), band);
            sites[band].insert((p.x as i32, p.y as i32));
        }
    }
    for (sites, edges) in sites.iter().zip(edges) {
        assert!(!sites.is_empty());
        // Each band's line routes meet at their two mandatory marks.
        // There is one cycle iff its edge and vertex counts coincide.
        assert_eq!(sites.len(), edges);
    }
}

#[test]
fn chart_grid_separates_avoidable_sharing_on_signed_sheets() {
    let domain =
        crate::geometry::TopologyDomain::Chart(crate::geographic::GeographicFrame::crs84());
    let model = crate::crs::metric_model(Some("OGC:CRS84")).unwrap();
    let metric = crate::crs::GeodesicMetric::from_model(&model).unwrap();
    let access = || Ok(&metric);
    let context = SourceArcContext::new(domain, Some(&access));
    for (words, expected) in [
        (
            [
                "LINESTRING(178.75 -0.75,-176.25 4.25)",
                "LINESTRING(-178.75 0.75,-174.75 4.75)",
            ],
            [(-179.0, 1.0), (-176.0, 4.0)],
        ),
        (
            [
                "LINESTRING(-174.75 4.75,-178.75 0.75)",
                "LINESTRING(-176.25 4.25,178.75 -0.75)",
            ],
            [(-179.0, 1.0), (-176.0, 4.0)],
        ),
        (
            [
                "LINESTRING(177.75 0.25,-178.25 4.25)",
                "LINESTRING(179.25 0.75,-176.75 4.75)",
            ],
            [(-178.0, 4.0), (179.0, 1.0)],
        ),
        (
            [
                "LINESTRING(-176.75 4.75,179.25 0.75)",
                "LINESTRING(-178.25 4.25,177.75 0.25)",
            ],
            [(-178.0, 4.0), (179.0, 1.0)],
        ),
    ] {
        let input = rows(words.into_iter().map(parse).collect(), &[]);
        let mut work = GridWork::new("Chart signed-sheet recourse", 100_000);
        let mut grid = GeographicGrid {
            size: (1.0, 1.0),
            origin: (0.0, 0.0),
            context: &context,
            work: &mut work,
        };
        let Shape::MultiPoint(points) =
            ready(grid.aggregate(&input, OverlayOp::Intersection).unwrap())
        else {
            panic!("only the two compulsory contacts survive the joint detour");
        };
        let mut xy = points.iter().map(|p| (p.x, p.y)).collect::<Vec<_>>();
        xy.sort_unstable_by(|a, b| a.0.total_cmp(&b.0));
        assert_eq!(xy, expected);
    }
}

#[test]
fn chart_grid_joint_wrapped_lines_select_original_crossing_clocks() {
    let domain =
        crate::geometry::TopologyDomain::Chart(crate::geographic::GeographicFrame::crs84());
    let model = crate::crs::metric_model(Some("OGC:CRS84")).unwrap();
    let metric = crate::crs::GeodesicMetric::from_model(&model).unwrap();
    let access = || Ok(&metric);
    let context = SourceArcContext::new(domain, Some(&access));
    for (words, x, z) in [
        (
            [
                "LINESTRING Z(170 20 0,-170 20 40)",
                "LINESTRING Z(175 15 70,-175 25 70)",
            ],
            -180.0,
            45.0,
        ),
        (
            [
                "LINESTRING Z(-175 25 70,175 15 70)",
                "LINESTRING Z(-170 20 40,170 20 0)",
            ],
            -180.0,
            45.0,
        ),
        (
            [
                "LINESTRING Z(170 20 0,-170 20 40)",
                "LINESTRING Z(-175 15 70,-175 25 70)",
            ],
            -175.0,
            50.0,
        ),
    ] {
        let input = rows(words.into_iter().map(parse).collect(), &[]);
        let mut work = GridWork::new("joint Chart alternate strip", 100_000);
        let mut grid = GeographicGrid {
            size: (1.0, 1.0),
            origin: (0.0, 0.0),
            context: &context,
            work: &mut work,
        };
        let Shape::Point(hit) = ready(grid.aggregate(&input, OverlayOp::Intersection).unwrap())
        else {
            panic!("expected one physical node from both original Chart edges");
        };
        assert_eq!((hit.x, hit.y), (x, 20.0));
        assert!((hit.z().unwrap() - z).abs() < 1e-11);
    }
    let sources = [
        "LINESTRING Z(170 20 0,-170 20 40)",
        "LINESTRING Z(175 15 70,-175 25 70)",
        "POINT Z(180 20 90)",
    ];
    let input = rows(sources.into_iter().map(parse).collect(), &[]);
    let mut work = GridWork::new("joint Chart crossing and seam point", 100_000);
    let mut grid = GeographicGrid {
        size: (1.0, 1.0),
        origin: (0.0, 0.0),
        context: &context,
        work: &mut work,
    };
    let Shape::Point(hit) = ready(grid.aggregate(&input, OverlayOp::Intersection).unwrap()) else {
        panic!("the two original line clocks and the point root share one node");
    };
    assert_eq!((hit.x, hit.y), (-180.0, 20.0));
    assert!((hit.z().unwrap() - 60.0).abs() < 1e-11);
}

#[test]
fn chart_grid_selects_only_the_shared_pole_of_separate_sectors() {
    use crate::geometry::relate::Loc;
    let frame = crate::geographic::GeographicFrame::crs84();
    let model = crate::crs::metric_model(Some("OGC:CRS84")).unwrap();
    let metric = crate::crs::GeodesicMetric::from_model(&model).unwrap();
    let access = || Ok(&metric);
    let context =
        SourceArcContext::new(crate::geometry::TopologyDomain::Chart(frame), Some(&access));
    let left = "POLYGON((0 90,10 80,-10 80,0 90))";
    let right = "POLYGON((100 90,90 80,110 80,100 90))";
    let reverse = "POLYGON((0 90,-10 80,10 80,0 90))";
    let run = |parts: Vec<Shape>, op, size, origin, budget| {
        let input = rows(parts, &[]);
        let mut work = GridWork::new("Chart separate pole sectors", budget);
        GeographicGrid {
            size,
            origin,
            context: &context,
            work: &mut work,
        }
        .aggregate(&input, op)
    };
    let shifted = |parts, op| ready(run(parts, op, (2.0, 1.0), (0.5, 0.0), 500_000).unwrap());
    for words in [[left, right], [right, reverse]] {
        let pair: Vec<_> = words.into_iter().map(parse).collect();
        let Shape::Point(pole) = shifted(pair.clone(), OverlayOp::Intersection) else {
            panic!("the physical pole is the only selected contact")
        };
        assert_eq!(pole.y, 90.0);
        assert!([0.5, 100.5].contains(&pole.x));
        let union = shifted(pair, OverlayOp::Union);
        let Shape::MultiPolygon(polygons) = &union else {
            panic!("point contact does not connect occupied face components")
        };
        let mut gauges = polygons
            .iter()
            .flat_map(|p| p.shell().unwrap().coords().points().skip(1))
            .filter(|p| p.y == 90.0)
            .map(|p| p.x)
            .collect::<Vec<_>>();
        gauges.sort_unstable_by(f64::total_cmp);
        assert_eq!(gauges, [0.5, 100.5]);
        let view = crate::geographic::ScalarGeographicView::try_new(frame, &union).unwrap();
        let original =
            topology::ExactGeographicTopology::from_views(frame, std::iter::once(view)).unwrap();
        for (x, expected) in [
            (0.5, Loc::Interior),
            (100.5, Loc::Interior),
            (50.5, Loc::Exterior),
        ] {
            assert_eq!(
                original
                    .locate_point(crate::geometry::Point::new_raw_xy(x, 85.0))
                    .unwrap()
                    .area,
                expected
            );
            let probe = Shape::Point(crate::geometry::Point::new_raw_xy(x, 85.0));
            let result = shifted(vec![probe.clone(), union.clone()], OverlayOp::Intersection);
            if expected == Loc::Interior {
                assert_eq!(result, probe);
            } else {
                assert!(result.is_empty());
            }
        }
    }
    assert!(matches!(
        run(
            vec![parse(left), parse(right)],
            OverlayOp::Intersection,
            (2.0, 7.0),
            (0.5, 0.0),
            500_000
        )
        .unwrap(),
        GridOutcome::Unresolved(_)
    ));
    assert!(matches!(
        run(
            vec![parse(left), parse(right)],
            OverlayOp::Intersection,
            (2.0, 1.0),
            (0.5, 0.0),
            40
        )
        .unwrap_err()
        .kind(),
        crate::error::ErrorKind::Geometry(
            crate::geometry::GeometryErrorKind::GeographicGridWorkLimit { .. }
        )
    ));
}

#[test]
fn chart_grid_certifies_transverse_periodic_rows_without_moving_the_embedding() {
    use crate::geometry::relate::Loc;
    use crate::geometry::{Point, Strictness, TopologyDomain};
    let frame = crate::geographic::GeographicFrame::crs84();
    let model = crate::crs::metric_model(Some("OGC:CRS84")).unwrap();
    let metric = crate::crs::GeodesicMetric::from_model(&model).unwrap();
    let access = || Ok(&metric);
    let context = SourceArcContext::new(TopologyDomain::Chart(frame), Some(&access));
    let a = parse("POLYGON((0 70,90 78,180 78,-90 70,0 70))");
    let b = parse("POLYGON((0 74,90 74,180 74,-90 74,0 74))");
    let c = parse("POLYGON((0 82,90 82,180 82,-90 82,0 82))");
    let a_rev = parse("POLYGON((0 70,-90 70,180 78,90 78,0 70))");
    let b_rev = parse("POLYGON((0 74,-90 74,180 74,90 74,0 74))");
    let run = |shapes, op, budget| {
        let input = rows(shapes, &[]);
        let mut work = GridWork::new("Chart transverse periodic rows", budget);
        GeographicGrid {
            size: (1.0, 1.0),
            origin: (0.0, 0.0),
            context: &context,
            work: &mut work,
        }
        .aggregate(&input, op)
    };
    let choose = |shapes, op| ready(run(shapes, op, 750_000).unwrap());
    let ordinary = |shapes: &[Shape], op| {
        overlay::overlay_all(shapes, TopologyDomain::Chart(frame), op, Strictness::Strict).unwrap()
    };
    let probes = [
        (0., 72.),
        (90., 76.),
        (0., 80.),
        (90., 70.),
        (0., 84.),
        (45., 74.),
        (-135., 74.),
    ];
    let locations = |shape: &Shape| {
        let view = crate::geographic::ScalarGeographicView::try_new(frame, shape).unwrap();
        let topology =
            topology::ExactGeographicTopology::from_views_as_set(frame, std::iter::once(view))
                .unwrap();
        probes.map(|(x, y)| topology.locate_point(Point::new_raw_xy(x, y)).unwrap().area)
    };
    let [inside, outside, boundary] = [Loc::Interior, Loc::Exterior, Loc::Boundary];
    assert_eq!(locations(&a), [
        inside, outside, inside, outside, inside, boundary, boundary
    ]);
    assert_eq!(locations(&b), [
        outside, inside, inside, outside, inside, boundary, boundary
    ]);
    for (op, expected, retained) in [
        (
            OverlayOp::Union,
            [inside, inside, inside, outside, inside, boundary, boundary],
            6,
        ),
        (
            OverlayOp::Intersection,
            [
                outside, outside, inside, outside, inside, boundary, boundary,
            ],
            6,
        ),
    ] {
        let expected_shape = ordinary(&[a.clone(), b.clone()], op);
        assert_eq!(locations(&expected_shape), expected);
        for pair in [[a.clone(), b.clone()], [b_rev.clone(), a_rev.clone()]] {
            let shape = choose(pair.into(), op);
            assert_eq!(locations(&shape), expected);
            let Shape::Polygon(poly) = &shape else {
                panic!("expected one cap");
            };
            let sites = poly
                .shell()
                .unwrap()
                .coords()
                .points()
                .skip(1)
                .map(|p| (p.x, p.y))
                .collect::<Vec<_>>();
            assert_eq!(sites.len(), retained);
            assert!(sites.contains(&(45., 74.)) && sites.contains(&(-135., 74.)));
            assert!(
                sites
                    .iter()
                    .all(|&(x, y)| [0., 90., -90., 180., -180.].contains(&x)
                        || [(45., 74.), (-135., 74.)].contains(&(x, y)))
            );
            let reuse = choose(
                vec![
                    shape,
                    parse("MULTIPOINT((0 72),(90 76),(0 80),(90 70),(0 84),(45 74),(-135 74))"),
                ],
                OverlayOp::Intersection,
            );
            let Shape::MultiPoint(points) = reuse else {
                panic!("expected retained point probes");
            };
            let actual = points.points().map(|p| (p.x, p.y)).collect::<Vec<_>>();
            assert_eq!(
                actual.len(),
                expected.iter().filter(|&&loc| loc != outside).count()
            );
            assert!(
                probes
                    .into_iter()
                    .zip(expected)
                    .all(|(p, loc)| actual.contains(&p) == (loc != outside))
            );
        }
    }
    // The third independently hosted cap changes parity in the far
    // north, not the two exclusive sectors of the crossing components.
    let op = OverlayOp::SymmetricDifference;
    let triple = [a.clone(), b.clone(), c];
    let expected = [inside, inside, outside, outside, inside, boundary, boundary];
    assert_eq!(locations(&ordinary(&triple, op)), expected);
    assert_eq!(locations(&choose(triple.into(), op)), expected);
    let plateau = parse("POLYGON((0 78.25,90 78.25,180 78.25,-90 78.25,0 78.25))");
    assert!(matches!(
        run(vec![a.clone(), plateau], OverlayOp::Union, 750_000).unwrap(),
        GridOutcome::Ready(Shape::Polygon(_))
    ));
    assert!(matches!(
        run(vec![a, b], OverlayOp::Union, 40).unwrap_err().kind(),
        crate::error::ErrorKind::Geometry(
            crate::geometry::GeometryErrorKind::GeographicGridWorkLimit { .. }
        )
    ));
}

#[test]
fn chart_grid_selects_a_forced_periodic_plateau_with_unequal_breakpoints() {
    use crate::geometry::relate::Loc;
    use crate::geometry::types::SurfaceSide;
    use crate::geometry::{Point, TopologyDomain};
    let frame = crate::geographic::GeographicFrame::crs84();
    let model = crate::crs::metric_model(Some("OGC:CRS84")).unwrap();
    let metric = crate::crs::GeodesicMetric::from_model(&model).unwrap();
    let access = || Ok(&metric);
    let context = SourceArcContext::new(TopologyDomain::Chart(frame), Some(&access));
    let run = |shapes, op| {
        let mut work = GridWork::new("Chart forced refined plateau", 750_000);
        GeographicGrid {
            size: (1., 1.),
            origin: (0., 0.),
            context: &context,
            work: &mut work,
        }
        .aggregate(&rows(shapes, &[]), op)
        .unwrap()
    };
    let locate = |shape: &Shape, sites: [(f64, f64); 4]| {
        let view = crate::geographic::ScalarGeographicView::try_new(frame, shape).unwrap();
        let topology =
            topology::ExactGeographicTopology::from_views_as_set(frame, std::iter::once(view))
                .unwrap();
        sites.map(|(x, y)| topology.locate_point(Point::new_raw_xy(x, y)).unwrap().area)
    };
    let lower = "POLYGON ZM((0 70 0 100,90 78 90 100,180 78 180 100,-90 70 270 100,0 70 0 100))";
    let lower_rev =
        "POLYGON ZM((0 70 0 100,-90 70 270 100,-180 78 180 100,90 78 90 100,0 70 0 100))";
    let upper = "POLYGON ZM((0 78.25 100 100,90 78.25 190 100,170 78.25 270 100,-90 78.25 370 100,0 78.25 100 100))";
    let upper_rev = "POLYGON ZM((0 78.25 100 100,-90 78.25 370 100,170 78.25 270 100,90 78.25 190 100,0 78.25 100 100))";
    // Over [90,180] both entire carriers quantize to y=78; 170
    // breaks only the upper word. On the rest of the turn, the
    // snapped lower chord lies strictly below 78 in every open cell.
    let probes = [(0., 74.), (135., 78.), (45., 80.), (-45., 74.)];
    let [inside, outside, bound] = [Loc::Interior, Loc::Exterior, Loc::Boundary];
    for (a, b, swap) in [(lower, upper, false), (lower_rev, upper_rev, true)] {
        let pair = || {
            if swap {
                vec![parse(b), parse(a)]
            } else {
                vec![parse(a), parse(b)]
            }
        };
        for (op, expected) in [
            (OverlayOp::Union, [inside, bound, inside, inside]),
            (OverlayOp::Intersection, [outside, bound, inside, outside]),
        ] {
            let cap = ready(run(pair(), op));
            assert_eq!(locate(&cap, probes), expected);
            // The upper authored 170 and the lower authored seam each
            // earn the other carrier's independent original clock.
            for (probe, z) in [("POINT(170 78)", 220.), ("POINT(180 78)", 230.)] {
                let Shape::Point(p) = ready(run(
                    vec![cap.clone(), parse(probe)],
                    OverlayOp::Intersection,
                )) else {
                    panic!("expected a retained shared station")
                };
                assert_eq!(p.m(), Some(100.));
                assert!((p.z().unwrap() - z).abs() < 1e-10);
            }
        }
        let difference = ready(run(vec![parse(a), parse(b)], OverlayOp::Difference));
        assert_eq!(locate(&difference, probes), [
            inside, outside, outside, inside
        ]);
        let Shape::Polygon(poly) = &difference else {
            panic!("one open band survives around the period")
        };
        assert_eq!(poly.rings().len(), 1);
    }
    let Shape::Polygon(wrong_side) = parse(upper) else {
        unreachable!()
    };
    let wrong_side = Shape::Polygon(
        wrong_side
            .with_surface_sides(vec![SurfaceSide::Right])
            .unwrap(),
    );
    assert!(matches!(
        run(vec![parse(lower), wrong_side], OverlayOp::Union),
        GridOutcome::Unresolved(_)
    ));
    // The near equality at longitude 90 is isolated. A mere touch
    // cannot borrow authority from the adjacent, nonconfined carriers.
    let unforced = parse("POLYGON((0 79.25,90 78.25,170 79.25,-90 79.25,0 79.25))");
    assert!(matches!(
        run(vec![parse(lower), unforced], OverlayOp::Union),
        GridOutcome::Unresolved(_)
    ));
}

#[test]
fn chart_grid_certifies_moved_periodic_crossing_words() {
    use crate::geometry::relate::Loc;
    use crate::geometry::{Point, Strictness, TopologyDomain};
    let frame = crate::geographic::GeographicFrame::crs84();
    let model = crate::crs::metric_model(Some("OGC:CRS84")).unwrap();
    let metric = crate::crs::GeodesicMetric::from_model(&model).unwrap();
    let access = || Ok(&metric);
    let context = SourceArcContext::new(TopologyDomain::Chart(frame), Some(&access));
    let a = parse("POLYGON((0 70.25,90 78,180 78,-90 70.25,0 70.25))");
    let a_rev = parse("POLYGON((0 70.25,-90 70.25,180 78,90 78,0 70.25))");
    let b = parse("POLYGON((0 74,90 74,180 74,-90 74,0 74))");
    let b_rev = parse("POLYGON((0 74,-90 74,180 74,90 74,0 74))");
    let c = parse("POLYGON((0 82,90 82,180 82,-90 82,0 82))");
    let plateau = parse("POLYGON((0 78.25,90 78.25,170 78.25,-90 78.25,0 78.25))");
    let run = |shapes, op, budget| {
        let input = rows(shapes, &[]);
        let mut work = GridWork::new("Chart moved periodic crossing", budget);
        GeographicGrid {
            size: (1., 1.),
            origin: (0., 0.),
            context: &context,
            work: &mut work,
        }
        .aggregate(&input, op)
    };
    let ordinary = |shapes: &[Shape], op| {
        overlay::overlay_all(shapes, TopologyDomain::Chart(frame), op, Strictness::Strict).unwrap()
    };
    let location = |shape: &Shape, xy: &[(f64, f64)]| {
        let view = crate::geographic::ScalarGeographicView::try_new(frame, shape).unwrap();
        let topology =
            topology::ExactGeographicTopology::from_views_as_set(frame, std::iter::once(view))
                .unwrap();
        xy.iter()
            .map(|&(x, y)| topology.locate_point(Point::new_raw_xy(x, y)).unwrap().area)
            .collect::<Vec<_>>()
    };
    let [inside, outside, boundary] = [Loc::Interior, Loc::Exterior, Loc::Boundary];
    let probes = [(0., 72.), (90., 76.), (0., 80.), (90., 70.), (0., 84.)];
    let marks = [(44., 74.), (-134., 74.)];
    for (op, expected) in [
        (OverlayOp::Union, [inside, inside, inside, outside, inside]),
        (OverlayOp::Intersection, [
            outside, outside, inside, outside, inside,
        ]),
    ] {
        let oracle = ordinary(&[a.clone(), b.clone()], op);
        assert_eq!(location(&oracle, &probes), expected);
        assert_eq!(
            location(&oracle, &marks),
            if op == OverlayOp::Union {
                [boundary; 2]
            } else {
                [outside; 2]
            }
        );
        for pair in [[a.clone(), b.clone()], [b_rev.clone(), a_rev.clone()]] {
            let shape = ready(run(pair.into(), op, 750_000).unwrap());
            assert_eq!(location(&shape, &probes), expected);
            assert_eq!(location(&shape, &marks), [boundary; 2]);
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
                run(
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
    let triple = [a.clone(), b.clone(), c];
    let op = OverlayOp::SymmetricDifference;
    let expected = [inside, inside, outside, outside, inside];
    assert_eq!(location(&ordinary(&triple, op), &probes), expected);
    assert_eq!(
        location(&ready(run(triple.into(), op, 750_000).unwrap()), &probes),
        expected
    );
    let probes = [(0., 72.), (90., 76.), (0., 76.), (0., 79.), (135., 78.)];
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
            location(
                &ready(run(vec![a.clone(), b.clone(), plateau.clone()], op, 750_000).unwrap()),
                &probes
            ),
            expected
        );
    }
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
        let cap = ready(run(inputs.map(parse).into(), OverlayOp::Intersection, 750_000).unwrap());
        assert_eq!(location(&cap, &probes), [
            outside, outside, outside, inside, boundary
        ]);
        for (probe, z) in [("POINT(170 78)", 220.), ("POINT(180 78)", 230.)] {
            let Shape::Point(p) = ready(
                run(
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
    // Distinct open lobes can have identical row membership. They
    // remain separate even when the larger gap runs through the seam.
    let twice = parse("POLYGON((0 70.25,90 78,180 78,-135 70.25,-90 77,-45 70.25,0 70.25))");
    let lobes = ready(
        run(
            vec![twice, b.clone(), plateau],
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
        location(&lobes, &[(0., 72.), (-135., 72.), (-90., 72.), (90., 76.)]),
        [inside, inside, outside, outside]
    );
    assert!(matches!(
        run(vec![a, b], OverlayOp::Union, 40).unwrap_err().kind(),
        crate::error::ErrorKind::Geometry(
            crate::geometry::GeometryErrorKind::GeographicGridWorkLimit { .. }
        )
    ));
}

#[test]
fn chart_grid_retries_direct_cap_when_a_detached_point_changes_host() {
    use crate::geometry::relate::Loc;
    use crate::geometry::{Point, TopologyDomain};
    let frame = crate::geographic::GeographicFrame::crs84();
    let model = crate::crs::metric_model(Some("OGC:CRS84")).unwrap();
    let metric = crate::crs::GeodesicMetric::from_model(&model).unwrap();
    let access = || Ok(&metric);
    let context = SourceArcContext::new(TopologyDomain::Chart(frame), Some(&access));
    let run = |parts, op, budget| {
        let mut work = GridWork::new("Chart direct then moved cap", budget);
        GeographicGrid {
            size: (1., 1.),
            origin: (0., 0.),
            context: &context,
            work: &mut work,
        }
        .aggregate(&rows(parts, &[]), op)
    };
    let original = parse("POINT ZM(20.4 71.99 100 900)");
    let literal = parse("POINT ZM(20 72 100 900)");
    let locate = |shape: &Shape, x, y| {
        let view = crate::geographic::ScalarGeographicView::try_new(frame, shape).unwrap();
        let q = topology::ExactGeographicTopology::from_views_as_set(frame, std::iter::once(view))
            .unwrap();
        q.locate_point(Point::new_raw_xy(x, y)).unwrap().area
    };
    for reverse in [false, true] {
        let cap = parse(if reverse {
            "POLYGON ZM((0 70.25 0 100,-90 70.25 30 100,-180 78 20 100,90 78 10 100,0 70.25 0 100))"
        } else {
            "POLYGON ZM((0 70.25 0 100,90 78 10 100,180 78 20 100,-90 70.25 30 100,0 70.25 0 100))"
        });
        assert_eq!(locate(&cap, 20.4, 71.99), Loc::Exterior);
        let direct = ready(run(vec![cap.clone()], OverlayOp::Union, 500_000).unwrap());
        assert_eq!(locate(&direct, 20., 72.), Loc::Interior);
        let inputs = if reverse {
            vec![original.clone(), cap]
        } else {
            vec![cap, original.clone()]
        };
        assert!(ready(run(inputs.clone(), OverlayOp::Intersection, 500_000).unwrap()).is_empty());
        let Shape::GeometryCollection(parts) =
            ready(run(inputs.clone(), OverlayOp::Union, 500_000).unwrap())
        else {
            panic!("keep the independent measured point outside the rerouted cap")
        };
        assert!(parts.iter().any(|shape| shape == &literal));
        let cap = parts
            .iter()
            .find(|shape| matches!(shape, Shape::Polygon(_)))
            .unwrap();
        assert_eq!(locate(cap, 20., 72.), Loc::Exterior);
        assert!(
            ready(
                run(
                    vec![cap.clone(), literal.clone()],
                    OverlayOp::Intersection,
                    500_000
                )
                .unwrap()
            )
            .is_empty()
        );
        assert!(matches!(
            run(inputs, OverlayOp::Union, 40).unwrap_err().kind(),
            crate::error::ErrorKind::Geometry(GeometryErrorKind::GeographicGridWorkLimit { .. })
        ));
    }
}

#[test]
fn chart_grid_retries_an_original_shared_bundle_as_one_schedule() {
    use crate::geometry::{ChartMetric as _, Point, TopologyDomain};
    let frame = crate::geographic::GeographicFrame::crs84();
    let model = crate::crs::metric_model(Some("OGC:CRS84")).unwrap();
    let metric = crate::crs::GeodesicMetric::from_model(&model).unwrap();
    let access = || Ok(&metric);
    let context = SourceArcContext::new(TopologyDomain::Chart(frame), Some(&access));
    let run = |parts, op, budget| {
        let mut work = GridWork::new("Chart shared bundle versus detached host", budget);
        GeographicGrid {
            size: (1., 1.),
            origin: (0., 0.),
            context: &context,
            work: &mut work,
        }
        .aggregate(&rows(parts, &[]), op)
    };
    let original = parse("POINT ZM(20.4 71.99 100 900)");
    for reverse in [false, true] {
        let cap = parse(if reverse {
            "POLYGON ZM((0 70.25 0 100,-90 70.25 30 100,-180 78 20 100,90 78 10 100,0 70.25 0 100))"
        } else {
            "POLYGON ZM((0 70.25 0 100,90 78 10 100,180 78 20 100,-90 70.25 30 100,0 70.25 0 100))"
        });
        let line = parse(if reverse {
            "LINESTRING ZM(45 74.125 220 100,0 70.25 200 100)"
        } else {
            "LINESTRING ZM(0 70.25 200 100,45 74.125 220 100)"
        });
        let inputs = if reverse {
            vec![original.clone(), line, cap]
        } else {
            vec![cap, line, original.clone()]
        };
        assert!(ready(run(inputs.clone(), OverlayOp::Intersection, 500_000).unwrap()).is_empty());
        let union = ready(run(inputs.clone(), OverlayOp::Union, 500_000).unwrap());
        let Shape::GeometryCollection(parts) = &union else {
            panic!("expected a cap and a detached point: {union:?}");
        };
        let point = parse("POINT ZM(20 72 100 900)");
        assert!(parts.iter().any(|shape| shape == &point));
        let cap = parts.iter().find_map(as_polygon).unwrap();
        let site = cap
            .shell()
            .unwrap()
            .coords()
            .points()
            .find(|p| p.x > 0. && p.x < 45.)
            .expect("the shared boundary needs a source-backed bend");
        assert!(
            ready(
                run(
                    vec![Shape::Polygon(cap.clone()), point],
                    OverlayOp::Intersection,
                    500_000
                )
                .unwrap()
            )
            .is_empty()
        );
        let (x, y) = (site.x, site.y);
        let lo = (x - 0.5).max((y - 0.5 - 70.25) * 360. / 31.);
        let hi = (x + 0.5).min((y + 0.5 - 70.25) * 360. / 31.);
        assert!(lo < hi, "both owners must back the published visit");
        let clock = f64::midpoint(lo, hi);
        let sample = |end_x: f64, end_y: f64, a: f64, b: f64| -> f64 {
            let edge = crate::crs::ChartEdge::new(
                Point::new_raw_xy(0., 70.25),
                Point::new_raw_xy(end_x, end_y),
                frame,
            )
            .unwrap();
            let fraction = metric
                .chart_edge_interval_length(&edge, 0., clock / end_x)
                .unwrap()
                / metric.chart_edge_interval_length(&edge, 0., 1.).unwrap();
            a + (b - a) * fraction
        };
        let expected = f64::midpoint(sample(90., 78., 0., 10.), sample(45., 74.125, 200., 220.));
        let mark = parse(&format!("POINT({x} {y})"));
        let Shape::Point(out) =
            ready(run(vec![union, mark], OverlayOp::Intersection, 500_000).unwrap())
        else {
            panic!("the emitted contact must re-ingress")
        };
        assert_eq!((out.x, out.y, out.m()), (x, y, Some(100.)));
        assert!(
            (out.z().unwrap() - expected).abs() < 1e-8,
            "got {out:?}, expected {expected}"
        );
        assert!(matches!(
            run(inputs, OverlayOp::Union, 40).unwrap_err().kind(),
            crate::error::ErrorKind::Geometry(GeometryErrorKind::GeographicGridWorkLimit { .. })
        ));
    }
}

#[test]
fn chart_grid_retries_a_shared_atom_at_a_true_signed_seam() {
    use crate::geometry::{ChartMetric as _, Point, TopologyDomain};
    let frame = crate::geographic::GeographicFrame::crs84();
    let model = crate::crs::metric_model(Some("OGC:CRS84")).unwrap();
    let metric = crate::crs::GeodesicMetric::from_model(&model).unwrap();
    let access = || Ok(&metric);
    let context = SourceArcContext::new(TopologyDomain::Chart(frame), Some(&access));
    let run = |parts, op, budget| {
        let mut work = GridWork::new("Chart shared bundle versus detached host", budget);
        GeographicGrid {
            size: (1., 1.),
            origin: (0., 0.),
            context: &context,
            work: &mut work,
        }
        .aggregate(&rows(parts, &[]), op)
    };
    let original = parse("POINT ZM(155.4 71.99 100 900)");
    for reverse in [false, true] {
        let cap = parse(if reverse {
            "POLYGON ZM((135 70.25 0 100,45 70.25 30 100,-45 78 20 100,-135 78 10 100,135 70.25 0 100))"
        } else {
            "POLYGON ZM((135 70.25 0 100,-135 78 10 100,-45 78 20 100,45 70.25 30 100,135 70.25 0 100))"
        });
        let line = parse(if reverse {
            "LINESTRING ZM(180 74.125 220 100,135 70.25 200 100)"
        } else {
            "LINESTRING ZM(135 70.25 200 100,180 74.125 220 100)"
        });
        let inputs = if reverse {
            vec![original.clone(), line, cap]
        } else {
            vec![cap, line, original.clone()]
        };
        assert!(ready(run(inputs.clone(), OverlayOp::Intersection, 500_000).unwrap()).is_empty());
        let union = ready(run(inputs.clone(), OverlayOp::Union, 500_000).unwrap());
        let Shape::GeometryCollection(parts) = &union else {
            panic!("expected a cap and a detached point: {union:?}");
        };
        let point = parse("POINT ZM(155 72 100 900)");
        assert!(parts.iter().any(|shape| shape == &point));
        let cap = parts.iter().find_map(as_polygon).unwrap();
        let site = cap
            .shell()
            .unwrap()
            .coords()
            .points()
            .find(|p| p.x > 135. && p.x < 180.)
            .expect("the shared boundary needs a source-backed bend");
        assert!(
            ready(
                run(
                    vec![Shape::Polygon(cap.clone()), point],
                    OverlayOp::Intersection,
                    500_000
                )
                .unwrap()
            )
            .is_empty()
        );
        let (x, y) = (site.x, site.y);
        let lo = (x - 135. - 0.5).max((y - 0.5 - 70.25) * 360. / 31.);
        let hi = (x - 135. + 0.5).min((y + 0.5 - 70.25) * 360. / 31.);
        assert!(lo < hi, "both owners must back the published visit");
        let clock = f64::midpoint(lo, hi);
        let sample = |end_x: f64, end_y: f64, a: f64, b: f64| -> f64 {
            let edge = crate::crs::ChartEdge::new(
                Point::new_raw_xy(0., 70.25),
                Point::new_raw_xy(end_x, end_y),
                frame,
            )
            .unwrap();
            let fraction = metric
                .chart_edge_interval_length(&edge, 0., clock / end_x)
                .unwrap()
                / metric.chart_edge_interval_length(&edge, 0., 1.).unwrap();
            a + (b - a) * fraction
        };
        let expected = f64::midpoint(sample(90., 78., 0., 10.), sample(45., 74.125, 200., 220.));
        let mark = parse(&format!("POINT({x} {y})"));
        let Shape::Point(out) =
            ready(run(vec![union.clone(), mark], OverlayOp::Intersection, 500_000).unwrap())
        else {
            panic!("the emitted contact must re-ingress")
        };
        assert_eq!((out.x, out.y, out.m()), (x, y, Some(100.)));
        assert!(
            (out.z().unwrap() - expected).abs() < 1e-8,
            "got {out:?}, expected {expected}"
        );
        let seam_z = f64::midpoint(sample(90., 78., 0., 10.), 220.);
        // The seam is fixed at cap t=1/2, not the optional knot's clock.
        let edge = crate::crs::ChartEdge::new(
            Point::new_raw_xy(0., 70.25),
            Point::new_raw_xy(90., 78.),
            frame,
        )
        .unwrap();
        let seam_z = seam_z
            + 5. * (metric.chart_edge_interval_length(&edge, 0., 0.5).unwrap()
                - metric
                    .chart_edge_interval_length(&edge, 0., clock / 90.)
                    .unwrap())
                / metric.chart_edge_interval_length(&edge, 0., 1.).unwrap();
        for lon in [180., -180.] {
            let probe = parse(&format!("POINT({lon} 74)"));
            let Shape::Point(p) =
                ready(run(vec![union.clone(), probe], OverlayOp::Intersection, 500_000).unwrap())
            else {
                panic!("true seam contact must re-ingress")
            };
            assert_eq!((p.y, p.m()), (74., Some(100.)));
            assert!(
                (p.z().unwrap() - seam_z).abs() < 1e-8,
                "seam {p:?}, expected {seam_z}"
            );
        }
        assert!(matches!(
            run(inputs, OverlayOp::Union, 40).unwrap_err().kind(),
            crate::error::ErrorKind::Geometry(GeometryErrorKind::GeographicGridWorkLimit { .. })
        ));
    }
}

#[test]
fn chart_grid_composes_consecutive_shared_atoms_at_a_pinned_station() {
    use crate::geometry::{ChartMetric as _, Point, TopologyDomain};
    let frame = crate::geographic::GeographicFrame::crs84();
    let model = crate::crs::metric_model(Some("OGC:CRS84")).unwrap();
    let metric = crate::crs::GeodesicMetric::from_model(&model).unwrap();
    let access = || Ok(&metric);
    let context = SourceArcContext::new(TopologyDomain::Chart(frame), Some(&access));
    let run = |parts, op, budget| {
        let mut work = GridWork::new("Chart consecutive shared atoms", budget);
        GeographicGrid {
            size: (1., 1.),
            origin: (0., 0.),
            context: &context,
            work: &mut work,
        }
        .aggregate(&rows(parts, &[]), op)
    };
    let outside = parse("POINT ZM(4.08 71.99 100 900)");
    let inside = parse("POINT ZM(13.52 76.2 130 300)");
    for reverse in [false, true] {
        let cap = parse(if reverse {
            "POLYGON ZM((0 70.25 0 100,-90 70.25 30 100,-180 78 20 100,90 78 10 100,18 78 10 100,0 70.25 0 100))"
        } else {
            "POLYGON ZM((0 70.25 0 100,18 78 10 100,90 78 10 100,180 78 20 100,-90 70.25 30 100,0 70.25 0 100))"
        });
        let a = parse(if reverse {
            "LINESTRING ZM(9 74.125 220 100,0 70.25 200 100)"
        } else {
            "LINESTRING ZM(0 70.25 200 100,9 74.125 220 100)"
        });
        let b = parse(if reverse {
            "LINESTRING ZM(18 78 320 100,9 74.125 300 100)"
        } else {
            "LINESTRING ZM(9 74.125 300 100,18 78 320 100)"
        });
        let inputs = if reverse {
            vec![inside.clone(), outside.clone(), b, a, cap]
        } else {
            vec![cap, a, b, outside.clone(), inside.clone()]
        };
        let budget = 4_000_000;
        let union = ready(run(inputs.clone(), OverlayOp::Union, budget).unwrap());
        assert!(ready(run(inputs.clone(), OverlayOp::Intersection, budget).unwrap()).is_empty());
        let Shape::GeometryCollection(parts) = &union else {
            panic!("cap and independent exterior point: {union:?}")
        };
        assert!(
            parts
                .iter()
                .any(|part| part == &parse("POINT ZM(4 72 100 900)"))
        );
        let drawn = parts.iter().find_map(as_polygon).unwrap();
        let occupied = parse("POINT(14 76)");
        let outside_site = parse("POINT(4 72)");
        assert_eq!(
            ready(
                run(
                    vec![Shape::Polygon(drawn.clone()), occupied.clone()],
                    OverlayOp::Intersection,
                    budget
                )
                .unwrap()
            ),
            occupied
        );
        assert!(
            ready(
                run(
                    vec![Shape::Polygon(drawn.clone()), outside_site.clone()],
                    OverlayOp::Intersection,
                    budget
                )
                .unwrap()
            )
            .is_empty()
        );
        // Either isolated repair leaves the other host on the wrong side.
        let left_only = parse("POLYGON((0 70,3 72,9 74,18 78,90 78,180 78,-90 70,0 70))");
        let right_only = parse("POLYGON((0 70,9 74,15 76,18 78,90 78,180 78,-90 70,0 70))");
        assert!(
            ready(run(vec![left_only, occupied], OverlayOp::Intersection, budget).unwrap())
                .is_empty()
        );
        assert!(
            !ready(
                run(
                    vec![right_only, outside_site],
                    OverlayOp::Intersection,
                    budget
                )
                .unwrap()
            )
            .is_empty()
        );
        let sample = |[x0, y0]: [f64; 2], [x1, y1]: [f64; 2], x: f64, z0: f64, z1: f64| -> f64 {
            let edge = crate::crs::ChartEdge::new(
                Point::new_raw_xy(x0, y0),
                Point::new_raw_xy(x1, y1),
                frame,
            )
            .unwrap();
            let f = metric
                .chart_edge_interval_length(&edge, 0., (x - x0) / (x1 - x0))
                .unwrap()
                / metric.chart_edge_interval_length(&edge, 0., 1.).unwrap();
            z0 + (z1 - z0) * f
        };
        let vertices = drawn.shell().unwrap().coords().points().collect::<Vec<_>>();
        let pin_z = (sample([0., 70.25], [18., 78.], 9., 0., 10.) + 220. + 300.) / 3.;
        let left = vertices
            .iter()
            .find(|p| 0. < p.x && p.x < 9.)
            .expect("left atom repair");
        let right = vertices
            .iter()
            .find(|p| 9. < p.x && p.x < 18.)
            .expect("right atom repair");
        let original_x = |p: &Point| {
            let lo = (p.x - 0.5).max((p.y - 0.5 - 70.25) * 72. / 31.);
            let hi = (p.x + 0.5).min((p.y + 0.5 - 70.25) * 72. / 31.);
            assert!(lo < hi, "owner preimage");
            f64::midpoint(lo, hi)
        };
        let a = original_x(left);
        let b = original_x(right);
        for (x, y, z) in [
            (9., 74., pin_z),
            (
                left.x,
                left.y,
                f64::midpoint(
                    sample([0., 70.25], [18., 78.], a, 0., 10.),
                    sample([0., 70.25], [9., 74.125], a, 200., 220.),
                ),
            ),
            (
                right.x,
                right.y,
                f64::midpoint(
                    sample([0., 70.25], [18., 78.], b, 0., 10.),
                    sample([9., 74.125], [18., 78.], b, 300., 320.),
                ),
            ),
        ] {
            let p = parse(&format!("POINT({x} {y})"));
            let Shape::Point(out) =
                ready(run(vec![union.clone(), p], OverlayOp::Intersection, budget).unwrap())
            else {
                panic!("literal re-ingress")
            };
            assert_eq!((out.x, out.y, out.m()), (x, y, Some(100.)));
            assert!((out.z().unwrap() - z).abs() < 1e-8, "{out:?} expected {z}");
        }
        assert!(matches!(
            run(inputs, OverlayOp::Union, 40).unwrap_err().kind(),
            crate::error::ErrorKind::Geometry(GeometryErrorKind::GeographicGridWorkLimit { .. })
        ));
    }
}

#[test]
fn chart_grid_composes_shared_and_unshared_bends_at_a_pinned_station() {
    use crate::geometry::{ChartMetric as _, Point, TopologyDomain};
    let frame = crate::geographic::GeographicFrame::crs84();
    let model = crate::crs::metric_model(Some("OGC:CRS84")).unwrap();
    let metric = crate::crs::GeodesicMetric::from_model(&model).unwrap();
    let access = || Ok(&metric);
    let context = SourceArcContext::new(TopologyDomain::Chart(frame), Some(&access));
    let run = |parts, op, budget| {
        let mut work = GridWork::new("Chart shared and ordinary continuation", budget);
        GeographicGrid {
            size: (1., 1.),
            origin: (0., 0.),
            context: &context,
            work: &mut work,
        }
        .aggregate(&rows(parts, &[]), op)
    };
    let outside = parse("POINT ZM(4.08 71.99 100 900)");
    let inside = parse("POINT ZM(13.52 76.2 130 300)");
    for reverse in [false, true] {
        let cap = parse(if reverse {
            "POLYGON ZM((0 70.25 0 100,-90 70.25 30 100,-180 78 20 100,90 78 10 100,18 78 10 100,0 70.25 0 100))"
        } else {
            "POLYGON ZM((0 70.25 0 100,18 78 10 100,90 78 10 100,180 78 20 100,-90 70.25 30 100,0 70.25 0 100))"
        });
        let a = parse(if reverse {
            "LINESTRING ZM(9 74.125 220 100,0 70.25 200 100)"
        } else {
            "LINESTRING ZM(0 70.25 200 100,9 74.125 220 100)"
        });
        let inputs = if reverse {
            vec![inside.clone(), outside.clone(), a, cap]
        } else {
            vec![cap, a, outside.clone(), inside.clone()]
        };
        let budget = 4_000_000;
        let union = ready(run(inputs.clone(), OverlayOp::Union, budget).unwrap());
        assert!(ready(run(inputs.clone(), OverlayOp::Intersection, budget).unwrap()).is_empty());
        let Shape::GeometryCollection(parts) = &union else {
            panic!("cap and independent exterior point: {union:?}")
        };
        assert!(
            parts
                .iter()
                .any(|part| part == &parse("POINT ZM(4 72 100 900)"))
        );
        let drawn = parts.iter().find_map(as_polygon).unwrap();
        let occupied = parse("POINT(14 76)");
        let outside_site = parse("POINT(4 72)");
        assert_eq!(
            ready(
                run(
                    vec![Shape::Polygon(drawn.clone()), occupied.clone()],
                    OverlayOp::Intersection,
                    budget
                )
                .unwrap()
            ),
            occupied
        );
        assert!(
            ready(
                run(
                    vec![Shape::Polygon(drawn.clone()), outside_site.clone()],
                    OverlayOp::Intersection,
                    budget
                )
                .unwrap()
            )
            .is_empty()
        );
        // Either isolated repair leaves the other host on the wrong side.
        let left_only = parse("POLYGON((0 70,3 72,9 74,18 78,90 78,180 78,-90 70,0 70))");
        let right_only = parse("POLYGON((0 70,9 74,15 76,18 78,90 78,180 78,-90 70,0 70))");
        assert!(
            ready(run(vec![left_only, occupied], OverlayOp::Intersection, budget).unwrap())
                .is_empty()
        );
        assert!(
            !ready(
                run(
                    vec![right_only, outside_site],
                    OverlayOp::Intersection,
                    budget
                )
                .unwrap()
            )
            .is_empty()
        );
        let sample = |[x0, y0]: [f64; 2], [x1, y1]: [f64; 2], x: f64, z0: f64, z1: f64| -> f64 {
            let edge = crate::crs::ChartEdge::new(
                Point::new_raw_xy(x0, y0),
                Point::new_raw_xy(x1, y1),
                frame,
            )
            .unwrap();
            let f = metric
                .chart_edge_interval_length(&edge, 0., (x - x0) / (x1 - x0))
                .unwrap()
                / metric.chart_edge_interval_length(&edge, 0., 1.).unwrap();
            z0 + (z1 - z0) * f
        };
        let vertices = drawn.shell().unwrap().coords().points().collect::<Vec<_>>();
        let pin_z = f64::midpoint(sample([0., 70.25], [18., 78.], 9., 0., 10.), 220.);
        let left = vertices
            .iter()
            .find(|p| 0. < p.x && p.x < 9.)
            .expect("left atom repair");
        let right = vertices
            .iter()
            .find(|p| 9. < p.x && p.x < 18.)
            .expect("right atom repair");
        let original_x = |p: &Point| {
            let lo = (p.x - 0.5).max((p.y - 0.5 - 70.25) * 72. / 31.);
            let hi = (p.x + 0.5).min((p.y + 0.5 - 70.25) * 72. / 31.);
            assert!(lo < hi, "owner preimage");
            f64::midpoint(lo, hi)
        };
        let a = original_x(left);
        let b = original_x(right);
        for (x, y, z) in [
            (9., 74., pin_z),
            (
                left.x,
                left.y,
                f64::midpoint(
                    sample([0., 70.25], [18., 78.], a, 0., 10.),
                    sample([0., 70.25], [9., 74.125], a, 200., 220.),
                ),
            ),
            (
                right.x,
                right.y,
                sample([0., 70.25], [18., 78.], b, 0., 10.),
            ),
        ] {
            let p = parse(&format!("POINT({x} {y})"));
            let Shape::Point(out) =
                ready(run(vec![union.clone(), p], OverlayOp::Intersection, budget).unwrap())
            else {
                panic!("literal re-ingress")
            };
            assert_eq!((out.x, out.y, out.m()), (x, y, Some(100.)));
            assert!((out.z().unwrap() - z).abs() < 1e-8, "{out:?} expected {z}");
        }
        assert!(matches!(
            run(inputs, OverlayOp::Union, 40).unwrap_err().kind(),
            crate::error::ErrorKind::Geometry(GeometryErrorKind::GeographicGridWorkLimit { .. })
        ));
    }
}

#[test]
fn chart_grid_reaches_a_host_word_without_strict_prefix_progress() {
    let frame = crate::geographic::GeographicFrame::crs84();
    let context = SourceArcContext::<crate::crs::GeodesicMetric>::new(
        crate::geometry::TopologyDomain::Chart(frame),
        None,
    );
    let run = |parts, op, budget| {
        let mut work = GridWork::new("Chart no strict host progress", budget);
        GeographicGrid {
            size: (1., 1.),
            origin: (0., 0.),
            context: &context,
            work: &mut work,
        }
        .aggregate(&rows(parts, &[]), op)
    };
    for reverse in [false, true] {
        let cap = parse(if reverse {
            "POLYGON((0 69.625,-90 70,-180 78,90 78,5 72.875,0 69.625))"
        } else {
            "POLYGON((0 69.625,5 72.875,90 78,180 78,-90 70,0 69.625))"
        });
        let line = parse(if reverse {
            "LINESTRING(135 78,90 78)"
        } else {
            "LINESTRING(90 78,135 78)"
        });
        let inputs = vec![
            cap,
            line,
            parse("POINT(1 70)"),
            parse("POINT(4 72)"),
            parse("POINT(2 71)"),
        ];
        assert!(ready(run(inputs.clone(), OverlayOp::Intersection, 500_000).unwrap()).is_empty());
        let union = ready(run(inputs.clone(), OverlayOp::Union, 500_000).unwrap());
        let Shape::GeometryCollection(parts) = union else {
            panic!("expected cap and two detached points")
        };
        let polygon = parts
            .iter()
            .find(|part| matches!(part, Shape::Polygon(_)))
            .expect("surviving cap");
        let mut detached = parts.iter().filter_map(point_xy).collect::<Vec<_>>();
        detached.sort_unstable_by(|a, b| a.0.total_cmp(&b.0));
        assert_eq!(detached, [(1., 70.), (4., 72.)]);
        let probe = parse("MULTIPOINT((1 70),(4 72),(2 71))");
        assert_eq!(
            ready(
                run(
                    vec![polygon.clone(), probe],
                    OverlayOp::Intersection,
                    500_000
                )
                .unwrap()
            ),
            parse("POINT(2 71)")
        );
        assert!(matches!(
            run(inputs, OverlayOp::Union, 40).unwrap_err().kind(),
            crate::error::ErrorKind::Geometry(GeometryErrorKind::GeographicGridWorkLimit { .. })
        ));
    }
}

#[test]
fn chart_grid_resumes_deferred_host_repair_from_an_original_shared_word() {
    let frame = crate::geographic::GeographicFrame::crs84();
    let context = SourceArcContext::<crate::crs::GeodesicMetric>::new(
        crate::geometry::TopologyDomain::Chart(frame),
        None,
    );
    let run = |parts, op, budget| {
        let mut work = GridWork::new("Chart shared-seeded deferred continuation", budget);
        GeographicGrid {
            size: (1., 1.),
            origin: (0., 0.),
            context: &context,
            work: &mut work,
        }
        .aggregate(&rows(parts, &[]), op)
    };
    for reverse in [false, true] {
        let cap = parse(if reverse {
            "POLYGON((0 69.625,-90 70,-180 81,90 81,29 80.875,24 77.625,2 72.625,0 69.625))"
        } else {
            "POLYGON((0 69.625,2 72.625,24 77.625,29 80.875,90 81,180 81,-90 70,0 69.625))"
        });
        let line = parse(if reverse {
            "LINESTRING(2 72.625,0 69.625)"
        } else {
            "LINESTRING(0 69.625,2 72.625)"
        });
        let inputs = vec![
            cap,
            line,
            parse("POINT(0.625 70.625)"),
            parse("POINT(25 78)"),
            parse("POINT(28 80)"),
            parse("POINT(26 79)"),
        ];
        let budget = 4_000_000;
        assert!(ready(run(inputs.clone(), OverlayOp::Intersection, budget).unwrap()).is_empty());
        let union = ready(run(inputs.clone(), OverlayOp::Union, budget).unwrap());
        let Shape::GeometryCollection(parts) = union else {
            panic!("expected cap plus two open-host exterior points")
        };
        let cap = parts
            .iter()
            .find(|part| matches!(part, Shape::Polygon(_)))
            .expect("surviving cap");
        let marks = parse("MULTIPOINT((1 71),(25 78),(28 80),(26 79))");
        let shape = ready(run(vec![cap.clone(), marks], OverlayOp::Intersection, budget).unwrap());
        let Shape::MultiPoint(points) = shape else {
            panic!("expected both protected interior hosts")
        };
        let mut sites = points.points().map(|p| (p.x, p.y)).collect::<Vec<_>>();
        sites.sort_unstable_by(|a, b| a.0.total_cmp(&b.0));
        assert_eq!(sites, [(1., 71.), (26., 79.)]);
        let mut detached = parts.iter().filter_map(point_xy).collect::<Vec<_>>();
        detached.sort_unstable_by(|a, b| a.0.total_cmp(&b.0));
        assert_eq!(detached, [(25., 78.), (28., 80.)]);
        assert!(matches!(
            run(inputs, OverlayOp::Union, 40).unwrap_err().kind(),
            crate::error::ErrorKind::Geometry(GeometryErrorKind::GeographicGridWorkLimit { .. })
        ));
    }
}

#[test]
fn chart_grid_simultaneous_complement_visit_control() {
    use crate::geometry::types::{SurfaceRing, SurfaceSide};
    use crate::geometry::{Polygon, Strictness, TopologyDomain};
    let frame = crate::geographic::GeographicFrame::crs84();
    let domain = TopologyDomain::Chart(frame);
    let south = |cap: Shape| {
        let Shape::Polygon(p) = cap else {
            unreachable!()
        };
        Shape::Polygon(Polygon::surface(
            SurfaceRing::new(p.shell().unwrap().clone(), SurfaceSide::Right),
            vec![],
        ))
    };
    let cap = parse("POLYGON((-80 74,80 75,180 74,-80 74))");
    let complement = south(cap.clone());
    let west = parse("POLYGON((-108 74,-36 74,108 75,180 74,-108 74))");
    let east = parse("POLYGON((-108 74,36 75,108 75,180 74,-108 74))");
    let authored = parse("MULTIPOINT((-36 73.875),(36 75))");
    let images = parse("MULTIPOINT((-36 74),(36 75))");
    let gap = parse("POINT(0 74.5)");
    let ordinary =
        |parts: &[Shape], op| overlay_all(parts, domain, op, Strictness::Lenient).unwrap();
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
    // Author each exact candidate knot with its derived original
    // arclength sample, independently for both original rim owners.
    let model = crate::crs::metric_model(Some("OGC:CRS84")).unwrap();
    let metric = crate::crs::GeodesicMetric::from_model(&model).unwrap();
    let access = || Ok(&metric);
    let measured = |parts: &[Shape], op| {
        overlay_all_with_metric(parts, domain, op, Strictness::Lenient, &access).unwrap()
    };
    let marks = parse("MULTIPOINT ZM((-36 74 777 200),(36 75 999 300))");
    for ((x, y), rim_z, root_z) in [
        ((-36., 74.), 45.002_410_903_822_344, 777.),
        ((36., 75.), 117.003_147_440_658_9, 999.),
    ] {
        let cap = parse(&format!(
            "POLYGON ZM((-108 74 0 100,{x} {y} {rim_z} 100,108 75 160 100,180 74 100 100,-108 74 0 100))"
        ));
        let other = rim_z + 200.;
        let complement = south(parse(&format!(
            "POLYGON ZM((-108 74 200 100,{x} {y} {other} 100,108 75 360 100,180 74 300 100,-108 74 200 100))"
        )));
        for parts in [[cap.clone(), complement.clone(), marks.clone()], [
            marks.clone(),
            complement,
            cap,
        ]] {
            let selected = measured(&parts, OverlayOp::Intersection);
            let full = measured(&parts, OverlayOp::Union);
            let Shape::Point(point) = selected else {
                panic!("expected selected isolated contact")
            };
            assert_eq!((point.x, point.y, point.m()), (x, y, None));
            assert!((point.z().unwrap() - (rim_z + other + root_z) / 3.).abs() < 1e-9);
            assert_eq!(ordinary(&[full, gap.clone()], OverlayOp::Intersection), gap);
        }
    }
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
    for reverse in [false, true] {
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
        for order in [[0, 1, 2], [0, 2, 1], [1, 0, 2], [1, 2, 0], [2, 0, 1], [
            2, 1, 0,
        ]] {
            let inputs = order.map(|i| members[i].clone()).to_vec();
            let (result, _) = run(inputs.clone(), OverlayOp::Union, 500_000);
            let full = ready(result.unwrap());
            assert!(matches!(&full, Shape::Polygon(p) if p.is_full()));
            assert_eq!(ordinary(&[full, gap.clone()], OverlayOp::Intersection), gap);
            let (result, spent) = run(inputs.clone(), OverlayOp::Intersection, 500_000);
            let result = ready(result.unwrap());
            for hit in [
                result.clone(),
                measured(&[result, parse("POINT(36 75)")], OverlayOp::Intersection),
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
                let (limited, _) = run(inputs, OverlayOp::Intersection, spent - 1);
                assert!(matches!(
                    limited.unwrap_err().kind(),
                    crate::error::ErrorKind::Geometry(
                        GeometryErrorKind::GeographicGridWorkLimit { .. }
                    )
                ));
            }
        }
    }
}

#[test]
fn chart_grid_partial_forced_wire_interval() {
    use crate::geometry::{Strictness, TopologyDomain};
    let domain = TopologyDomain::Chart(crate::geographic::GeographicFrame::crs84());
    let cap = parse("POLYGON((0 74.25,8 74.25,90 78,180 78,-90 74.25,0 74.25))");
    let lines = parse("MULTILINESTRING((1 74.25,2 74.25),(3.25 73.875,9.75 73.875))");
    let backed = parse("POLYGON((0 74,1 74,2 74,3 74,8 74,90 78,180 78,-90 74,0 74))");
    let drawn = parse("MULTILINESTRING((1 74,2 74),(3 74,8 74,10 74))");
    let ordinary = |a, b, op| overlay_all(&[a, b], domain, op, Strictness::Lenient).unwrap();
    let op = OverlayOp::Intersection;
    assert_eq!(
        ordinary(cap, lines, op),
        parse("LINESTRING(1 74.25,2 74.25)")
    );
    let output = ordinary(backed.clone(), drawn.clone(), op);
    for probe in ["POINT(1.5 74)", "POINT(7.5 74)"] {
        assert_eq!(ordinary(output.clone(), parse(probe), op), parse(probe));
    }
    for probe in ["POINT(2.5 74)", "POINT(9 74)"] {
        assert!(ordinary(output.clone(), parse(probe), op).is_empty());
    }
    assert!(
        !ordinary(
            ordinary(backed, drawn, OverlayOp::Union),
            parse("POINT(9 74)"),
            op
        )
        .is_empty()
    );
    let model = crate::crs::metric_model(Some("OGC:CRS84")).unwrap();
    let metric = crate::crs::GeodesicMetric::from_model(&model).unwrap();
    let access = || Ok(&metric);
    let context = SourceArcContext::new(domain, Some(&access));
    let cap = parse(
        "POLYGON ZM((0 74.25 0 100,8 74.25 80 100,90 78 90 100,180 78 180 100,-90 74.25 270 100,0 74.25 0 100))",
    );
    let lines = parse(
        "MULTILINESTRING ZM((1 74.25 100 100,2 74.25 200 100),(3.25 73.875 325 100,9.75 73.875 975 100))",
    );
    let run = |op, limit| {
        let mut work = GridWork::new("Chart forced subrange only", limit);
        GeographicGrid {
            size: (1., 1.),
            origin: (0., 0.),
            context: &context,
            work: &mut work,
        }
        .aggregate(&rows(vec![cap.clone(), lines.clone()], &[]), op)
    };
    let output = ready(run(OverlayOp::Intersection, 1_000_000).unwrap());
    let union = ready(run(OverlayOp::Union, 1_000_000).unwrap());
    let read = |shape, p| {
        overlay_all_with_metric(
            &[shape, parse(p)],
            domain,
            OverlayOp::Intersection,
            Strictness::Lenient,
            &access,
        )
        .unwrap()
    };
    for (p, z) in [
        ("POINT(1 74)", 55.),
        ("POINT(2 74)", 110.),
        ("POINT(3 74)", 177.5),
        ("POINT(8 74)", 440.),
    ] {
        let Shape::Point(point) = read(output.clone(), p) else {
            panic!("missing shared endpoint {p}");
        };
        assert_eq!(point.m(), Some(100.));
        assert!(
            (point.z().unwrap() - z).abs() < 1e-9,
            "{point:?} expected {z}"
        );
    }
    assert!(read(output.clone(), "POINT(2.5 74)").is_empty());
    assert!(read(output, "POINT(9 74)").is_empty());
    assert_eq!(
        read(union, "POINT(10 74)"),
        parse("POINT ZM(10 74 975 100)")
    );
    assert!(matches!(
        run(OverlayOp::Union, 40).unwrap_err().kind(),
        crate::error::ErrorKind::Geometry(GeometryErrorKind::GeographicGridWorkLimit { .. })
    ));
}

#[test]
fn chart_grid_distinct_original_and_forced_shared_intervals() {
    use crate::geometry::{Strictness, TopologyDomain};
    let domain = TopologyDomain::Chart(crate::geographic::GeographicFrame::crs84());
    let cap = parse("POLYGON((0 74.25,8 74.25,90 78,180 78,-90 74.25,0 74.25))");
    let lines = parse("MULTILINESTRING((1 74.25,2 74.25),(3.25 73.875,4.75 73.875))");
    let backed = parse("POLYGON((0 74,1 74,2 74,3 74,5 74,8 74,90 78,180 78,-90 74,0 74))");
    let drawn = parse("MULTILINESTRING((1 74,2 74),(3 74,5 74))");
    let ordinary = |a, b| {
        overlay_all(
            &[a, b],
            domain,
            OverlayOp::Intersection,
            Strictness::Lenient,
        )
        .unwrap()
    };
    assert_eq!(ordinary(cap, lines), parse("LINESTRING(1 74.25,2 74.25)"));
    let selected = ordinary(backed, drawn);
    for knot in ["POINT(1.5 74)", "POINT(4 74)"] {
        assert_eq!(ordinary(selected.clone(), parse(knot)), parse(knot));
    }
    let model = crate::crs::metric_model(Some("OGC:CRS84")).unwrap();
    let metric = crate::crs::GeodesicMetric::from_model(&model).unwrap();
    let access = || Ok(&metric);
    let context = SourceArcContext::new(domain, Some(&access));
    let cap = parse(
        "POLYGON ZM((0 74.25 0 100,8 74.25 80 100,90 78 90 100,180 78 180 100,-90 74.25 270 100,0 74.25 0 100))",
    );
    let lines = parse(
        "MULTILINESTRING ZM((1 74.25 100 100,2 74.25 200 100),(3.25 73.875 300 100,4.75 73.875 500 100))",
    );
    let run = |op, allowance| {
        let mut work = GridWork::new("Chart authored and forced shared strips", allowance);
        GeographicGrid {
            size: (1., 1.),
            origin: (0., 0.),
            context: &context,
            work: &mut work,
        }
        .aggregate(&rows(vec![cap.clone(), lines.clone()], &[]), op)
    };
    let union = ready(run(OverlayOp::Union, 1_000_000).unwrap());
    assert!(matches!(union, Shape::Polygon(_)));
    let output = ready(run(OverlayOp::Intersection, 1_000_000).unwrap());
    assert!(matches!(output, Shape::MultiLineString(_)));
    let read = |shape, p| {
        overlay_all_with_metric(
            &[shape, parse(p)],
            domain,
            OverlayOp::Intersection,
            Strictness::Lenient,
            &access,
        )
        .unwrap()
    };
    for (site, z) in [
        ("POINT(1 74)", 55.),
        ("POINT(2 74)", 110.),
        ("POINT(3 74)", 165.),
        ("POINT(5 74)", 275.),
    ] {
        let Shape::Point(point) = read(output.clone(), site) else {
            panic!("missing measured shared endpoint: {site}");
        };
        assert_eq!(point.m(), Some(100.));
        assert!(
            (point.z().unwrap() - z).abs() < 1e-9,
            "{point:?}, expected {z}"
        );
    }
    assert!(read(output, "POINT(2.5 74)").is_empty());
    assert!(!read(union, "POINT(4 74)").is_empty());
    assert!(matches!(
        run(OverlayOp::Union, 40).unwrap_err().kind(),
        crate::error::ErrorKind::Geometry(GeometryErrorKind::GeographicGridWorkLimit { .. })
    ));
}

#[test]
fn chart_grid_sews_original_shared_clock_across_a_codec_cut() {
    use crate::geometry::{ChartMetric as _, Point, Strictness, TopologyDomain};
    let domain = TopologyDomain::Chart(crate::geographic::GeographicFrame::crs84());
    let cap = parse("POLYGON((0 73.25,90 79,174 74.5,-178 73.25,-90 73.25,0 73.25))");
    let backed = parse("POLYGON((0 73,90 79,174 75,175 74,-178 73,-90 73,0 73))");
    let backed_line = parse("LINESTRING(-178 73,175 74,174 75)");
    let ordinary = |a, b| {
        overlay_all(
            &[a, b],
            domain,
            OverlayOp::Intersection,
            Strictness::Lenient,
        )
        .unwrap()
    };
    assert_eq!(
        ordinary(cap, parse("POINT(175.625 74.25)")),
        parse("POINT(175.625 74.25)")
    );
    assert_eq!(
        ordinary(backed.clone(), parse("POINT(176 74)")),
        parse("POINT(176 74)")
    );
    assert_eq!(
        ordinary(ordinary(backed, backed_line), parse("POINT(175 74)")),
        parse("POINT(175 74)")
    );
    let TopologyDomain::Chart(frame) = domain else {
        unreachable!()
    };
    let model = crate::crs::metric_model(Some("OGC:CRS84")).unwrap();
    let metric = crate::crs::GeodesicMetric::from_model(&model).unwrap();
    let access = || Ok(&metric);
    let context = SourceArcContext::new(domain, Some(&access));
    let cap = parse(
        "POLYGON ZM((0 73.25 10 100,90 79 20 100,174 74.625 0 100,-178 73.25 160 100,-90 73.25 80 100,0 73.25 10 100))",
    );
    let inputs = parse(
        "GEOMETRYCOLLECTION ZM(LINESTRING ZM(-178 73.25 360 100,174 74.625 200 100),POINT ZM(175.625 74.375 999 300))",
    );
    let run = |op, budget| {
        let mut work = GridWork::new("Chart shared codec-cut interval", budget);
        GeographicGrid {
            size: (1., 1.),
            origin: (0., 0.),
            context: &context,
            work: &mut work,
        }
        .aggregate(&rows(vec![cap.clone(), inputs.clone()], &[]), op)
    };
    let read = |shape, mark| {
        overlay_all_with_metric(
            &[shape, parse(mark)],
            domain,
            OverlayOp::Intersection,
            Strictness::Lenient,
            &access,
        )
        .unwrap()
    };
    let union = ready(run(OverlayOp::Union, 500_000).unwrap());
    assert!(matches!(union, Shape::Polygon(_)));
    let selected = ready(run(OverlayOp::Intersection, 500_000).unwrap());
    let Shape::GeometryCollection(parts) = &selected else {
        panic!("shared line and its independently occupied point: {selected:?}")
    };
    assert!(parts.contains(&parse("POINT ZM(176 74 999 300)")));
    let line = parts
        .iter()
        .find(|p| matches!(p, Shape::LineString(_) | Shape::MultiLineString(_)))
        .unwrap()
        .clone();
    let start = Point::new_raw_xy(174., 74.625);
    let end = Point::new_raw_xy(-178., 73.25);
    let arc = crate::crs::ChartEdge::new(start, end, frame).unwrap();
    // x windows and the upper latitude wall give (1/11,3/16).
    let t = 49. / 352.;
    let expected = 100.
        + 160. * metric.chart_edge_interval_length(&arc, 0., t).unwrap()
            / metric.chart_edge_interval_length(&arc, 0., 1.).unwrap();
    for output in [union, line] {
        let Shape::Point(knot) = read(output, "POINT(175 74)") else {
            panic!("backed shared visit must survive")
        };
        assert_eq!(knot.m(), Some(100.));
        assert!(
            (knot.z().unwrap() - expected).abs() < 1e-8,
            "{knot:?}, expected {expected}"
        );
    }
    assert!(matches!(
        run(OverlayOp::Intersection, 40).unwrap_err().kind(),
        crate::error::ErrorKind::Geometry(GeometryErrorKind::GeographicGridWorkLimit { .. })
    ));
}

#[test]
fn chart_grid_requires_both_original_atom_obligations() {
    use crate::geometry::{ChartMetric as _, Point, Strictness, TopologyDomain};
    let frame = crate::geographic::GeographicFrame::crs84();
    let domain = TopologyDomain::Chart(frame);
    let model = crate::crs::metric_model(Some("OGC:CRS84")).unwrap();
    let metric = crate::crs::GeodesicMetric::from_model(&model).unwrap();
    let access = || Ok(&metric);
    let context = SourceArcContext::new(domain, Some(&access));
    let area = parse(
        "MULTIPOLYGON ZM(((-80 74 0 100,80 75 160 100,180 74 100 100,-80 74 0 100)),((-80 -74 10 200,180 -74 110 200,80 -75 170 200,-80 -74 10 200)))",
    );
    let wire = parse(
        "MULTILINESTRING ZM((-40 71 7 100,-40 73.875 8 100),(40 71 800 100,40 74.625 900 100),(-40 -71 17 200,-40 -73.875 18 200),(40 -71 810 200,40 -74.625 1000 200))",
    );
    let drawn = parse(
        "MULTIPOLYGON(((-108 74,36 75,108 75,180 74,-108 74)),((-108 -74,180 -74,108 -75,36 -75,-108 -74)))",
    );
    let images =
        parse("MULTILINESTRING((-36 71,-36 74),(36 71,36 75),(-36 -71,-36 -74),(36 -71,36 -75))");
    let ordinary = |parts: &[Shape], op| {
        overlay_all_with_metric(parts, domain, op, Strictness::Lenient, &access).unwrap()
    };
    let (u, i, x) = (
        OverlayOp::Union,
        OverlayOp::Intersection,
        OverlayOp::SymmetricDifference,
    );
    assert!(ordinary(&[area.clone(), wire.clone()], i).is_empty());
    let expected_i = ordinary(&[drawn.clone(), images.clone()], i);
    assert!(
        ordinary(
            &[expected_i.clone(), parse("MULTIPOINT((36 -75),(36 75))")],
            x
        )
        .is_empty()
    );
    let expected_u = ordinary(&[drawn, images], u);
    let run = |parts, op, budget| {
        let mut work = GridWork::new("two independent blocked Chart atoms", budget);
        GeographicGrid {
            size: (72., 1.),
            origin: (-180., 0.),
            context: &context,
            work: &mut work,
        }
        .aggregate(&rows(parts, &[]), op)
    };
    let got_u = ready(run(vec![area.clone(), wire.clone()], u, 500_000).unwrap());
    let got_i = ready(run(vec![wire, area.clone()], i, 500_000).unwrap());
    for (actual, expected) in [(got_u, expected_u), (got_i, expected_i)] {
        assert!(ordinary(&[actual.clone(), expected], x).is_empty());
        for (sign, base, terminal, m) in [(1., 0., 900., 100.), (-1., 10., 1000., 200.)] {
            let arc = crate::crs::ChartEdge::new(
                Point::new_raw_xy(-80., sign * 74.),
                Point::new_raw_xy(80., sign * 75.),
                frame,
            )
            .unwrap();
            let fraction = metric
                .chart_edge_interval_length(&arc, 0., 29. / 40.)
                .unwrap()
                / metric.chart_edge_interval_length(&arc, 0., 1.).unwrap();
            let z = (base + 160. * fraction + terminal) / 2.;
            let mark = parse(&format!("POINT(36 {})", sign * 75.));
            let Shape::Point(hit) = ordinary(&[actual.clone(), mark], i) else {
                panic!("missing proved endpoint")
            };
            assert_eq!(hit.m(), Some(m));
            assert!((hit.z().unwrap() - z).abs() < 1e-8, "{hit:?}");
        }
    }
    // The southern east visit is now unmarked: its wire snaps to
    // -74, so the northern obstruction cannot authorize a southern gain.
    let only_one_owed = parse(
        "MULTILINESTRING((-40 71,-40 73.875),(40 71,40 74.625),(-40 -71,-40 -73.875),(40 -71,40 -74.375))",
    );
    let result = ready(run(vec![area, only_one_owed], i, 500_000).unwrap());
    assert!(ordinary(&[result, parse("POINT(36 75)")], x).is_empty());
}

#[test]
fn chart_grid_combines_independent_native_station_groups() {
    use crate::geometry::{ChartMetric as _, Point, Strictness, TopologyDomain};
    let domain = TopologyDomain::Chart(crate::geographic::GeographicFrame::crs84());
    let areas =
        parse("MULTIPOLYGON(((-80 70,80 75,180 74,-80 70)),((-80 -70,180 -74,80 -75,-80 -70)))");
    let members = parse(
        "GEOMETRYCOLLECTION(MULTILINESTRING((-12 73.25,118 76.25),(-12 -73.25,118 -76.25)),MULTIPOINT((-10 70),(-10 71),(-10 72),(69 73),(69 74),(-10 -70),(-10 -71),(-10 -72),(69 -73),(69 -74)))",
    );
    let drawn = parse(
        "MULTIPOLYGON(((-108 70,36 75,108 75,180 74,-108 70)),((-108 -70,180 -74,108 -75,36 -75,-108 -70)))",
    );
    let images = parse(
        "GEOMETRYCOLLECTION(MULTILINESTRING((-36 73,36 75,108 76),(-36 -73,36 -75,108 -76)),MULTIPOINT((-36 70),(-36 71),(-36 72),(36 73),(36 74),(-36 -70),(-36 -71),(-36 -72),(36 -73),(36 -74)))",
    );
    let ordinary =
        |parts: &[Shape], op| overlay_all(parts, domain, op, Strictness::Lenient).unwrap();
    let i = OverlayOp::Intersection;
    let u = OverlayOp::Union;
    let x = OverlayOp::SymmetricDifference;
    let before = ordinary(&[areas, members], i);
    let expected = ordinary(&[drawn.clone(), images.clone()], i);
    for (actual, expected) in [
        (
            before,
            "MULTILINESTRING((-12 73.25,118 76.25),(-12 -73.25,118 -76.25))",
        ),
        (
            expected.clone(),
            "MULTILINESTRING((-36 73,36 75,108 76),(-36 -73,36 -75,108 -76))",
        ),
    ] {
        assert!(ordinary(&[actual, parse(expected)], x).is_empty());
    }
    let expected_union = ordinary(&[drawn, images], u);
    let frame = crate::geographic::GeographicFrame::crs84();
    let model = crate::crs::metric_model(Some("OGC:CRS84")).unwrap();
    let metric = crate::crs::GeodesicMetric::from_model(&model).unwrap();
    let access = || Ok(&metric);
    let context = SourceArcContext::new(domain, Some(&access));
    let run = |inputs, op, budget| {
        let mut work = GridWork::new("two independent native stations", budget);
        GeographicGrid {
            size: (72., 1.),
            origin: (-180., 0.),
            context: &context,
            work: &mut work,
        }
        .aggregate(&rows(inputs, &[]), op)
    };
    let read = |value, mark| {
        overlay_all_with_metric(
            &[value, parse(mark)],
            domain,
            i,
            Strictness::Lenient,
            &access,
        )
        .unwrap()
    };
    let fraction = |(x, y), (u, v), t| {
        let arc =
            crate::crs::ChartEdge::new(Point::new_raw_xy(x, y), Point::new_raw_xy(u, v), frame)
                .unwrap();
        metric.chart_edge_interval_length(&arc, 0., t).unwrap()
            / metric.chart_edge_interval_length(&arc, 0., 1.).unwrap()
    };
    for reversed in [false, true] {
        let caps = parse(if reversed {
            "MULTIPOLYGON ZM(((-80 -70 10 101,80 -75 170 101,-180 -74 110 101,-80 -70 10 101)),((-80 70 0 100,-180 74 100 100,80 75 160 100,-80 70 0 100)))"
        } else {
            "MULTIPOLYGON ZM(((-80 70 0 100,80 75 160 100,180 74 100 100,-80 70 0 100)),((-80 -70 10 101,180 -74 110 101,80 -75 170 101,-80 -70 10 101)))"
        });
        let contributors = parse(if reversed {
            "GEOMETRYCOLLECTION ZM(MULTIPOINT ZM((69 -74 15 101),(69 -73 14 101),(-10 -72 13 101),(-10 -71 12 101),(-10 -70 11 101),(69 74 5 100),(69 73 4 100),(-10 72 3 100),(-10 71 2 100),(-10 70 1 100)),MULTILINESTRING ZM((118 -76.25 420 101,-12 -73.25 220 101),(118 76.25 400 100,-12 73.25 200 100)))"
        } else {
            "GEOMETRYCOLLECTION ZM(MULTILINESTRING ZM((-12 73.25 200 100,118 76.25 400 100),(-12 -73.25 220 101,118 -76.25 420 101)),MULTIPOINT ZM((-10 70 1 100),(-10 71 2 100),(-10 72 3 100),(69 73 4 100),(69 74 5 100),(-10 -70 11 101),(-10 -71 12 101),(-10 -72 13 101),(69 -73 14 101),(69 -74 15 101)))"
        });
        let inputs = if reversed {
            vec![contributors, caps]
        } else {
            vec![caps, contributors]
        };
        for (op, oracle) in [(i, &expected), (u, &expected_union)] {
            let result = ready(run(inputs.clone(), op, 500_000).unwrap());
            // Measure native selected fields independently of geometric equality.
            assert!(ordinary(&[result.clone(), oracle.clone()], x).is_empty());
            for (sign, rim_z, wire_z, m, mark) in [
                (1., 0., 200., 100., "POINT(36 75)"),
                (-1., 10., 220., 101., "POINT(36 -75)"),
            ] {
                let z = (rim_z
                    + 160. * fraction((-80., sign * 70.), (80., sign * 75.), 37. / 40.)
                    + wire_z
                    + 200. * fraction((-12., sign * 73.25), (118., sign * 76.25), 829. / 1560.))
                    / 2.;
                let Shape::Point(hit) = read(result.clone(), mark) else {
                    panic!("missing {mark}");
                };
                assert_eq!(hit.m(), Some(m));
                assert!(
                    (hit.z().unwrap() - z).abs() < 1e-8,
                    "{mark}: {hit:?} != {z}"
                );
            }
        }
        if !reversed {
            assert!(matches!(
                run(inputs, i, 40).unwrap_err().kind(),
                crate::error::ErrorKind::Geometry(
                    GeometryErrorKind::GeographicGridWorkLimit { .. }
                )
            ));
        }
    }
}

#[test]
fn chart_grid_independent_optional_visit_group() {
    use crate::geometry::{ChartMetric as _, Point, Strictness, TopologyDomain};
    let domain = TopologyDomain::Chart(crate::geographic::GeographicFrame::crs84());
    let cap = parse("POLYGON((-80 70,80 75,180 74,-80 70))");
    let members = parse(
        "GEOMETRYCOLLECTION(LINESTRING(-12 73.25,118 76.25),MULTIPOINT((-10 70),(-10 71),(-10 72),(69 73),(69 74)))",
    );
    let drawn = parse("POLYGON((-108 70,36 75,108 75,180 74,-108 70))");
    let drawn_wire = parse("LINESTRING(-36 73,36 75,108 76)");
    let images = parse(
        "GEOMETRYCOLLECTION(LINESTRING(-36 73,36 75,108 76),MULTIPOINT((-36 70),(-36 71),(-36 72),(36 73),(36 74)))",
    );
    let ordinary = |a, b| {
        overlay_all(
            &[a, b],
            domain,
            OverlayOp::Intersection,
            Strictness::Lenient,
        )
        .unwrap()
    };
    let Shape::LineString(original) = ordinary(cap, members) else {
        panic!("only the interior wire is selected");
    };
    let vertices = original.points().map(|p| (p.x, p.y)).collect::<Vec<_>>();
    assert_eq!(vertices.first(), Some(&(-12., 73.25)));
    assert_eq!(vertices.last(), Some(&(118., 76.25)));
    assert!(
        vertices
            .iter()
            .all(|&(x, y)| (y - 73.25) * 130. == (x + 12.) * 3.)
    );
    let selected = ordinary(drawn, images);
    assert_eq!(
        ordinary(selected.clone(), parse("POINT(36 75)")),
        parse("POINT(36 75)")
    );
    assert_eq!(ordinary(selected, drawn_wire.clone()), drawn_wire);
    let model = crate::crs::metric_model(Some("OGC:CRS84")).unwrap();
    let metric = crate::crs::GeodesicMetric::from_model(&model).unwrap();
    let access = || Ok(&metric);
    let measured_context = SourceArcContext::new(domain, Some(&access));
    let run = |inputs, op, budget| {
        let mut work = GridWork::new("Chart two optional visits at one site", budget);
        GeographicGrid {
            size: (72., 1.),
            origin: (-180., 0.),
            context: &measured_context,
            work: &mut work,
        }
        .aggregate(&rows(inputs, &[]), op)
    };
    let cap = parse("POLYGON ZM((-80 70 0 100,80 75 160 100,180 74 100 100,-80 70 0 100))");
    let members = parse(
        "GEOMETRYCOLLECTION ZM(LINESTRING ZM(-12 73.25 200 100,118 76.25 400 100),MULTIPOINT ZM((-10 70 1 100),(-10 71 2 100),(-10 72 3 100),(69 73 4 100),(69 74 5 100)))",
    );
    let read = |shape, mark| {
        overlay_all_with_metric(
            &[shape, parse(mark)],
            domain,
            OverlayOp::Intersection,
            Strictness::Lenient,
            &access,
        )
        .unwrap()
    };
    let selected = ready(
        run(
            vec![cap.clone(), members.clone()],
            OverlayOp::Intersection,
            500_000,
        )
        .unwrap(),
    );
    let Shape::LineString(line) = &selected else {
        panic!("only the interior wire: {selected:?}")
    };
    assert_eq!(line.points().count(), 3);
    assert!(read(selected.clone(), "POINT(-36 72)").is_empty());
    let union = ready(
        run(
            vec![cap.clone(), members.clone()],
            OverlayOp::Union,
            500_000,
        )
        .unwrap(),
    );
    assert!(!read(union.clone(), "POINT(-36 72)").is_empty());
    assert!(!read(union.clone(), "POINT(0 85)").is_empty());
    let TopologyDomain::Chart(frame) = domain else {
        unreachable!()
    };
    let f = |(x, y), (u, v), t| {
        let arc =
            crate::crs::ChartEdge::new(Point::new_raw_xy(x, y), Point::new_raw_xy(u, v), frame)
                .unwrap();
        metric.chart_edge_interval_length(&arc, 0., t).unwrap()
            / metric.chart_edge_interval_length(&arc, 0., 1.).unwrap()
    };
    let z = (160. * f((-80., 70.), (80., 75.), 37. / 40.)
        + 200.
        + 200. * f((-12., 73.25), (118., 76.25), 829. / 1560.))
        / 2.;
    for shape in [selected, union] {
        let Shape::Point(hit) = read(shape, "POINT(36 75)") else {
            panic!("backed physical site did not read back")
        };
        assert_eq!(hit.m(), Some(100.));
        assert!(
            (hit.z().unwrap() - z).abs() < 1e-8,
            "{hit:?}, expected Z {z}"
        );
    }
    assert!(matches!(
        run(vec![cap.clone(), members], OverlayOp::Intersection, 40)
            .unwrap_err()
            .kind(),
        crate::error::ErrorKind::Geometry(GeometryErrorKind::GeographicGridWorkLimit { .. })
    ));
    let neighbor = parse(
        "GEOMETRYCOLLECTION(LINESTRING(-12 73.25,118 76.25),MULTIPOINT((-10 70),(-10 71),(69 73)))",
    );
    let output = ready(run(vec![cap, neighbor], OverlayOp::Union, 500_000).unwrap());
    assert!(!read(output, "POINT(36 74)").is_empty());
}

#[test]
fn chart_grid_backs_an_independent_wire_turn_at_the_wide_rim() {
    use crate::geometry::{Strictness, TopologyDomain};
    let frame = crate::geographic::GeographicFrame::crs84();
    let domain = TopologyDomain::Chart(frame);
    let context = SourceArcContext::<crate::crs::GeodesicMetric>::new(domain, None);
    let cap = parse("POLYGON((-80 74,80 75,180 74,-80 74))");
    let lines = parse("MULTILINESTRING((-40 71,-40 73.875),(-20 77,40 75,100 79))");
    let drawn = parse("POLYGON((-108 74,36 75,108 75,180 74,-108 74))");
    let images = parse("MULTILINESTRING((-36 71,-36 74),(-36 77,36 75,108 79))");
    let intersection = |a, b| {
        overlay_all(
            &[a, b],
            domain,
            OverlayOp::Intersection,
            Strictness::Lenient,
        )
        .unwrap()
    };
    assert_eq!(
        intersection(cap.clone(), lines.clone()),
        parse("LINESTRING(-20 77,40 75,100 79)")
    );
    assert_eq!(
        intersection(drawn, images),
        parse("LINESTRING(-36 77,36 75,108 79)")
    );
    let inputs = rows(vec![cap, lines], &[]);
    let run = |op, budget| {
        let mut work = GridWork::new("Chart independent backed wire turn", budget);
        GeographicGrid {
            size: (72., 1.),
            origin: (-180., 0.),
            context: &context,
            work: &mut work,
        }
        .aggregate(&inputs, op)
    };
    let clipped = ready(run(OverlayOp::Intersection, 500_000).unwrap());
    let Shape::LineString(line) = &clipped else {
        panic!("one retained wire: {clipped:?}");
    };
    assert_eq!(line.points().count(), 3);
    assert_eq!(
        intersection(clipped.clone(), parse("POINT(36 75)")),
        parse("POINT(36 75)")
    );
    assert!(intersection(clipped, parse("POINT(-36 74)")).is_empty());
    let union = ready(run(OverlayOp::Union, 500_000).unwrap());
    let Shape::GeometryCollection(parts) = &union else {
        panic!("cap and exterior wire: {union:?}");
    };
    assert_eq!(parts.len(), 2);
    assert!(!intersection(union, parse("POINT(-36 74)")).is_empty());
    assert!(matches!(
        run(OverlayOp::Intersection, 40).unwrap_err().kind(),
        crate::error::ErrorKind::Geometry(GeometryErrorKind::GeographicGridWorkLimit { .. })
    ));
}

#[test]
fn chart_grid_backs_a_distinct_line_endpoint_at_the_wide_rim() {
    use crate::geometry::{ChartMetric as _, Point, Strictness, TopologyDomain};
    let frame = crate::geographic::GeographicFrame::crs84();
    let domain = TopologyDomain::Chart(frame);
    let model = crate::crs::metric_model(Some("OGC:CRS84")).unwrap();
    let metric = crate::crs::GeodesicMetric::from_model(&model).unwrap();
    let access = || Ok(&metric);
    let context = SourceArcContext::new(domain, Some(&access));
    let cap = parse("POLYGON((-80 74,80 75,180 74,-80 74))");
    let lines = parse("MULTILINESTRING((-40 71,-40 73.875),(40 75,40 79))");
    let drawn = parse("POLYGON((-108 74,36 75,108 75,180 74,-108 74))");
    let images = parse("MULTILINESTRING((-36 71,-36 74),(36 75,36 79))");
    let intersect = |a, b| {
        overlay_all(
            &[a, b],
            domain,
            OverlayOp::Intersection,
            Strictness::Lenient,
        )
        .unwrap()
    };
    assert_eq!(intersect(cap, lines), parse("LINESTRING(40 75,40 79)"));
    assert_eq!(intersect(drawn, images), parse("LINESTRING(36 75,36 79)"));
    let run = |inputs: Vec<Shape>, op, budget| {
        let mut work = GridWork::new("Chart distinct backed endpoint", budget);
        GeographicGrid {
            size: (72., 1.),
            origin: (-180., 0.),
            context: &context,
            work: &mut work,
        }
        .aggregate(&rows(inputs, &[]), op)
    };
    let rim = crate::crs::ChartEdge::new(
        Point::new_raw_xy(-80., 74.),
        Point::new_raw_xy(80., 75.),
        frame,
    )
    .unwrap();
    let z = f64::midpoint(
        999.,
        160. * metric
            .chart_edge_interval_length(&rim, 0., 29. / 40.)
            .unwrap()
            / metric.chart_edge_interval_length(&rim, 0., 1.).unwrap(),
    );
    for reversed in [false, true] {
        let cap = parse(if reversed {
            "POLYGON ZM((-80 74 0 100,-180 74 100 100,80 75 160 100,-80 74 0 100))"
        } else {
            "POLYGON ZM((-80 74 0 100,80 75 160 100,180 74 100 100,-80 74 0 100))"
        });
        let lines = parse(if reversed {
            "MULTILINESTRING ZM((40 79 800 100,40 75 999 100),(-40 73.875 777 100,-40 71 700 100))"
        } else {
            "MULTILINESTRING ZM((-40 71 700 100,-40 73.875 777 100),(40 75 999 100,40 79 800 100))"
        });
        let inputs = if reversed {
            vec![lines, cap]
        } else {
            vec![cap, lines]
        };
        let read = |shape, mark| {
            overlay_all_with_metric(
                &[shape, parse(mark)],
                domain,
                OverlayOp::Intersection,
                Strictness::Lenient,
                &access,
            )
            .unwrap()
        };
        let selected = ready(run(inputs.clone(), OverlayOp::Intersection, 500_000).unwrap());
        assert!(matches!(selected, Shape::LineString(_)));
        assert_eq!(
            read(selected.clone(), "POINT(36 79)"),
            parse("POINT ZM(36 79 800 100)")
        );
        assert!(read(selected.clone(), "POINT(-36 74)").is_empty());
        let union = ready(run(inputs.clone(), OverlayOp::Union, 500_000).unwrap());
        let Shape::GeometryCollection(parts) = &union else {
            panic!("cap and exterior line survive")
        };
        assert_eq!(parts.len(), 2);
        assert!(parts.iter().any(|p| matches!(p, Shape::LineString(_))));
        assert_eq!(
            read(union.clone(), "POINT(-36 74)"),
            parse("POINT ZM(-36 74 777 100)")
        );
        for shape in [selected, union] {
            let Shape::Point(hit) = read(shape, "POINT(36 75)") else {
                panic!("a retained, backed endpoint")
            };
            assert_eq!(hit.m(), Some(100.));
            assert!(
                (hit.z().unwrap() - z).abs() < 1e-8,
                "{hit:?}, expected Z {z}"
            );
        }
        assert!(matches!(
            run(inputs, OverlayOp::Intersection, 40).unwrap_err().kind(),
            crate::error::ErrorKind::Geometry(GeometryErrorKind::GeographicGridWorkLimit { .. })
        ));
    }
    let ordinary = |parts: &[Shape], op| {
        overlay_all_with_metric(parts, domain, op, Strictness::Lenient, &access).unwrap()
    };
    let i = OverlayOp::Intersection;
    let u = OverlayOp::Union;
    let x = OverlayOp::SymmetricDifference;
    let exterior = parse(
        "MULTILINESTRING ZM((-40 71 700 100,-40 73.875 777 100),(40 71 800 100,40 74.625 999 100))",
    );
    let images =
        parse("MULTILINESTRING ZM((-36 71 700 100,-36 74 777 100),(36 71 800 100,36 75 999 100))");
    let drawn_z = 2. * z - 999.;
    let drawn = parse(&format!(
        "POLYGON ZM((-108 74 0 100,36 75 {drawn_z} 100,108 75 160 100,180 74 100 100,-108 74 0 100))"
    ));
    let west = parse("POLYGON((-108 74,-36 74,108 75,180 74,-108 74))");
    assert_eq!(
        intersect(west, parse("POINT(36 74.75)")),
        parse("POINT(36 74.75)")
    );
    assert!(intersect(drawn.clone(), parse("POINT(36 74.75)")).is_empty());
    let expected_i = ordinary(&[drawn.clone(), images.clone()], i);
    assert!(
        matches!(&expected_i, Shape::Point(p) if (p.x,p.y,p.m())==(36.,75.,Some(100.)) && (p.z().unwrap()-z).abs()<1e-8)
    );
    let expected_u = ordinary(&[drawn, images], u);
    for reversed in [false, true] {
        let cap = parse(if reversed {
            "POLYGON ZM((-80 74 0 100,-180 74 100 100,80 75 160 100,-80 74 0 100))"
        } else {
            "POLYGON ZM((-80 74 0 100,80 75 160 100,180 74 100 100,-80 74 0 100))"
        });
        let lines = if reversed {
            parse(
                "MULTILINESTRING ZM((40 74.625 999 100,40 71 800 100),(-40 73.875 777 100,-40 71 700 100))",
            )
        } else {
            exterior.clone()
        };
        let inputs = if reversed {
            vec![lines, cap]
        } else {
            vec![cap, lines]
        };
        if !reversed {
            let strict = parse("MULTILINESTRING((-40 71,-40 73.875),(40 71,40 74.375))");
            assert!(ready(run(vec![inputs[0].clone(), strict], i, 500_000).unwrap()).is_empty());
        }
        assert!(ordinary(&inputs, i).is_empty());
        let actual_i = run(inputs.clone(), i, 500_000);
        let actual_u = run(inputs, u, 500_000);
        for (actual, expected) in [(actual_i, &expected_i), (actual_u, &expected_u)] {
            let actual = ready(actual.unwrap());
            assert!(ordinary(&[actual.clone(), expected.clone()], x).is_empty());
            let hit = ordinary(&[actual, parse("POINT(36 75)")], i);
            assert!(
                matches!(&hit, Shape::Point(p) if (p.x,p.y,p.m())==(36.,75.,Some(100.)) && (p.z().unwrap()-z).abs()<1e-8),
                "{hit:?}"
            );
        }
    }
}

#[test]
fn chart_grid_uses_the_original_crossing_on_a_shared_wide_rim() {
    use crate::geometry::types::{SurfaceRing, SurfaceSide};
    use crate::geometry::{ChartMetric as _, Point, Polygon, Strictness, TopologyDomain};
    let frame = crate::geographic::GeographicFrame::crs84();
    let domain = TopologyDomain::Chart(frame);
    let model = crate::crs::metric_model(Some("OGC:CRS84")).unwrap();
    let metric = crate::crs::GeodesicMetric::from_model(&model).unwrap();
    let access = || Ok(&metric);
    let context = SourceArcContext::new(domain, Some(&access));
    let south = |shape| {
        let Shape::Polygon(poly) = shape else {
            unreachable!()
        };
        Shape::Polygon(Polygon::surface(
            SurfaceRing::new(poly.shell().unwrap().clone(), SurfaceSide::Right),
            vec![],
        ))
    };
    let original = parse("POLYGON((-80 74,80 75,180 74,-80 74))");
    let line = parse("LINESTRING(40 73,40 77)");
    let backed = parse("POLYGON((-108 74,36 75,108 75,180 74,-108 74))");
    let ordinary = |parts: &[Shape]| {
        overlay_all(parts, domain, OverlayOp::Intersection, Strictness::Lenient).unwrap()
    };
    assert_eq!(
        ordinary(&[original.clone(), south(original), line]),
        parse("POINT(40 74.75)")
    );
    assert_eq!(
        ordinary(&[
            backed.clone(),
            south(backed),
            parse("LINESTRING(36 73,36 77)")
        ]),
        parse("POINT(36 75)")
    );
    let progress = |(x, y), (u, v), clock| {
        let arc =
            crate::crs::ChartEdge::new(Point::new_raw_xy(x, y), Point::new_raw_xy(u, v), frame)
                .unwrap();
        metric.chart_edge_interval_length(&arc, 0., clock).unwrap()
            / metric.chart_edge_interval_length(&arc, 0., 1.).unwrap()
    };
    let z = (200.
        + 320. * progress((-80., 74.), (80., 75.), 0.75)
        + 500.
        + 400. * progress((40., 73.), (40., 77.), 7. / 16.))
        / 3.;
    for reverse in [false, true] {
        let cap = parse(if reverse {
            "POLYGON ZM((-80 74 0 100,-180 74 100 100,80 75 160 100,-80 74 0 100))"
        } else {
            "POLYGON ZM((-80 74 0 100,80 75 160 100,180 74 100 100,-80 74 0 100))"
        });
        let other = parse(if reverse {
            "POLYGON ZM((-80 74 200 100,80 75 360 100,180 74 300 100,-80 74 200 100))"
        } else {
            "POLYGON ZM((-80 74 200 100,-180 74 300 100,80 75 360 100,-80 74 200 100))"
        });
        let Shape::Polygon(other) = other else {
            unreachable!()
        };
        let other = Shape::Polygon(Polygon::surface(
            SurfaceRing::new(
                other.shell().unwrap().clone(),
                if reverse {
                    SurfaceSide::Right
                } else {
                    SurfaceSide::Left
                },
            ),
            vec![],
        ));
        let line = parse(if reverse {
            "LINESTRING ZM(40 77 900 300,40 73 500 300)"
        } else {
            "LINESTRING ZM(40 73 500 300,40 77 900 300)"
        });
        let inputs = rows(
            if reverse {
                vec![line, other, cap]
            } else {
                vec![cap, other, line]
            },
            &[],
        );
        let run = |op, budget| {
            let mut work = GridWork::new("Chart shared wide original crossing", budget);
            GeographicGrid {
                size: (72., 1.),
                origin: (-180., 0.),
                context: &context,
                work: &mut work,
            }
            .aggregate(&inputs, op)
        };
        let full = ready(run(OverlayOp::Union, 500_000).unwrap());
        assert!(matches!(full,Shape::Polygon(p) if p.is_full()));
        let selected = ready(run(OverlayOp::Intersection, 500_000).unwrap());
        let reread = overlay_all_with_metric(
            &[selected.clone(), parse("POINT(36 75)")],
            domain,
            OverlayOp::Intersection,
            Strictness::Lenient,
            &access,
        )
        .unwrap();
        for hit in [selected, reread] {
            let Shape::Point(hit) = hit else {
                panic!("a single original crossing")
            };
            assert_eq!((hit.x, hit.y, hit.m()), (36., 75., None));
            assert!((hit.z().unwrap() - z).abs() < 1e-8, "{hit:?}, expected {z}");
        }
        assert!(matches!(
            run(OverlayOp::Intersection, 40).unwrap_err().kind(),
            crate::error::ErrorKind::Geometry(GeometryErrorKind::GeographicGridWorkLimit { .. })
        ));
    }
}

#[test]
fn chart_grid_shared_axial_rim_needs_an_encoding_visit() {
    use crate::geometry::types::{SurfaceRing, SurfaceSide};
    use crate::geometry::{Polygon, Strictness, TopologyDomain};
    let frame = crate::geographic::GeographicFrame::crs84();
    let domain = TopologyDomain::Chart(frame);
    let model = crate::crs::metric_model(Some("OGC:CRS84")).unwrap();
    let metric = crate::crs::GeodesicMetric::from_model(&model).unwrap();
    let access = || Ok(&metric);
    let context = SourceArcContext::new(domain, Some(&access));
    let south = |shape| {
        let Shape::Polygon(poly) = shape else {
            unreachable!()
        };
        Shape::Polygon(Polygon::surface(
            SurfaceRing::new(poly.shell().unwrap().clone(), SurfaceSide::Right),
            vec![],
        ))
    };
    let source = parse("POLYGON ZM((-80 74 0 100,80 74 160 100,180 74 100 100,-80 74 0 100))");
    let other = parse("POLYGON ZM((-80 74 200 100,80 74 360 100,180 74 300 100,-80 74 200 100))");
    let backed = parse("POLYGON((-108 74,-36 74,108 74,180 74,-108 74))");
    let ordinary =
        |parts: &[Shape], op| overlay_all(parts, domain, op, Strictness::Lenient).unwrap();
    let rim = ordinary(&[backed.clone(), south(backed)], OverlayOp::Intersection);
    let knot = parse("POINT(-36 74)");
    assert_eq!(
        ordinary(&[rim, knot.clone()], OverlayOp::Intersection),
        knot
    );
    let inputs = rows(vec![source, south(other)], &[]);
    let run = |op| {
        let mut work = GridWork::new("Chart shared axial word", 500_000);
        ready(
            GeographicGrid {
                size: (72., 1.),
                origin: (-180., 0.),
                context: &context,
                work: &mut work,
            }
            .aggregate(&inputs, op)
            .unwrap(),
        )
    };
    let full = run(OverlayOp::Union);
    assert!(matches!(full,Shape::Polygon(p) if p.is_full()));
    let rim = run(OverlayOp::Intersection);
    let read = |probe| {
        overlay_all_with_metric(
            &[rim.clone(), parse(probe)],
            domain,
            OverlayOp::Intersection,
            Strictness::Lenient,
            &access,
        )
        .unwrap()
    };
    let Shape::Point(knot) = read("POINT(-36 74)") else {
        panic!("shared axial rim did not re-ingress")
    };
    assert_eq!(knot.m(), Some(100.));
    assert!((knot.z().unwrap() - 144.).abs() < 1e-9, "{knot:?}");
    let Shape::Point(seam) = read("POINT(180 74)") else {
        panic!("shared authored seam did not re-ingress")
    };
    assert_eq!((seam.z(), seam.m()), (Some(200.), Some(100.)));
}

#[test]
fn chart_grid_routes_fully_sourced_shared_wide_area_rim() {
    use crate::geometry::types::{SurfaceRing, SurfaceSide};
    use crate::geometry::{ChartMetric as _, Point, Polygon, Strictness, TopologyDomain};
    let frame = crate::geographic::GeographicFrame::crs84();
    let domain = TopologyDomain::Chart(frame);
    let model = crate::crs::metric_model(Some("OGC:CRS84")).unwrap();
    let metric = crate::crs::GeodesicMetric::from_model(&model).unwrap();
    let access = || Ok(&metric);
    let context = SourceArcContext::new(domain, Some(&access));
    let edge = crate::crs::ChartEdge::new(
        Point::new_raw_xy(-80., 74.),
        Point::new_raw_xy(80., 75.),
        frame,
    )
    .unwrap();
    let length = metric.chart_edge_interval_length(&edge, 0., 1.).unwrap();
    let mark = parse("POINT ZM(36 75 999 300)");
    let read = |area, point| {
        overlay_all_with_metric(
            &[area, parse(point)],
            domain,
            OverlayOp::Intersection,
            Strictness::Lenient,
            &access,
        )
        .unwrap()
    };
    let run = |parts, op| {
        let mut work = GridWork::new("Chart fully sourced shared wide rim", 500_000);
        GeographicGrid {
            size: (72., 1.),
            origin: (-180., 0.),
            context: &context,
            work: &mut work,
        }
        .aggregate(&rows(parts, &[]), op)
    };
    for reverse in [false, true] {
        let cap = parse(if reverse {
            "POLYGON ZM((-80 74 0 100,-180 74 100 100,80 75 160 100,-80 74 0 100))"
        } else {
            "POLYGON ZM((-80 74 0 100,80 75 160 100,180 74 100 100,-80 74 0 100))"
        });
        // Give the explicit opposite area its own range and opposing direction.
        let other = parse(if reverse {
            "POLYGON ZM((-80 74 200 100,80 75 360 100,180 74 300 100,-80 74 200 100))"
        } else {
            "POLYGON ZM((-80 74 200 100,-180 74 300 100,80 75 360 100,-80 74 200 100))"
        });
        let Shape::Polygon(other) = other else {
            unreachable!()
        };
        let other = Shape::Polygon(Polygon::surface(
            SurfaceRing::new(
                other.shell().unwrap().clone(),
                if reverse {
                    SurfaceSide::Right
                } else {
                    SurfaceSide::Left
                },
            ),
            vec![],
        ));
        for swap in [false, true] {
            let base = if swap {
                vec![other.clone(), cap.clone()]
            } else {
                vec![cap.clone(), other.clone()]
            };
            let mut marked = base.clone();
            marked.insert(if swap { 0 } else { 2 }, mark.clone());
            assert!(ready(run(marked.clone(), OverlayOp::Intersection).unwrap()).is_empty());
            let full = ready(run(marked, OverlayOp::Union).unwrap());
            assert!(matches!(&full,Shape::Polygon(poly) if poly.is_full()));
            assert_eq!(read(full, "POINT(0 74.5)"), parse("POINT(0 74.5)"));
            let shared = ready(run(base, OverlayOp::Intersection).unwrap());
            assert!(matches!(
                shared,
                Shape::LineString(_) | Shape::MultiLineString(_)
            ));
            let mut visits = 0;
            for (probe, xy, clock) in [
                ("POINT(-36 74)", (-36., 74.), 11. / 40.),
                ("POINT(36 75)", (36., 75.), 29. / 40.),
            ] {
                let hit = read(shared.clone(), probe);
                if hit.is_empty() {
                    continue;
                }
                let Shape::Point(knot) = hit else {
                    panic!("selected shared rim knot")
                };
                let z = 100.
                    + 160. * metric.chart_edge_interval_length(&edge, 0., clock).unwrap() / length;
                assert_eq!((knot.x, knot.y, knot.m()), (xy.0, xy.1, Some(100.)));
                assert!(
                    (knot.z().unwrap() - z).abs() < 1e-8,
                    "{knot:?}, expected {z}"
                );
                visits += 1;
            }
            assert_eq!(visits, 1);
            let Shape::Point(seam) = read(shared, "POINT(-180 74)") else {
                panic!("shared seam must re-ingress")
            };
            assert_eq!((seam.z(), seam.m()), (Some(200.), Some(100.)));
        }
    }
}

#[test]
fn chart_grid_defers_closed_preserving_rim_contact() {
    use crate::geometry::types::{SurfaceRing, SurfaceSide};
    use crate::geometry::{ChartMetric as _, Point, Polygon, Strictness, TopologyDomain};
    let frame = crate::geographic::GeographicFrame::crs84();
    let model = crate::crs::metric_model(Some("OGC:CRS84")).unwrap();
    let metric = crate::crs::GeodesicMetric::from_model(&model).unwrap();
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
    let read = |area, mark| {
        overlay_all_with_metric(
            &[area, parse(mark)],
            TopologyDomain::Chart(frame),
            OverlayOp::Intersection,
            Strictness::Lenient,
            &access,
        )
        .unwrap()
    };
    let west = parse("POINT ZM(-36 74 777 200)");
    let east = parse("POINT ZM(36 75 999 300)");
    let marks = parse("MULTIPOINT ZM((-36 73.875 777 200),(36 75 999 300))");
    let rim = crate::crs::ChartEdge::new(
        Point::new_raw_xy(-80., 74.),
        Point::new_raw_xy(80., 75.),
        frame,
    )
    .unwrap();
    let length = metric.chart_edge_interval_length(&rim, 0., 1.).unwrap();
    for reverse in [false, true] {
        let cap = parse(if reverse {
            "POLYGON ZM((-80 74 0 100,-180 74 100 100,80 75 160 100,-80 74 0 100))"
        } else {
            "POLYGON ZM((-80 74 0 100,80 75 160 100,180 74 100 100,-80 74 0 100))"
        });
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
        for (shape, authored_z, outside, occupied, empty, xy, clock, probe) in [
            (
                cap.clone(),
                999.,
                west.clone(),
                "POINT(0 80)",
                "POINT(0 70)",
                (36., 75.),
                29. / 40.,
                "POINT(36 75)",
            ),
            (
                complement,
                777.,
                east.clone(),
                "POINT(0 70)",
                "POINT(0 80)",
                (-36., 74.),
                11. / 40.,
                "POINT(-36 74)",
            ),
        ] {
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
                check_contact(read(Shape::Polygon(area.clone()), probe));
                assert!(!read(Shape::Polygon(area.clone()), occupied).is_empty());
                assert!(read(Shape::Polygon(area.clone()), empty).is_empty());
                assert!(matches!(
                    run(inputs, OverlayOp::Union, 40).unwrap_err().kind(),
                    crate::error::ErrorKind::Geometry(
                        GeometryErrorKind::GeographicGridWorkLimit { .. }
                    )
                ));
            }
        }
        // The west visit is unmarked here. The authored east point
        // can keep its strict inside host and must not be attached.
        let strict = ready(run(vec![cap, east.clone()], OverlayOp::Union, 500_000).unwrap());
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

#[test]
fn chart_membership_of_backed_interior_point_on_rim() {
    use crate::geometry::types::{SurfaceRing, SurfaceSide};
    use crate::geometry::{Polygon, Strictness, TopologyDomain};
    let frame = crate::geographic::GeographicFrame::crs84();
    let model = crate::crs::metric_model(Some("OGC:CRS84")).unwrap();
    let metric = crate::crs::GeodesicMetric::from_model(&model).unwrap();
    let access = || Ok(&metric);
    let apply = |parts: &[Shape], operation| {
        overlay_all_with_metric(
            parts,
            TopologyDomain::Chart(frame),
            operation,
            Strictness::Lenient,
            &access,
        )
        .unwrap()
    };
    let complement = |cap: Shape| {
        let Shape::Polygon(poly) = cap else {
            unreachable!()
        };
        Shape::Polygon(Polygon::surface(
            SurfaceRing::new(poly.shell().unwrap().clone(), SurfaceSide::Right),
            vec![],
        ))
    };
    let original = parse("POLYGON((-80 74,80 75,180 74,-80 74))");
    let east_word = parse("POLYGON((-108 74,36 75,108 75,180 74,-108 74))");
    let west_word = parse("POLYGON((-108 74,-36 74,108 75,180 74,-108 74))");
    let authored = parse("MULTIPOINT((-36 73.875),(36 75))");
    let marks = parse("MULTIPOINT((-36 74),(36 75))");
    let west = parse("POINT(-36 74)");
    let east = parse("POINT(36 75)");
    let north = parse("POINT(0 80)");
    let south = parse("POINT(0 70)");
    for reverse in [false, true] {
        let pair = |left, right| {
            if reverse {
                [right, left]
            } else {
                [left, right]
            }
        };
        let read = |a, b| apply(&pair(a, b), OverlayOp::Intersection);
        for (source, word, original_hit, hit, uncovered, occupied, unoccupied) in [
            (
                original.clone(),
                east_word.clone(),
                east.clone(),
                east.clone(),
                west.clone(),
                north.clone(),
                south.clone(),
            ),
            (
                complement(original.clone()),
                complement(west_word.clone()),
                parse("POINT(-36 73.875)"),
                west.clone(),
                east.clone(),
                south.clone(),
                north.clone(),
            ),
        ] {
            assert_eq!(read(source, authored.clone()), original_hit);
            assert_eq!(read(word.clone(), marks.clone()), hit);
            assert!(read(word.clone(), uncovered.clone()).is_empty());
            let union = apply(&pair(word, marks.clone()), OverlayOp::Union);
            let Shape::GeometryCollection(parts) = &union else {
                panic!("one occupied area and one detached point: {union:?}")
            };
            assert!(parts.contains(&uncovered));
            assert!(!parts.contains(&hit));
            assert_eq!(read(union.clone(), marks.clone()), marks);
            assert_eq!(read(union.clone(), occupied.clone()), occupied);
            assert!(read(union, unoccupied).is_empty());
        }
        // Reusing the opposite side's rim adds a covered point.
        assert_eq!(read(complement(east_word.clone()), marks.clone()), marks);
        assert_eq!(read(west_word.clone(), marks.clone()), marks);
    }
}

#[test]
fn chart_grid_reviews_discovered_pairs_before_draining() {
    use crate::geometry::{Strictness, TopologyDomain};
    let domain = TopologyDomain::Chart(crate::geographic::GeographicFrame::crs84());
    let context = SourceArcContext::<crate::crs::GeodesicMetric>::new(domain, None);
    let cap = parse("POLYGON((0 74.125,4 76.125,8 74.125,12 76.125,90 78,180 78,-90 74,0 74.125))");
    let wires = parse("MULTILINESTRING((1.75 74.875,2.75 74.875),(9.75 74.875,10.75 74.875))");
    let direct = parse("POLYGON((0 74,4 76,8 74,12 76,90 78,180 78,-90 74,0 74))");
    let backed = parse("POLYGON((0 74,1 75,4 76,8 74,9 75,12 76,90 78,180 78,-90 74,0 74))");
    let images = parse("MULTILINESTRING((2 75,3 75),(10 75,11 75))");
    let ordinary = |a, b| {
        overlay_all(
            &[a, b],
            domain,
            OverlayOp::Intersection,
            Strictness::Lenient,
        )
        .unwrap()
    };
    assert!(ordinary(cap.clone(), wires.clone()).is_empty());
    assert_eq!(
        ordinary(direct, images.clone()),
        parse("MULTIPOINT((2 75),(10 75))")
    );
    assert!(ordinary(backed, images.clone()).is_empty());
    let run = |op, limit| {
        let mut work = GridWork::new("Chart pair before roster drain", limit);
        GeographicGrid {
            size: (1., 1.),
            origin: (0., 0.),
            context: &context,
            work: &mut work,
        }
        .aggregate(&rows(vec![cap.clone(), wires.clone()], &[]), op)
    };
    assert!(ready(run(OverlayOp::Intersection, 500_000).unwrap()).is_empty());
    let union = ready(run(OverlayOp::Union, 500_000).unwrap());
    let Shape::GeometryCollection(parts) = &union else {
        panic!("expected area and exterior wires");
    };
    let area = parts
        .iter()
        .find(|part| matches!(part, Shape::Polygon(_)))
        .unwrap();
    assert!(ordinary(area.clone(), images.clone()).is_empty());
    assert_eq!(
        ordinary(union.clone(), images.clone()),
        ordinary(images.clone(), images)
    );
    for probe in ["POINT(1 75)", "POINT(9 75)"] {
        assert_eq!(ordinary(area.clone(), parse(probe)), parse(probe));
    }
    assert!(matches!(
        run(OverlayOp::Union, 40).unwrap_err().kind(),
        crate::error::ErrorKind::Geometry(GeometryErrorKind::GeographicGridWorkLimit { .. })
    ));
}

#[test]
fn chart_grid_preserves_the_strict_point_host_on_a_wrapped_rim() {
    use crate::geometry::{Strictness, TopologyDomain};
    let frame = crate::geographic::GeographicFrame::crs84();
    let domain = TopologyDomain::Chart(frame);
    let sphere = geographiclib_rs::Geodesic::new(6_371_000., 0.);
    let metric = crate::crs::EllipsoidMetric::for_geodesic_at_frame(&sphere, 0, frame);
    let access = || Ok(&metric);
    let context = SourceArcContext::new(domain, Some(&access));
    let original = parse("POLYGON((177 74.375,-178 76.375,-178 80,177 80,177 74.375))");
    let direct = parse("POLYGON((177 74,-178 76,-178 80,177 80,177 74))");
    let backed = parse("POLYGON((177 74,178 75,-178 76,-178 80,177 80,177 74))");
    let mark = parse("POINT ZM(179.375 75.25 91 20)");
    let pin = parse("POINT ZM(179 75 91 20)");
    // The retained longitude word is [177,182]; neither the stored
    // point nor the optional x178 literal is a computational cut.
    for (from, to, width) in [(177., -178., 5.), (177., 178., 1.), (178., -178., 4.)] {
        let link = frame.longitude().chart_connection(from, to).unwrap();
        assert_eq!(
            link.end.get() - link.start.get() + 360. * f64::from(link.source_lift),
            width
        );
    }
    let read = |parts: &[Shape], op| {
        overlay_all_with_metric(parts, domain, op, Strictness::Lenient, &access).unwrap()
    };
    let i = OverlayOp::Intersection;
    assert!(read(&[original.clone(), mark.clone()], i).is_empty());
    assert_eq!(read(&[direct, pin.clone()], i), pin);
    assert!(read(&[backed.clone(), pin.clone()], i).is_empty());
    let expected = read(&[backed, pin.clone()], OverlayOp::Union);
    assert!(matches!(expected, Shape::GeometryCollection(_)));
    let run = |op| {
        let mut work = GridWork::new("Chart wrapped independent point host", 500_000);
        GeographicGrid {
            size: (1., 1.),
            origin: (0., 0.),
            context: &context,
            work: &mut work,
        }
        .aggregate(&rows(vec![original.clone(), mark.clone()], &[]), op)
    };
    assert!(ready(run(i).unwrap()).is_empty());
    let u = ready(run(OverlayOp::Union).unwrap());
    assert!(matches!(u, Shape::GeometryCollection(_)));
    assert!(read(&[u.clone(), expected], OverlayOp::SymmetricDifference).is_empty());
    assert_eq!(read(&[u, pin.clone()], i), pin);
}

#[test]
fn chart_grid_keeps_the_rim_clear_of_a_coalesced_point_and_wire_terminal() {
    use crate::geometry::{Strictness, TopologyDomain};
    let frame = crate::geographic::GeographicFrame::crs84();
    let domain = TopologyDomain::Chart(frame);
    let sphere = geographiclib_rs::Geodesic::new(6_371_000., 0.);
    let metric = crate::crs::EllipsoidMetric::for_geodesic_at_frame(&sphere, 0, frame);
    let access = || Ok(&metric);
    let context = SourceArcContext::new(domain, Some(&access));
    let region = parse("POLYGON((0 74.375,5 76.375,5 80,0 80,0 74.375))");
    let backed = parse("POLYGON((0 74,1 75,5 76,5 80,0 80,0 74))");
    let wire = parse("LINESTRING ZM(2.375 75.25 91 20,3.375 75.25 92 21)");
    let wire_image = parse("LINESTRING ZM(2 75 91 20,3 75 92 21)");
    let point = parse("POINT ZM(2.25 75.125 109 20)");
    let point_image = parse("POINT ZM(2 75 109 20)");
    let read = |parts: &[Shape], op| {
        overlay_all_with_metric(parts, domain, op, Strictness::Lenient, &access).unwrap()
    };
    let i = OverlayOp::Intersection;
    assert!(read(&[region.clone(), point.clone()], i).is_empty());
    assert!(read(&[region.clone(), wire.clone()], i).is_empty());
    assert!(read(&[wire.clone(), point.clone()], i).is_empty());
    assert!(read(&[backed.clone(), wire_image.clone()], i).is_empty());
    assert!(read(&[backed.clone(), point_image.clone()], i).is_empty());
    assert_eq!(
        read(&[wire_image.clone(), point_image.clone()], i),
        parse("POINT ZM(2 75 100 20)")
    );
    let union = read(&[backed, wire_image, point_image], OverlayOp::Union);
    let Shape::GeometryCollection(parts) = &union else {
        panic!("area and wire must remain separate")
    };
    assert_eq!(parts.len(), 2);
    let tail = parts
        .iter()
        .find(|s| matches!(s, Shape::LineString(_)))
        .unwrap();
    assert_eq!(
        read(&[tail.clone(), parse("POINT(2 75)")], i),
        parse("POINT ZM(2 75 100 20)")
    );
    let run = |parts, op| {
        let mut work = GridWork::new("Chart contacted wire/point and detached rim", 500_000);
        GeographicGrid {
            size: (1., 1.),
            origin: (0., 0.),
            context: &context,
            work: &mut work,
        }
        .aggregate(&rows(parts, &[]), op)
    };
    let all = vec![region.clone(), wire.clone(), point];
    assert!(ready(run(all.clone(), i).unwrap()).is_empty());
    let u = ready(run(all, OverlayOp::Union).unwrap());
    assert!(read(&[u.clone(), union], OverlayOp::SymmetricDifference).is_empty());
    assert_eq!(
        read(&[u.clone(), parse("POINT(2 75)")], i),
        parse("POINT ZM(2 75 100 20)")
    );
    assert_eq!(
        read(&[u, parse("POINT(3 75)")], i),
        parse("POINT ZM(3 75 92 21)")
    );
    // A stored point truly on the old wire terminal is not an alias
    // receipt. Retain its original incidence through the same repair.
    let authored = parse("POINT ZM(2.375 75.25 109 20)");
    assert_eq!(
        read(&[wire.clone(), authored.clone()], i),
        parse("POINT ZM(2.375 75.25 100 20)")
    );
    let authored_u = ready(run(vec![authored, wire, region], OverlayOp::Union).unwrap());
    assert_eq!(
        read(&[authored_u, parse("POINT(2 75)")], i),
        parse("POINT ZM(2 75 100 20)")
    );
}

#[test]
fn chart_grid_detects_avoidable_contact_from_a_wire_station() {
    use crate::geometry::{ChartMetric as _, Point, Strictness, TopologyDomain};
    let frame = crate::geographic::GeographicFrame::crs84();
    let domain = TopologyDomain::Chart(frame);
    let sphere = geographiclib_rs::Geodesic::new(6_371_000., 0.);
    let metric = crate::crs::EllipsoidMetric::for_geodesic_at_frame(&sphere, 0, frame);
    let access = || Ok(&metric);
    let context = SourceArcContext::new(domain, Some(&access));
    let original =
        parse("POLYGON ZM((0 74.375 0 10,5 76.375 50 10,5 80 50 10,0 80 0 10,0 74.375 0 10))");
    let direct = parse("POLYGON((0 74,5 76,5 80,0 80,0 74))");
    let backed = parse("POLYGON((0 74,1 75,5 76,5 80,0 80,0 74))");
    let wire = parse("LINESTRING ZM(2.375 75.25 91 20,3.375 75.25 92 21)");
    let pin = parse("LINESTRING ZM(2 75 91 20,3 75 92 21)");
    let read = |parts: &[Shape], op| {
        overlay_all_with_metric(parts, domain, op, Strictness::Lenient, &access).unwrap()
    };
    let i = OverlayOp::Intersection;
    assert!(read(&[original.clone(), wire.clone()], i).is_empty());
    assert!(!read(&[direct, pin.clone()], i).is_empty());
    assert!(read(&[backed.clone(), pin.clone()], i).is_empty());
    let ordinary = read(&[backed, pin], OverlayOp::Union);
    assert!(matches!(ordinary, Shape::GeometryCollection(_)));
    let run = |parts, op| {
        let mut work = GridWork::new("Chart avoidable wire/rim contact", 500_000);
        GeographicGrid {
            size: (1., 1.),
            origin: (0., 0.),
            context: &context,
            work: &mut work,
        }
        .aggregate(&rows(parts, &[]), op)
    };
    let reversed = parse("LINESTRING ZM(3.375 75.25 92 21,2.375 75.25 91 20)");
    let arc = crate::crs::ChartEdge::new(
        Point::new_raw_xy(0., 74.375),
        Point::new_raw_xy(5., 76.375),
        frame,
    )
    .unwrap();
    let z = 50.
        * metric
            .chart_edge_interval_length(&arc, 0., 1. / 5.)
            .unwrap()
        / metric.chart_edge_interval_length(&arc, 0., 1.).unwrap();
    for parts in [vec![original.clone(), wire], vec![reversed, original]] {
        assert!(ready(run(parts.clone(), i).unwrap()).is_empty());
        let union = ready(run(parts, OverlayOp::Union).unwrap());
        assert!(
            read(
                &[union.clone(), ordinary.clone()],
                OverlayOp::SymmetricDifference
            )
            .is_empty()
        );
        let Shape::GeometryCollection(members) = union else {
            panic!("exterior wire was absorbed")
        };
        let area = members
            .iter()
            .find(|part| matches!(part, Shape::Polygon(_)))
            .unwrap();
        let wire = members
            .iter()
            .find(|part| matches!(part, Shape::LineString(_)))
            .unwrap();
        assert!(read(&[area.clone(), wire.clone()], i).is_empty());
        for end in ["POINT ZM(2 75 91 20)", "POINT ZM(3 75 92 21)"] {
            let end = parse(end);
            assert_eq!(read(&[wire.clone(), end.clone()], i), end);
        }
        let Shape::Point(knot) = read(&[area.clone(), parse("POINT(1 75)")], i) else {
            panic!("missing backed rim visit")
        };
        assert!((knot.z().unwrap() - z).abs() < 1e-8);
        assert_eq!(knot.m(), Some(10.));
    }
}

#[test]
fn chart_grid_detects_contact_free_strict_host_switch() {
    use crate::geometry::{Strictness, TopologyDomain};
    let frame = crate::geographic::GeographicFrame::crs84();
    let domain = TopologyDomain::Chart(frame);
    let sphere = geographiclib_rs::Geodesic::new(6_371_000., 0.);
    let metric = crate::crs::EllipsoidMetric::for_geodesic_at_frame(&sphere, 0, frame);
    let access = || Ok(&metric);
    let context = SourceArcContext::new(domain, Some(&access));
    let original = parse("POLYGON((0 74.375,5 76.375,5 80,0 80,0 74.375))");
    let reversed = parse("POLYGON((0 74.375,0 80,5 80,5 76.375,0 74.375))");
    let direct = parse("POLYGON((0 74,5 76,5 80,0 80,0 74))");
    let backed = parse("POLYGON((0 74,1 75,5 76,5 80,0 80,0 74))");
    let point = parse("POINT ZM(2.375 75.25 91 20)");
    let pin = parse("POINT ZM(2 75 91 20)");
    let read = |parts: &[Shape], op| {
        overlay_all_with_metric(parts, domain, op, Strictness::Lenient, &access).unwrap()
    };
    let i = OverlayOp::Intersection;
    assert!(read(&[original.clone(), point.clone()], i).is_empty());
    assert_eq!(read(&[direct, pin.clone()], i), pin);
    assert!(read(&[backed.clone(), pin.clone()], i).is_empty());
    let ordinary = read(&[backed, pin.clone()], OverlayOp::Union);
    assert!(matches!(ordinary, Shape::GeometryCollection(_)));
    let run = |parts, op| {
        let mut work = GridWork::new("Chart contact-free host switch", 500_000);
        GeographicGrid {
            size: (1., 1.),
            origin: (0., 0.),
            context: &context,
            work: &mut work,
        }
        .aggregate(&rows(parts, &[]), op)
    };
    // The old rim is 3/40 above the original point. Both the unwanted
    // (2,75) knot and the alternative (1,75) are visited on that rim;
    // the alternative passes 1/4 above the snapped point.
    for parts in [vec![original, point.clone()], vec![point, reversed]] {
        let clipped = ready(run(parts.clone(), i).unwrap());
        assert!(clipped.is_empty());
        let union = ready(run(parts, OverlayOp::Union).unwrap());
        assert!(
            read(
                &[union.clone(), ordinary.clone()],
                OverlayOp::SymmetricDifference
            )
            .is_empty()
        );
        assert_eq!(read(&[union, pin.clone()], i), pin);
    }
}

#[test]
fn chart_grid_joint_strict_host_on_original_shared_bounded_rim() {
    use crate::geometry::{ChartMetric as _, Point, Strictness, TopologyDomain};
    let frame = crate::geographic::GeographicFrame::crs84();
    let domain = TopologyDomain::Chart(frame);
    let sphere = geographiclib_rs::Geodesic::new(6_371_000., 0.);
    let metric = crate::crs::EllipsoidMetric::for_geodesic_at_frame(&sphere, 0, frame);
    let access = || Ok(&metric);
    let context = SourceArcContext::new(domain, Some(&access));
    let upper =
        parse("POLYGON ZM((0 74.125 0 10,4 76.125 40 10,4 80 40 10,0 80 0 10,0 74.125 0 10))");
    let lower = parse(
        "POLYGON ZM((0 74.125 100 10,0 71 100 10,4 71 180 10,4 76.125 180 10,0 74.125 100 10))",
    );
    let wire = parse("LINESTRING ZM(1.75 74.875 91 20,2.75 74.875 92 21)");
    let backed_upper = parse("POLYGON((0 74,1 75,4 76,4 80,0 80,0 74))");
    let backed_lower = parse("POLYGON((0 74,0 71,4 71,4 76,1 75,0 74))");
    let direct_upper = parse("POLYGON((0 74,4 76,4 80,0 80,0 74))");
    let direct_lower = parse("POLYGON((0 74,0 71,4 71,4 76,0 74))");
    let snapped = parse("LINESTRING ZM(2 75 91 20,3 75 92 21)");
    let read = |input: &[Shape], op| {
        overlay_all_with_metric(input, domain, op, Strictness::Lenient, &access).unwrap()
    };
    let i = OverlayOp::Intersection;
    assert!(read(&[upper.clone(), wire.clone()], i).is_empty());
    assert_eq!(read(&[lower.clone(), wire.clone()], i), wire);
    assert!(read(&[backed_upper.clone(), snapped.clone()], i).is_empty());
    assert_eq!(read(&[backed_lower.clone(), snapped.clone()], i), snapped);
    assert_eq!(
        read(&[direct_upper, direct_lower, snapped.clone()], i),
        parse("POINT ZM(2 75 91 20)")
    );
    let rim = read(&[backed_upper.clone(), backed_lower.clone()], i);
    let union = read(&[backed_upper, backed_lower, snapped], OverlayOp::Union);
    assert!(matches!(union, Shape::Polygon(_)));
    let run = |parts, op, limit| {
        let mut work = GridWork::new("Chart strict shared rim", limit);
        GeographicGrid {
            size: (1., 1.),
            origin: (0., 0.),
            context: &context,
            work: &mut work,
        }
        .aggregate(&rows(parts, &[]), op)
    };
    let all = vec![upper.clone(), lower, wire];
    let actual_i = ready(run(all.clone(), i, 500_000).unwrap());
    assert!(
        actual_i.is_empty(),
        "strict joint drawing must not invent the direct rim contact"
    );
    let actual_u = ready(run(all.clone(), OverlayOp::Union, 500_000).unwrap());
    assert!(matches!(actual_u, Shape::Polygon(_)));
    assert!(read(&[actual_u, union], OverlayOp::SymmetricDifference).is_empty());
    // Retain the wire in the lower logical row so it still constrains
    // reconstruction, while selection now emits both rim owners.
    let row = parse(
        "GEOMETRYCOLLECTION ZM(POLYGON ZM((0 74.125 100 10,0 71 100 10,4 71 180 10,4 76.125 180 10,0 74.125 100 10)),LINESTRING ZM(1.75 74.875 91 20,2.75 74.875 92 21))",
    );
    let selected = ready(run(vec![upper, row], i, 500_000).unwrap());
    assert!(read(&[selected.clone(), rim], OverlayOp::SymmetricDifference).is_empty());
    let Shape::Point(knot) = read(&[selected, parse("POINT(1 75)")], i) else {
        panic!("measured shared visit missing")
    };
    let arc = crate::crs::ChartEdge::new(
        Point::new_raw_xy(0., 74.125),
        Point::new_raw_xy(4., 76.125),
        frame,
    )
    .unwrap();
    let f = metric
        .chart_edge_interval_length(&arc, 0., 9. / 32.)
        .unwrap()
        / metric.chart_edge_interval_length(&arc, 0., 1.).unwrap();
    // Oppositely directed owners independently contribute Z=40f and
    // Z=100+80f; the wire does not vote at the rim's new site.
    assert!(
        (knot.z().unwrap() - (50. + 60. * f)).abs() < 1e-8,
        "{knot:?}"
    );
    assert_eq!(knot.m(), Some(10.));
    assert!(matches!(
        run(all, OverlayOp::Union, 40).unwrap_err().kind(),
        crate::error::ErrorKind::Geometry(GeometryErrorKind::GeographicGridWorkLimit { .. })
    ));
}

#[test]
fn chart_grid_joint_strict_hosts_of_separate_bounded_components() {
    use crate::geometry::{ChartMetric as _, Point, Strictness, TopologyDomain};
    let frame = crate::geographic::GeographicFrame::crs84();
    let domain = TopologyDomain::Chart(frame);
    let sphere = geographiclib_rs::Geodesic::new(6_371_000., 0.);
    let metric = crate::crs::EllipsoidMetric::for_geodesic_at_frame(&sphere, 0, frame);
    let access = || Ok(&metric);
    let context = SourceArcContext::new(domain, Some(&access));
    let regions = parse(
        "MULTIPOLYGON ZM(((0 74.125 0 10,4 76.125 40 10,4 80 40 10,0 80 0 10,0 74.125 0 10)),((10 73 60 30,14 73 70 30,14 80 70 30,10 80 60 30,10 73 60 30)))",
    );
    let backed =
        parse("MULTIPOLYGON(((0 74,1 75,4 76,4 80,0 80,0 74)),((10 73,14 73,14 80,10 80,10 73)))");
    let direct =
        parse("MULTIPOLYGON(((0 74,4 76,4 80,0 80,0 74)),((10 73,14 73,14 80,10 80,10 73)))");
    let wires = parse(
        "MULTILINESTRING ZM((1.75 74.875 91 20,2.75 74.875 92 21),(11 75.25 101 40,12 75.25 102 41))",
    );
    let image = parse("MULTILINESTRING ZM((2 75 91 20,3 75 92 21),(11 75 101 40,12 75 102 41))");
    let original_inside = parse("LINESTRING ZM(11 75.25 101 40,12 75.25 102 41)");
    let backed_inside = parse("LINESTRING ZM(11 75 101 40,12 75 102 41)");
    let read = |input: &[Shape], op| {
        overlay_all_with_metric(input, domain, op, Strictness::Lenient, &access).unwrap()
    };
    let intersection = OverlayOp::Intersection;
    assert_eq!(
        read(&[regions.clone(), wires.clone()], intersection),
        original_inside
    );
    assert_eq!(
        read(&[backed.clone(), image.clone()], intersection),
        backed_inside
    );
    assert_eq!(
        read(&[direct, image.clone(), parse("POINT(2 75)")], intersection),
        parse("POINT ZM(2 75 91 20)")
    );
    let expected_union = read(&[backed.clone(), image], OverlayOp::Union);
    let exterior = read(
        &[expected_union.clone(), backed],
        OverlayOp::SymmetricDifference,
    );
    assert_eq!(exterior, parse("LINESTRING ZM(2 75 91 20,3 75 92 21)"));
    let run = |parts, op, limit| {
        let mut work = GridWork::new("Chart bounded strict hosts across components", limit);
        GeographicGrid {
            size: (1., 1.),
            origin: (0., 0.),
            context: &context,
            work: &mut work,
        }
        .aggregate(&rows(parts, &[]), op)
    };
    let pair = vec![regions, wires];
    let actual_inside = ready(run(pair.clone(), intersection, 500_000).unwrap());
    assert_eq!(actual_inside, backed_inside);
    let union = ready(run(pair.clone(), OverlayOp::Union, 500_000).unwrap());
    assert!(
        read(
            &[union.clone(), expected_union.clone()],
            OverlayOp::SymmetricDifference
        )
        .is_empty()
    );
    let Shape::GeometryCollection(parts) = &union else {
        panic!("retain both occupied components and the exterior line")
    };
    let line = parts
        .iter()
        .find(|part| matches!(part, Shape::LineString(_)))
        .unwrap();
    assert_eq!(*line, parse("LINESTRING ZM(2 75 91 20,3 75 92 21)"));
    let line = line.clone();
    let area = read(&[union, line.clone()], OverlayOp::Difference);
    assert!(read(&[area.clone(), line], intersection).is_empty());
    let Shape::Point(knot) = read(&[area, parse("POINT(1 75)")], intersection) else {
        panic!("missing sourced rim visit")
    };
    let arc = crate::crs::ChartEdge::new(
        Point::new_raw_xy(0., 74.125),
        Point::new_raw_xy(4., 76.125),
        frame,
    )
    .unwrap();
    let expected_z = 40.
        * metric
            .chart_edge_interval_length(&arc, 0., 9. / 32.)
            .unwrap()
        / metric.chart_edge_interval_length(&arc, 0., 1.).unwrap();
    assert!((knot.z().unwrap() - expected_z).abs() < 1e-8);
    assert_eq!(knot.m(), Some(10.));
    assert!(matches!(
        run(pair.clone(), OverlayOp::Union, 40).unwrap_err().kind(),
        crate::error::ErrorKind::Geometry(GeometryErrorKind::GeographicGridWorkLimit { .. })
    ));
    // The original and rounded hulls are separated: [10,14] for
    // row 2, and [73,80] for the compound rows 0 and 1 together.
    let distant =
        parse("POLYGON ZM((-10 10 201 50,-6 10 202 50,-6 14 203 50,-10 14 204 50,-10 10 201 50))");
    let mut three = pair.clone();
    three.push(distant.clone());
    assert!(read(&three, intersection).is_empty());
    let unsnapped_pair = read(&pair, OverlayOp::Union);
    let original_union = read(&three, OverlayOp::Union);
    assert!(
        read(
            &[
                original_union,
                read(&[unsnapped_pair, distant.clone()], OverlayOp::Union)
            ],
            OverlayOp::SymmetricDifference
        )
        .is_empty()
    );
    let expected = read(&[expected_union, distant], OverlayOp::Union);
    let actual = ready(run(three.clone(), OverlayOp::Union, 500_000).unwrap());
    assert!(read(&[actual.clone(), expected], OverlayOp::SymmetricDifference).is_empty());
    for mark in ["POINT ZM(-10 10 201 50)", "POINT ZM(2 75 91 20)"] {
        let mark = parse(mark);
        assert_eq!(read(&[actual.clone(), mark.clone()], intersection), mark);
    }
    assert!(ready(run(three, intersection, 500_000).unwrap()).is_empty());
}

#[test]
fn chart_grid_strict_ordinary_word_without_point_seed() {
    use crate::geometry::{ChartMetric as _, Point, Strictness, TopologyDomain};
    let frame = crate::geographic::GeographicFrame::crs84();
    let domain = TopologyDomain::Chart(frame);
    let cap = parse("POLYGON((0 74.125,4 76.125,90 78,180 78,-90 74,0 74.125))");
    let wire = parse("LINESTRING(1.75 74.875,2.75 74.875)");
    let backed = parse("POLYGON((0 74,1 75,4 76,90 78,180 78,-90 74,0 74))");
    let direct = parse("POLYGON((0 74,4 76,90 78,180 78,-90 74,0 74))");
    let image = parse("LINESTRING(2 75,3 75)");
    let ordinary = |a, b| {
        overlay_all(
            &[a, b],
            domain,
            OverlayOp::Intersection,
            Strictness::Lenient,
        )
        .unwrap()
    };
    assert!(ordinary(cap, wire).is_empty());
    assert!(ordinary(backed, image.clone()).is_empty());
    assert_eq!(ordinary(direct, image), parse("POINT(2 75)"));
    let model = crate::crs::metric_model(Some("OGC:CRS84")).unwrap();
    let metric = crate::crs::GeodesicMetric::from_model(&model).unwrap();
    let access = || Ok(&metric);
    let context = SourceArcContext::new(domain, Some(&access));
    let cap = parse(
        "POLYGON ZM((0 74.125 0 10,4 76.125 40 10,90 78 90 10,180 78 180 10,-90 74 270 10,0 74.125 0 10))",
    );
    let wire = parse("LINESTRING ZM(1.75 74.875 91 20,2.75 74.875 92 21)");
    let run = |op, limit| {
        let mut work = GridWork::new("Chart strict host without point seed", limit);
        GeographicGrid {
            size: (1., 1.),
            origin: (0., 0.),
            context: &context,
            work: &mut work,
        }
        .aggregate(&rows(vec![cap.clone(), wire.clone()], &[]), op)
    };
    assert!(ready(run(OverlayOp::Intersection, 500_000).unwrap()).is_empty());
    let Shape::GeometryCollection(parts) = ready(run(OverlayOp::Union, 500_000).unwrap()) else {
        panic!("cap and exterior wire must both survive");
    };
    assert_eq!(parts.len(), 2);
    let area = parts
        .iter()
        .find(|p| matches!(p, Shape::Polygon(_)))
        .unwrap();
    let line = parts
        .iter()
        .find(|p| matches!(p, Shape::LineString(_)))
        .unwrap();
    let read = |a, b| {
        overlay_all_with_metric(
            &[a, b],
            domain,
            OverlayOp::Intersection,
            Strictness::Lenient,
            &access,
        )
        .unwrap()
    };
    assert!(read(area.clone(), line.clone()).is_empty());
    assert_eq!(
        read(line.clone(), parse("POINT(2 75)")),
        parse("POINT ZM(2 75 91 20)")
    );
    assert_eq!(
        read(line.clone(), parse("POINT(3 75)")),
        parse("POINT ZM(3 75 92 21)")
    );
    let Shape::Point(knot) = read(area.clone(), parse("POINT(1 75)")) else {
        panic!("missing backed rim visit");
    };
    let arc = crate::crs::ChartEdge::new(
        Point::new_raw_xy(0., 74.125),
        Point::new_raw_xy(4., 76.125),
        frame,
    )
    .unwrap();
    let z = 40.
        * metric
            .chart_edge_interval_length(&arc, 0., 9. / 32.)
            .unwrap()
        / metric.chart_edge_interval_length(&arc, 0., 1.).unwrap();
    assert!(
        (knot.z().unwrap() - z).abs() < 1e-8,
        "{knot:?} expected Z {z}"
    );
    assert_eq!(knot.m(), Some(10.));
    assert!(matches!(
        run(OverlayOp::Union, 40).unwrap_err().kind(),
        crate::error::ErrorKind::Geometry(GeometryErrorKind::GeographicGridWorkLimit { .. })
    ));
}

#[test]
fn chart_grid_principal_word_needs_ordinary_width_private_gap() {
    use crate::geometry::{ChartMetric as _, Point, Strictness, TopologyDomain};
    let domain = TopologyDomain::Chart(crate::geographic::GeographicFrame::crs84());
    let original = parse("POLYGON((-125 74,45 75,180 78,-125 74))");
    let points = parse("MULTIPOINT((-60 73.875),(99 76.125))");
    let drawn = parse("POLYGON((-140 74,-100 74,60 75,100 77,180 78,-140 74))");
    let images = parse("MULTIPOINT((-60 74),(100 76))");
    let ordinary =
        |parts: &[Shape], op| overlay_all(parts, domain, op, Strictness::Lenient).unwrap();
    assert!(ordinary(&[original, points], OverlayOp::Intersection).is_empty());
    assert!(ordinary(&[drawn.clone(), images], OverlayOp::Intersection).is_empty());
    assert_eq!(
        ordinary(&[drawn, parse("POINT(100 77)")], OverlayOp::Intersection),
        parse("POINT(100 77)")
    );
    let TopologyDomain::Chart(frame) = domain else {
        unreachable!()
    };
    let model = crate::crs::metric_model(Some("OGC:CRS84")).unwrap();
    let metric = crate::crs::GeodesicMetric::from_model(&model).unwrap();
    let access = || Ok(&metric);
    let context = SourceArcContext::new(domain, Some(&access));
    let cap = parse("POLYGON ZM((-125 74 0 100,45 75 170 100,180 78 305 100,-125 74 0 100))");
    let marks = parse("MULTIPOINT ZM((-60 73.875 999 300),(99 76.125 888 400))");
    let run = |op, limit| {
        let mut work = GridWork::new("Chart joint private interval roster", limit);
        GeographicGrid {
            size: (40., 1.),
            origin: (-180., 0.),
            context: &context,
            work: &mut work,
        }
        .aggregate(&rows(vec![cap.clone(), marks.clone()], &[]), op)
    };
    assert!(ready(run(OverlayOp::Intersection, 500_000).unwrap()).is_empty());
    let output = ready(run(OverlayOp::Union, 500_000).unwrap());
    let Shape::GeometryCollection(parts) = output else {
        panic!("both exterior roots must survive")
    };
    assert_eq!(parts.len(), 3);
    assert!(parts.contains(&parse("POINT ZM(-60 74 999 300)")));
    assert!(parts.contains(&parse("POINT ZM(100 76 888 400)")));
    let area = parts
        .iter()
        .find(|p| matches!(p, Shape::Polygon(_)))
        .unwrap();
    let read = |probe| {
        overlay_all_with_metric(
            &[area.clone(), parse(probe)],
            domain,
            OverlayOp::Intersection,
            Strictness::Lenient,
            &access,
        )
        .unwrap()
    };
    assert!(read("POINT(-60 74)").is_empty());
    assert!(read("POINT(100 76)").is_empty());
    for (probe, a, b, t, z, dz) in [
        (
            "POINT(-100 74)",
            (-125., 74.),
            (45., 75.),
            5. / 34.,
            0.,
            170.,
        ),
        (
            "POINT(100 77)",
            (45., 75.),
            (180., 78.),
            19. / 36.,
            170.,
            135.,
        ),
    ] {
        let arc = crate::crs::ChartEdge::new(
            Point::new_raw_xy(a.0, a.1),
            Point::new_raw_xy(b.0, b.1),
            frame,
        )
        .unwrap();
        let expected = z + dz * metric.chart_edge_interval_length(&arc, 0., t).unwrap()
            / metric.chart_edge_interval_length(&arc, 0., 1.).unwrap();
        let Shape::Point(knot) = read(probe) else {
            panic!("backed private knot omitted: {probe}")
        };
        assert_eq!(knot.m(), Some(100.));
        assert!(
            (knot.z().unwrap() - expected).abs() < 1e-8,
            "{knot:?} expected Z {expected}"
        );
    }
    assert!(matches!(
        run(OverlayOp::Union, 40).unwrap_err().kind(),
        crate::error::ErrorKind::Geometry(GeometryErrorKind::GeographicGridWorkLimit { .. })
    ));
}

#[test]
fn chart_grid_reroutes_shared_and_wide_private_words_jointly() {
    use crate::geometry::{ChartMetric as _, Point, Strictness, TopologyDomain};
    let frame = crate::geographic::GeographicFrame::crs84();
    let model = crate::crs::metric_model(Some("OGC:CRS84")).unwrap();
    let metric = crate::crs::GeodesicMetric::from_model(&model).unwrap();
    let access = || Ok(&metric);
    let context = SourceArcContext::new(TopologyDomain::Chart(frame), Some(&access));
    let run = |parts, op, budget| {
        let mut work = GridWork::new("Chart joint shared and wide private words", budget);
        GeographicGrid {
            size: (40., 1.),
            origin: (-180., 0.),
            context: &context,
            work: &mut work,
        }
        .aggregate(&rows(parts, &[]), op)
    };
    let progress = |(ax, ay), (bx, by), clock| {
        let edge =
            crate::crs::ChartEdge::new(Point::new_raw_xy(ax, ay), Point::new_raw_xy(bx, by), frame)
                .unwrap();
        metric.chart_edge_interval_length(&edge, 0., clock).unwrap()
            / metric.chart_edge_interval_length(&edge, 0., 1.).unwrap()
    };
    for reverse in [false, true] {
        let cap = parse(if reverse {
            "POLYGON ZM((-125 74 0 100,-180 78 305 100,45 75 170 100,-125 74 0 100))"
        } else {
            "POLYGON ZM((-125 74 0 100,45 75 170 100,180 78 305 100,-125 74 0 100))"
        });
        // The line runs opposite to the cap's authored shared interval.
        let shared = parse(if reverse {
            "LINESTRING ZM(45 75 270 100,-180 78 405 100)"
        } else {
            "LINESTRING ZM(180 78 405 100,45 75 270 100)"
        });
        let inputs = vec![
            cap,
            shared,
            parse("POINT ZM(-60 73.875 999 300)"),
            parse("POINT ZM(99 76.125 888 400)"),
        ];
        let union = ready(run(inputs.clone(), OverlayOp::Union, 500_000).unwrap());
        assert!(ready(run(inputs.clone(), OverlayOp::Intersection, 500_000).unwrap()).is_empty());
        let Shape::GeometryCollection(parts) = union else {
            panic!("the cap and its two exterior points must survive")
        };
        assert_eq!(parts.len(), 3);
        assert!(parts.contains(&parse("POINT ZM(-60 74 999 300)")));
        assert!(parts.contains(&parse("POINT ZM(100 76 888 400)")));
        let area = parts
            .iter()
            .find(|p| matches!(p, Shape::Polygon(_)))
            .unwrap();
        let read = |mark| {
            overlay_all_with_metric(
                &[area.clone(), parse(mark)],
                TopologyDomain::Chart(frame),
                OverlayOp::Intersection,
                Strictness::Lenient,
                &access,
            )
            .unwrap()
        };
        assert!(read("POINT(-60 74)").is_empty());
        assert!(read("POINT(100 76)").is_empty());
        assert_eq!(read("POINT(0 85)"), parse("POINT(0 85)"));
        // The retained private cell is x in [-120,-80), the shared
        // cell is x in [112.5,120). Sample the unsnapped arclengths.
        for (probe, expected) in [
            (
                "POINT(-100 74)",
                170. * progress((-125., 74.), (45., 75.), 5. / 34.),
            ),
            (
                "POINT(100 77)",
                220. + 135. * progress((45., 75.), (180., 78.), 19. / 36.),
            ),
        ] {
            let Shape::Point(knot) = read(probe) else {
                panic!("missing backed waypoint {probe}")
            };
            assert_eq!(knot.m(), Some(100.));
            assert!(
                (knot.z().unwrap() - expected).abs() < 1e-8,
                "{knot:?}, expected Z {expected}"
            );
        }
        assert!(matches!(
            run(inputs, OverlayOp::Union, 40).unwrap_err().kind(),
            crate::error::ErrorKind::Geometry(GeometryErrorKind::GeographicGridWorkLimit { .. })
        ));
    }
}

#[test]
fn chart_grid_completes_principal_sloped_periodic_words() {
    use crate::geometry::{ChartMetric as _, Point};
    let frame = crate::geographic::GeographicFrame::crs84();
    let model = crate::crs::metric_model(Some("OGC:CRS84")).unwrap();
    let metric = crate::crs::GeodesicMetric::from_model(&model).unwrap();
    let access = || Ok(&metric);
    let context =
        SourceArcContext::new(crate::geometry::TopologyDomain::Chart(frame), Some(&access));
    let run = |parts, op, budget| {
        let mut work = GridWork::new("Chart principal sloped word domain", budget);
        GeographicGrid {
            size: (72., 1.),
            origin: (-180., 0.),
            context: &context,
            work: &mut work,
        }
        .aggregate(&rows(parts, &[]), op)
    };
    let original = crate::crs::ChartEdge::new(
        Point::new_raw_xy(-80., 74.),
        Point::new_raw_xy(80., 75.),
        frame,
    )
    .unwrap();
    let length = metric
        .chart_edge_interval_length(&original, 0., 1.)
        .unwrap();
    for reverse in [false, true] {
        let cap = parse(if reverse {
            "POLYGON ZM((-80 74 0 100,-180 74 100 100,80 75 160 100,-80 74 0 100))"
        } else {
            "POLYGON ZM((-80 74 0 100,80 75 160 100,180 74 100 100,-80 74 0 100))"
        });
        for (mark, inside, probe, knot) in [
            (
                parse("POINT ZM(-36 73.875 999 300)"),
                false,
                parse("POINT(-36 74)"),
                (36., 75.),
            ),
            (
                parse("POINT ZM(36 75 999 300)"),
                true,
                parse("POINT(36 75)"),
                (-36., 74.),
            ),
        ] {
            let inputs = vec![cap.clone(), mark.clone()];
            let selected = ready(run(inputs.clone(), OverlayOp::Intersection, 500_000).unwrap());
            if inside {
                assert_eq!(selected, mark);
            } else {
                assert!(selected.is_empty());
            }
            let output = ready(run(inputs.clone(), OverlayOp::Union, 500_000).unwrap());
            let area = match &output {
                Shape::Polygon(_) => output.clone(),
                Shape::GeometryCollection(parts) => parts
                    .iter()
                    .find(|p| matches!(p, Shape::Polygon(_)))
                    .unwrap()
                    .clone(),
                Shape::Point(_)
                | Shape::MultiPoint(_)
                | Shape::LineString(_)
                | Shape::MultiLineString(_)
                | Shape::MultiPolygon(_)
                | Shape::Empty(..) => panic!("missing periodic occupied side: {output:?}"),
                Shape::Extended(_) => unreachable!("test fixtures hold simple features only"),
            };
            let read = |probe| {
                overlay_all_with_metric(
                    &[area.clone(), probe],
                    crate::geometry::TopologyDomain::Chart(frame),
                    OverlayOp::Intersection,
                    crate::geometry::Strictness::Lenient,
                    &access,
                )
                .unwrap()
            };
            assert_eq!(!read(probe).is_empty(), inside);
            let Shape::Point(p) = read(parse(&format!("POINT({} {})", knot.0, knot.1))) else {
                panic!("missing written waypoint")
            };
            assert_eq!((p.x, p.y, p.m()), (knot.0, knot.1, Some(100.)));
            // Independently, the backed longitude cells are [-72,0)
            // and [0,72); their midpoints give clocks 11/40 and 29/40.
            let clock = if knot.0 < 0. { 11. / 40. } else { 29. / 40. };
            let expected = 160.
                * metric
                    .chart_edge_interval_length(&original, 0., clock)
                    .unwrap()
                / length;
            assert!(
                (p.z().unwrap() - expected).abs() < 1e-8,
                "{p:?} expected Z {expected}"
            );
            assert!(matches!(
                run(inputs, OverlayOp::Union, 40).unwrap_err().kind(),
                crate::error::ErrorKind::Geometry(
                    GeometryErrorKind::GeographicGridWorkLimit { .. }
                )
            ));
        }
    }
}

#[test]
fn chart_grid_encodes_a_wide_axial_arc_of_a_periodic_ring() {
    use crate::geometry::types::{SurfaceRing, SurfaceSide};
    use crate::geometry::{ChartMetric as _, Point, Polygon, Strictness, TopologyDomain};
    let frame = crate::geographic::GeographicFrame::crs84();
    let model = crate::crs::metric_model(Some("OGC:CRS84")).unwrap();
    let metric = crate::crs::GeodesicMetric::from_model(&model).unwrap();
    let access = || Ok(&metric);
    let context = SourceArcContext::new(TopologyDomain::Chart(frame), Some(&access));
    let run = |parts, op| {
        let mut work = GridWork::new("Chart wide periodic ring", 500_000);
        GeographicGrid {
            size: (72., 1.),
            origin: (-180., 0.),
            context: &context,
            work: &mut work,
        }
        .aggregate(&rows(parts, &[]), op)
        .unwrap()
    };
    for reverse in [false, true] {
        let cap = parse(if reverse {
            "POLYGON ZM((-80 74 0 100,-180 74 100 100,80 74 160 100,-80 74 0 100))"
        } else {
            "POLYGON ZM((-80 74 0 100,80 74 160 100,180 74 100 100,-80 74 0 100))"
        });
        let Shape::Polygon(poly) = &cap else {
            unreachable!()
        };
        let side = if reverse {
            SurfaceSide::Left
        } else {
            SurfaceSide::Right
        };
        let complement = Shape::Polygon(Polygon::surface(
            SurfaceRing::new(poly.shell().unwrap().clone(), side),
            vec![],
        ));
        let north = parse("POINT(0 80)");
        let south = parse("POINT(0 70)");
        for (area, inside, outside) in [
            (cap, north, south.clone()),
            (complement, south, parse("POINT(0 80)")),
        ] {
            let marks = parse("MULTIPOINT((0 80),(0 70))");
            let op = OverlayOp::Intersection;
            let Shape::Point(hit) = ready(run(vec![area.clone(), marks], op)) else {
                panic!("the unchanged selected side keeps exactly one probe")
            };
            let Shape::Point(authored) = inside.clone() else {
                unreachable!()
            };
            assert_eq!((hit.x, hit.y), (36., authored.y));
            let output = ready(run(vec![area, inside], OverlayOp::Union));
            let read = |probe| {
                overlay_all_with_metric(
                    &[output.clone(), probe],
                    TopologyDomain::Chart(frame),
                    op,
                    Strictness::Lenient,
                    &access,
                )
                .unwrap()
            };
            assert_eq!(
                read(parse(&format!("POINT(36 {})", authored.y))),
                parse(&format!("POINT(36 {})", authored.y))
            );
            assert!(read(outside).is_empty());
            let Shape::Point(knot) = read(parse("POINT(-36 74)")) else {
                panic!("the backed encoding vertex must survive")
            };
            assert_eq!((knot.x, knot.y, knot.m()), (-36., 74., Some(100.)));
            assert!((knot.z().unwrap() - 44.).abs() < 1e-9, "{knot:?}");
        }
    }
    // The rim and wire share every original clock on this carrier.
    let sloped = parse("POLYGON((-80 74,80 75,180 74,-80 74))");
    let line = parse("LINESTRING(-80 74,80 75)");
    let ordinary = |parts: &[Shape], op| {
        overlay_all(
            parts,
            crate::geometry::TopologyDomain::Chart(frame),
            op,
            Strictness::Lenient,
        )
        .unwrap()
    };
    let (u, i, x) = (
        OverlayOp::Union,
        OverlayOp::Intersection,
        OverlayOp::SymmetricDifference,
    );
    assert!(ordinary(&[ordinary(&[sloped.clone(), line.clone()], i), line], x).is_empty());
    let alternatives = [
        (
            parse("POLYGON((-108 74,-36 74,108 75,180 74,-108 74))"),
            parse("LINESTRING(-108 74,-36 74,108 75)"),
        ),
        (
            parse("POLYGON((-108 74,36 75,108 75,180 74,-108 74))"),
            parse("LINESTRING(-108 74,36 75,108 75)"),
        ),
    ];
    for (area, wire) in &alternatives {
        assert!(
            ordinary(
                &[ordinary(&[area.clone(), wire.clone()], i), wire.clone()],
                x
            )
            .is_empty()
        );
    }
    let arc = crate::crs::ChartEdge::new(
        Point::new_raw_xy(-80., 74.),
        Point::new_raw_xy(80., 75.),
        frame,
    )
    .unwrap();
    let mut chosen = None;
    for reverse in [false, true] {
        let (rim, wire) = if reverse {
            (
                "POLYGON ZM((-80 74 0 100,-180 74 100 100,80 75 160 100,-80 74 0 100))",
                "LINESTRING ZM(-80 74 200 100,80 75 360 100)",
            )
        } else {
            (
                "POLYGON ZM((-80 74 0 100,80 75 160 100,180 74 100 100,-80 74 0 100))",
                "LINESTRING ZM(80 75 360 100,-80 74 200 100)",
            )
        };
        let pair = if reverse {
            vec![parse(wire), parse(rim)]
        } else {
            vec![parse(rim), parse(wire)]
        };
        let mut with_root = pair.clone();
        with_root.push(parse("POINT ZM(0 80 7 200)"));
        let got_u = ready(run(with_root, u));
        let got_i = ready(run(pair, i));
        let route = alternatives
            .iter()
            .position(|(area, wire)| {
                ordinary(&[got_u.clone(), area.clone()], x).is_empty()
                    && ordinary(&[got_i.clone(), wire.clone()], x).is_empty()
            })
            .expect("one common authored word must serve both operations");
        assert!(chosen.replace(route).is_none_or(|prior| prior == route));
        let (mark, clock) = if route == 0 {
            ("POINT(-36 74)", 11. / 40.)
        } else {
            ("POINT(36 75)", 29. / 40.)
        };
        let expected = 100.
            + 160. * metric.chart_edge_interval_length(&arc, 0., clock).unwrap()
                / metric.chart_edge_interval_length(&arc, 0., 1.).unwrap();
        for out in [got_u, got_i] {
            let hit = overlay_all_with_metric(
                &[out, parse(mark)],
                crate::geometry::TopologyDomain::Chart(frame),
                i,
                Strictness::Lenient,
                &access,
            )
            .unwrap();
            assert!(
                matches!(hit, Shape::Point(p) if p.m() == Some(100.) && (p.z().unwrap()-expected).abs() < 1e-8),
                "{hit:?}"
            );
        }
    }
    let uncovered = parse("LINESTRING(-80 73.875,80 74.875)");
    assert!(ordinary(&[sloped.clone(), uncovered.clone()], i).is_empty());
    assert!(matches!(
        run(vec![sloped, uncovered], u),
        GridOutcome::Unresolved(_)
    ));
}

#[test]
fn chart_grid_oblique_selected_word_has_a_complete_signed_gap() {
    use crate::geometry::{ChartMetric as _, Point, Strictness, TopologyDomain};
    let frame = crate::geographic::GeographicFrame::crs84();
    let domain = TopologyDomain::Chart(frame);
    let sphere = geographiclib_rs::Geodesic::new(6_371_000., 0.);
    let metric = crate::crs::EllipsoidMetric::for_geodesic_at_frame(&sphere, 0, frame);
    let access = || Ok(&metric);
    let context = SourceArcContext::new(domain, Some(&access));
    let line = parse("LINESTRING ZM(-89 0 11 100,89 2 189 100)");
    let mark = parse("POINT ZM(58 5 999 300)");
    let read = |parts: &[Shape], op| {
        overlay_all_with_metric(parts, domain, op, Strictness::Lenient, &access).unwrap()
    };
    let i = OverlayOp::Intersection;
    assert!(read(&[line.clone(), mark.clone()], i).is_empty());
    assert!(!read(&[line.clone(), parse("POINT(0 1)")], i).is_empty());
    for alias in ["LINESTRING(-91 0,90 2)", "LINESTRING(269 0,90 2)"] {
        assert!(read(&[parse(alias), parse("POINT(0 1)")], i).is_empty());
    }
    let backed = parse("LINESTRING(-91 0,9 1,109 2)");
    assert_eq!(read(&[backed, parse("POINT(9 1)")], i), parse("POINT(9 1)"));
    let run = |parts, op, step, budget| {
        let mut work = GridWork::new("Chart oblique selected signed gap", budget);
        let result = GeographicGrid {
            size: (step, 1.),
            origin: (-91., 0.),
            context: &context,
            work: &mut work,
        }
        .aggregate(&rows(parts, &[]), op);
        (result, work.spent())
    };
    let input = vec![line.clone(), mark.clone()];
    let (blocked, spent) = run(input.clone(), OverlayOp::Union, 181., 500_000);
    assert!(
        matches!(blocked, Ok(GridOutcome::Incompatible(0))),
        "{blocked:?}"
    );
    assert!(ready(run(input.clone(), i, 181., 500_000).0.unwrap()).is_empty());
    assert_eq!(
        ready(
            run(vec![mark, line], OverlayOp::Difference, 181., 500_000)
                .0
                .unwrap()
        ),
        parse("POINT ZM(90 5 999 300)")
    );
    assert!(matches!(
        run(input.clone(), OverlayOp::Union, 181., spent - 1)
            .0
            .unwrap_err()
            .kind(),
        crate::error::ErrorKind::Geometry(GeometryErrorKind::GeographicGridWorkLimit { .. })
    ));
    let actual = ready(run(input, OverlayOp::Union, 100., 500_000).0.unwrap());
    let Shape::GeometryCollection(parts) = actual else {
        panic!("writable oblique path and detached point")
    };
    let path = parts
        .iter()
        .find(|p| matches!(p, Shape::LineString(_)))
        .unwrap();
    let expected = parse("LINESTRING(-91 0,9 1,109 2)");
    assert!(read(&[path.clone(), expected], OverlayOp::SymmetricDifference).is_empty());
    let Shape::Point(knot) = read(&[path.clone(), parse("POINT(9 1)")], i) else {
        panic!("source-backed knot did not read back")
    };
    // At the middle site, x contributes [24/89,74/89) and y
    // [1/4,3/4). Their intersection has midpoint 363/712.
    let clock = 363. / 712.;
    let arc = crate::crs::ChartEdge::new(
        Point::new_raw_xy(-89., 0.),
        Point::new_raw_xy(89., 2.),
        frame,
    )
    .unwrap();
    let z = 11.
        + 178. * metric.chart_edge_interval_length(&arc, 0., clock).unwrap()
            / metric.chart_edge_interval_length(&arc, 0., 1.).unwrap();
    assert!(
        (knot.z().unwrap() - z).abs() < 1e-8,
        "{knot:?}; expected Z{z}"
    );
    assert_eq!(knot.m(), Some(100.));
}

#[test]
fn chart_grid_selects_fixed_signed_link_inside_a_measured_path() {
    use crate::geometry::{Strictness, TopologyDomain};
    let frame = crate::geographic::GeographicFrame::crs84();
    let domain = TopologyDomain::Chart(frame);
    let model = crate::crs::metric_model(Some("OGC:CRS84")).unwrap();
    let metric = crate::crs::GeodesicMetric::from_model(&model).unwrap();
    let access = || Ok(&metric);
    let context = SourceArcContext::new(domain, Some(&access));
    let ordinary = |parts: &[Shape], op| {
        overlay_all_with_metric(parts, domain, op, Strictness::Lenient, &access).unwrap()
    };
    let run = |parts, op, step, budget| {
        let mut work = GridWork::new("fixed signed link in a Chart path", budget);
        GeographicGrid {
            size: (step, 1.),
            origin: (-91., 0.),
            context: &context,
            work: &mut work,
        }
        .aggregate(&rows(parts, &[]), op)
    };
    let (u, i, d, x) = (
        OverlayOp::Union,
        OverlayOp::Intersection,
        OverlayOp::Difference,
        OverlayOp::SymmetricDifference,
    );
    let points = parse("MULTIPOINT ZM((89 5 399 100),(58 12 999 300))");
    let reference = parse("LINESTRING ZM(-91 0 11 100,9 0 109 100,109 0 189 100,109 5 344 100)");
    let detached = parse("POINT ZM(9 12 999 300)");
    let expected_u = ordinary(&[reference, detached], u);
    for reversed in [false, true] {
        let line = parse(if reversed {
            "LINESTRING ZM(89 5 289 100,89 0 189 100,-89 0 11 100)"
        } else {
            "LINESTRING ZM(-89 0 11 100,89 0 189 100,89 5 289 100)"
        });
        assert_eq!(
            ordinary(&[line.clone(), points.clone()], i),
            parse("POINT ZM(89 5 344 100)")
        );
        let pair = if reversed {
            vec![points.clone(), line.clone()]
        } else {
            vec![line.clone(), points.clone()]
        };
        let coarse_u = run(pair.clone(), u, 181., 500_000);
        let coarse_i = run(pair.clone(), i, 181., 500_000);
        let coarse_d = run(vec![points.clone(), line], d, 181., 500_000);
        let fine_u = run(pair, u, 100., 500_000);
        assert!(
            matches!(coarse_u, Ok(GridOutcome::Incompatible(_))),
            "{coarse_u:?}"
        );
        assert_eq!(ready(coarse_i.unwrap()), parse("POINT ZM(90 5 344 100)"));
        assert_eq!(ready(coarse_d.unwrap()), parse("POINT ZM(90 12 999 300)"));
        let fine = ready(fine_u.unwrap());
        assert!(ordinary(&[fine.clone(), expected_u.clone()], x).is_empty());
        let Shape::Point(knot) = ordinary(&[fine, parse("POINT(9 0)")], i) else {
            panic!("missing backed selected waypoint");
        };
        assert!((knot.z().unwrap() - 109.).abs() < 1e-9);
        assert_eq!(knot.m(), Some(100.));
    }
}

#[test]
fn chart_grid_fixed_signed_link_requires_a_reingressible_arc() {
    let frame = crate::geographic::GeographicFrame::crs84();
    let model = crate::crs::metric_model(Some("OGC:CRS84")).unwrap();
    let metric = crate::crs::GeodesicMetric::from_model(&model).unwrap();
    let access = || Ok(&metric);
    let context =
        SourceArcContext::new(crate::geometry::TopologyDomain::Chart(frame), Some(&access));
    let select = |parts, op, step, origin, work: &mut GridWork| {
        GeographicGrid {
            size: (step, 1.),
            origin: (origin, 0.),
            context: &context,
            work,
        }
        .aggregate(&rows(parts, &[]), op)
    };
    let run_at = |parts, op, step, origin| {
        select(
            parts,
            op,
            step,
            origin,
            &mut GridWork::new("Chart fixed signed word", 500_000),
        )
    };
    let run = |parts, op, step| run_at(parts, op, step, -91.);
    let line_longitudes = |shape: Shape| {
        let Shape::GeometryCollection(parts) = shape else {
            panic!("expected line and point")
        };
        let line = parts.iter().find_map(as_line_string).unwrap();
        let mut xs = line.points().map(|p| p.x).collect::<Vec<_>>();
        xs.sort_unstable_by(f64::total_cmp);
        xs
    };
    let ordinary = |words: [&str; 2]| {
        overlay_all(
            &words.map(parse),
            crate::geometry::TopologyDomain::Chart(frame),
            OverlayOp::Intersection,
            crate::geometry::Strictness::Lenient,
        )
        .unwrap()
    };
    assert_eq!(
        ordinary(["LINESTRING(-91 0,-0.5 0,90 0)", "POINT(0 0)"]),
        parse("POINT(0 0)")
    );
    assert!(ordinary(["LINESTRING(-91 0,90 0)", "POINT(0 0)"]).is_empty());
    assert!(ordinary(["LINESTRING(269 0,90 0)", "POINT(0 0)"]).is_empty());
    for [east, west] in [["LINESTRING(-91 0,89 0)", "LINESTRING(269 0,89 0)"], [
        "LINESTRING(89 0,-91 0)",
        "LINESTRING(89 0,269 0)",
    ]] {
        assert_eq!(ordinary([east, "POINT(0 0)"]), parse("POINT(0 0)"));
        assert!(ordinary([west, "POINT(0 0)"]).is_empty());
    }
    for reverse in [false, true] {
        let line = parse(if reverse {
            "LINESTRING ZM(89 0 189 100,-89 0 11 100)"
        } else {
            "LINESTRING ZM(-89 0 11 100,89 0 189 100)"
        });
        let point = parse("POINT ZM(58 5 999 300)");
        let blocked = vec![line.clone(), point.clone()];
        let mut work = GridWork::new("Chart fixed signed word", 500_000);
        let union = select(blocked.clone(), OverlayOp::Union, 181., -91., &mut work);
        assert!(
            matches!(union, Ok(GridOutcome::Incompatible(_))),
            "{union:?}"
        );
        let mut lower = GridWork::new("Chart fixed signed word", work.spent() - 1);
        assert!(matches!(
            select(blocked, OverlayOp::Union, 181., -91., &mut lower)
                .unwrap_err()
                .kind(),
            crate::error::ErrorKind::Geometry(GeometryErrorKind::GeographicGridWorkLimit { .. })
        ));
        assert!(
            ready(
                run(
                    vec![line.clone(), point.clone()],
                    OverlayOp::Intersection,
                    181.
                )
                .unwrap()
            )
            .is_empty()
        );
        assert_eq!(
            ready(
                run(
                    vec![point.clone(), line.clone()],
                    OverlayOp::Difference,
                    181.
                )
                .unwrap()
            ),
            parse("POINT ZM(90 5 999 300)")
        );
        let subdivided =
            ready(run(vec![line.clone(), point.clone()], OverlayOp::Union, 100.).unwrap());
        let Shape::GeometryCollection(parts) = subdivided else {
            panic!("expected writable line and detached point")
        };
        let path = parts
            .iter()
            .find(|part| matches!(part, Shape::LineString(_)))
            .unwrap();
        let Shape::LineString(path) = path else {
            unreachable!()
        };
        let mut points = path.points().collect::<Vec<_>>();
        points.sort_unstable_by(|a, b| a.x.total_cmp(&b.x));
        assert_eq!(
            points.iter().map(|p| (p.x, p.y, p.m())).collect::<Vec<_>>(),
            [
                (-91., 0., Some(100.)),
                (9., 0., Some(100.)),
                (109., 0., Some(100.))
            ]
        );
        assert!((points[1].z().unwrap() - 109.).abs() < 1e-9);
        assert!(
            !overlay_all(
                &[Shape::LineString(path.clone()), parse("POINT(9 0)")],
                crate::geometry::TopologyDomain::Chart(frame),
                OverlayOp::Intersection,
                crate::geometry::Strictness::Lenient
            )
            .unwrap()
            .is_empty()
        );
        let xy_line = parse(if reverse {
            "LINESTRING(89 0,-89 0)"
        } else {
            "LINESTRING(-89 0,89 0)"
        });
        let xy_point = parse("POINT(58 5)");
        assert_eq!(
            line_longitudes(ready(
                run(
                    vec![xy_line.clone(), xy_point.clone()],
                    OverlayOp::Union,
                    180.
                )
                .unwrap()
            )),
            [-91., 89.]
        );
        let near_origin = (-91.0_f64).next_down();
        let near_hi = 89.0_f64.next_down().next_down();
        assert_eq!(near_hi - near_origin, 180.);
        assert_eq!(
            line_longitudes(ready(
                run_at(
                    vec![xy_line.clone(), xy_point.clone()],
                    OverlayOp::Union,
                    60.0_f64.next_down(),
                    near_origin
                )
                .unwrap()
            )),
            [near_origin, near_hi]
        );
        assert_eq!(
            line_longitudes(ready(
                run(vec![xy_line, xy_point], OverlayOp::Union, 100.).unwrap()
            )),
            [-91., 9., 109.]
        );
        // The first site's second sublink is exactly below 180°, but
        // its binary64 difference rounds to 180°. Keep the backed visit.
        let split_origin = (-141.0_f64).next_up();
        let split_mid = (-51.0_f64).next_up().next_up();
        assert_eq!(129. - split_mid, 180.);
        let long = parse(if reverse {
            "LINESTRING(84 0,-95.99999999999999 0)"
        } else {
            "LINESTRING(-95.99999999999999 0,84 0)"
        });
        assert_eq!(
            line_longitudes(ready(
                run_at(
                    vec![long, parse("POINT(58 5)")],
                    OverlayOp::Union,
                    90.0_f64.next_down(),
                    split_origin
                )
                .unwrap()
            )),
            [split_origin, split_mid, 129.]
        );
        let union = ready(run(vec![line, point], OverlayOp::Union, 179.).unwrap());
        let Shape::GeometryCollection(parts) = union else {
            panic!("expected line and detached point")
        };
        assert!(parts.iter().any(|s| s == &parse("POINT ZM(88 5 999 300)")));
        let line = parts
            .iter()
            .find(|s| matches!(s, Shape::LineString(_)))
            .unwrap();
        let Shape::LineString(path) = line else {
            unreachable!()
        };
        let mut xs = path.points().map(|p| p.x).collect::<Vec<_>>();
        xs.sort_unstable_by(f64::total_cmp);
        assert_eq!(xs, [-91., 88.]);
    }
}

#[test]
fn chart_grid_host_retry_ignores_an_unrelated_shared_schedule() {
    use crate::geometry::TopologyDomain;
    let frame = crate::geographic::GeographicFrame::crs84();
    let model = crate::crs::metric_model(Some("OGC:CRS84")).unwrap();
    let metric = crate::crs::GeodesicMetric::from_model(&model).unwrap();
    let access = || Ok(&metric);
    let context = SourceArcContext::new(TopologyDomain::Chart(frame), Some(&access));
    let run = |parts, op, budget| {
        let mut work = GridWork::new("Chart shared bundle versus detached host", budget);
        GeographicGrid {
            size: (1., 1.),
            origin: (0., 0.),
            context: &context,
            work: &mut work,
        }
        .aggregate(&rows(parts, &[]), op)
    };
    let original = parse("POINT ZM(20.4 71.99 100 900)");
    for reverse in [false, true] {
        let cap = parse(if reverse {
            "POLYGON ZM((0 70.25 0 100,-90 70.25 30 100,-180 78 20 100,90 78 10 100,0 70.25 0 100))"
        } else {
            "POLYGON ZM((0 70.25 0 100,90 78 10 100,180 78 20 100,-90 70.25 30 100,0 70.25 0 100))"
        });
        let line = parse(if reverse {
            "LINESTRING ZM(135 78 220 100,90 78 200 100)"
        } else {
            "LINESTRING ZM(90 78 200 100,135 78 220 100)"
        });
        let inputs = if reverse {
            vec![original.clone(), line, cap]
        } else {
            vec![cap, line, original.clone()]
        };
        assert!(ready(run(inputs.clone(), OverlayOp::Intersection, 500_000).unwrap()).is_empty());
        let union = ready(run(inputs, OverlayOp::Union, 500_000).unwrap());
        let Shape::GeometryCollection(parts) = &union else {
            panic!("expected the repaired cap and its detached point")
        };
        let detached = parse("POINT ZM(20 72 100 900)");
        assert!(parts.iter().any(|part| part == &detached));
        let cap = parts
            .iter()
            .find(|part| matches!(part, Shape::Polygon(_)))
            .unwrap();
        assert!(
            ready(
                run(
                    vec![cap.clone(), detached],
                    OverlayOp::Intersection,
                    500_000
                )
                .unwrap()
            )
            .is_empty()
        );
        assert_eq!(
            ready(
                run(
                    vec![union, parse("POINT(90 78)")],
                    OverlayOp::Intersection,
                    500_000
                )
                .unwrap()
            ),
            parse("POINT ZM(90 78 105 100)")
        );
    }
}

#[test]
fn chart_grid_preserves_moved_periodic_point_incidence_and_hosts() {
    use crate::geometry::relate::Loc;
    use crate::geometry::{Point, Strictness, TopologyDomain};
    let frame = crate::geographic::GeographicFrame::crs84();
    let model = crate::crs::metric_model(Some("OGC:CRS84")).unwrap();
    let metric = crate::crs::GeodesicMetric::from_model(&model).unwrap();
    let access = || Ok(&metric);
    let context = SourceArcContext::new(TopologyDomain::Chart(frame), Some(&access));
    let a = parse("POLYGON((0 70.25,90 78,180 78,-90 70.25,0 70.25))");
    let b = parse("POLYGON((0 74,90 74,180 74,-90 74,0 74))");
    let c = parse("POLYGON((0 82,90 82,180 82,-90 82,0 82))");
    let marks = parse(
        "MULTIPOINT((30.25 74),(0.25 72.25),(90.25 76.25),(0.25 80.25),(0.25 84.25),(90.25 70.25))",
    );
    let run = |shapes, op| {
        let input = rows(shapes, &[]);
        let mut work = GridWork::new("Chart moved periodic point hosts", 5_000_000);
        GeographicGrid {
            size: (1., 1.),
            origin: (0., 0.),
            context: &context,
            work: &mut work,
        }
        .aggregate(&input, op)
        .unwrap()
    };
    let ordinary = |shapes: &[Shape], op| {
        overlay::overlay_all(shapes, TopologyDomain::Chart(frame), op, Strictness::Strict).unwrap()
    };
    let point_sites = |shape: &Shape| {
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
    };
    let membership = |shape: &Shape, xy: &[(f64, f64)]| {
        let view = crate::geographic::ScalarGeographicView::try_new(frame, shape).unwrap();
        let topology =
            topology::ExactGeographicTopology::from_views_as_set(frame, std::iter::once(view))
                .unwrap();
        xy.iter()
            .map(|&(x, y)| topology.locate_point(Point::new_raw_xy(x, y)).unwrap().area)
            .collect::<Vec<_>>()
    };
    let intersection = OverlayOp::Intersection;
    let union = OverlayOp::Union;
    assert_eq!(
        point_sites(&ordinary(
            &[a.clone(), b.clone(), marks.clone()],
            intersection
        )),
        [(0.25, 80.25), (0.25, 84.25), (30.25, 74.)]
    );
    let exclusive = [(0.25, 72.25), (90.25, 76.25)];
    assert_eq!(membership(&a, &exclusive), [Loc::Interior, Loc::Exterior]);
    assert_eq!(membership(&b, &exclusive), [Loc::Exterior, Loc::Interior]);
    assert_eq!(membership(&c, &[(0.25, 80.25), (0.25, 84.25)]), [
        Loc::Exterior,
        Loc::Interior
    ]);
    let hit = ready(run(vec![marks.clone(), b.clone(), a.clone()], intersection));
    assert_eq!(point_sites(&hit), [(0., 80.), (0., 84.), (30., 74.)]);
    let all = ready(run(vec![c.clone(), marks, a.clone(), b.clone()], union));
    let Shape::GeometryCollection(parts) = all else {
        panic!("expected cap and detached exterior point");
    };
    let mut polygon = None;
    let mut points = Vec::new();
    for part in &parts {
        if matches!(part, Shape::Polygon(_)) {
            assert!(polygon.replace(part.clone()).is_none());
        } else {
            points.extend(point_sites(part));
        }
    }
    assert_eq!(points, [(90., 70.)]);
    let retained_cap = ready(run(vec![a.clone(), b.clone()], intersection));
    assert_eq!(
        point_sites(&ready(run(vec![retained_cap, hit], intersection))),
        [(0., 80.), (0., 84.), (30., 74.)]
    );
    assert_eq!(
        membership(&polygon.unwrap(), &[(0., 72.), (90., 76.)]),
        [Loc::Interior; 2]
    );

    // A detached root reaches B's boundary even though Union would
    // absorb it. Reject before selection, not just when it is visible.
    assert_eq!(membership(&b, &[(24.25, 73.75), (24., 74.)]), [
        Loc::Exterior,
        Loc::Boundary
    ]);
    // Both roots stay detached but switch to the interior of the unedited drawing.
    let original_union = ordinary(&[a.clone(), b.clone(), c.clone()], union);
    let drawn_union = ready(run(vec![a.clone(), b.clone(), c.clone()], union));
    assert_eq!(
        membership(&original_union, &[(20.4, 71.99), (-110.4, 71.99)]),
        [Loc::Exterior; 2]
    );
    let probes = [(20., 72.), (-110., 72.)];
    assert_eq!(membership(&drawn_union, &probes), [Loc::Interior; 2]);
    // Each single repair leaves the other disjoint longitude interval unchanged.
    for (wkt, expected) in [
        ("POINT(20.4 71.99)", [Loc::Exterior, Loc::Interior]),
        ("POINT(-110.4 71.99)", [Loc::Interior, Loc::Exterior]),
    ] {
        let result = run(vec![a.clone(), b.clone(), c.clone(), parse(wkt)], union);
        assert!(
            matches!(result, GridOutcome::Ready(_)),
            "expected a single repair for {wkt}"
        );
        let result = ready(result);
        let Shape::GeometryCollection(parts) = result else {
            panic!("expected a detached root");
        };
        let cap = parts
            .iter()
            .find(|p| matches!(p, Shape::Polygon(_)))
            .unwrap();
        assert_eq!(membership(cap, &probes), expected);
    }
    let root = parse("POINT(24.25 73.75)");
    let measured = parse("POINT ZM(24.25 73.75 201 303)");
    let measured_pin = parse("POINT ZM(24 74 201 303)");
    for (cap_a, cap_b) in [
        (a.clone(), b.clone()),
        (a.reverse().unwrap(), b.reverse().unwrap()),
    ] {
        let forced = ready(run(
            vec![measured.clone(), cap_b.clone(), cap_a.clone()],
            intersection,
        ));
        assert_eq!(forced, measured_pin);
        let pin_probe = parse("POINT(24 74)");
        assert_eq!(
            ordinary(&[forced, pin_probe.clone()], intersection),
            measured_pin
        );
        assert!(
            ready(run(
                vec![measured.clone(), cap_b.clone()],
                OverlayOp::Difference
            ))
            .is_empty()
        );
        let selected = ready(run(vec![cap_a, cap_b, c.clone(), root.clone()], union));
        assert_eq!(
            ordinary(&[selected, pin_probe.clone()], intersection),
            pin_probe
        );
    }
    assert!(
        ready(run(
            vec![a.clone(), b.clone(), c.clone(), root],
            intersection
        ))
        .is_empty()
    );
    // The two A/B crossings keep their own positions; the scalar
    // supplies only an independent closed contact with the flat B rim.
    let fixed_a = parse("POLYGON((0 70,44 74,90 78,180 78,-134 74,-90 70,0 70))");
    let fixed_b = parse("POLYGON((0 74,24 74,44 74,90 74,180 74,-134 74,-90 74,0 74))");
    let pin = parse("POINT(24 74)");
    assert_eq!(membership(&a, &[(24.25, 73.75)]), [Loc::Interior]);
    assert_eq!(membership(&c, &[(24.25, 73.75)]), [Loc::Exterior]);
    assert_eq!(membership(&fixed_a, &[(24., 74.)]), [Loc::Interior]);
    assert_eq!(membership(&fixed_b, &[(24., 74.)]), [Loc::Boundary]);
    assert!(ordinary(&[b.clone(), parse("POINT(24.25 73.75)")], intersection).is_empty());
    assert_eq!(
        ordinary(&[fixed_a, fixed_b, pin.clone()], intersection),
        pin
    );

    let roots = parse("MULTIPOINT((20.4 71.99),(-110.4 71.99),(0 84))");
    assert_eq!(
        point_sites(&ordinary(
            &[a.clone(), b.clone(), c.clone(), roots.clone()],
            intersection
        )),
        [(0., 84.)]
    );
    let rows_with_probe = vec![a, b, c, roots];
    let recovered = ready(run(rows_with_probe.clone(), union));
    let Shape::GeometryCollection(parts) = recovered else {
        panic!("the recovered union preserves the detached point");
    };
    let mut caps = parts.iter().filter(|p| matches!(p, Shape::Polygon(_)));
    let cap = caps.next().expect("one recovered cap");
    assert!(caps.next().is_none());
    assert_eq!(membership(cap, &probes), [Loc::Exterior; 2]);
    let points = parts
        .iter()
        .filter(|p| !matches!(p, Shape::Polygon(_)))
        .flat_map(point_sites)
        .collect::<Vec<_>>();
    assert_eq!(points.len(), 2);
    assert!(probes.iter().all(|probe| points.contains(probe)));
    assert_eq!(
        point_sites(&ready(run(rows_with_probe.clone(), intersection))),
        [(0., 84.)]
    );
    let reuse = ready(run(
        vec![cap.clone(), parse("MULTIPOINT((20 72),(-110 72),(0 84))")],
        intersection,
    ));
    assert_eq!(point_sites(&reuse), [(0., 84.)]);
    let input = rows(rows_with_probe, &[]);
    let mut work = GridWork::new("Chart moved periodic host refusal", 40);
    let error = GeographicGrid {
        size: (1., 1.),
        origin: (0., 0.),
        context: &context,
        work: &mut work,
    }
    .aggregate(&input, union)
    .unwrap_err();
    assert!(matches!(
        error.kind(),
        crate::error::ErrorKind::Geometry(
            crate::geometry::GeometryErrorKind::GeographicGridWorkLimit { .. }
        )
    ));
}

#[test]
fn chart_grid_preserves_moved_periodic_seam_crossings_and_alias_roots() {
    use crate::geometry::relate::Loc;
    use crate::geometry::{Point, Strictness, TopologyDomain};
    let frame = crate::geographic::GeographicFrame::crs84();
    let model = crate::crs::metric_model(Some("OGC:CRS84")).unwrap();
    let metric = crate::crs::GeodesicMetric::from_model(&model).unwrap();
    let access = || Ok(&metric);
    let context = SourceArcContext::new(TopologyDomain::Chart(frame), Some(&access));
    let a = parse("POLYGON((-150 77,-60 77,60 82,150 82,-150 77))");
    let b = parse("POLYGON((-135 79.5,-45 79.5,45 79.5,135 79.5,-135 79.5))");
    let rev_a = parse("POLYGON((-150 77,150 82,60 82,-60 77,-150 77))");
    let rev_b = parse("POLYGON((-135 79.5,135 79.5,45 79.5,-45 79.5,-135 79.5))");
    let run = |shapes, op, size, origin| {
        let input = rows(shapes, &[]);
        let mut work = GridWork::new("Chart moved periodic seam incidence", 750_000);
        GeographicGrid {
            size,
            origin,
            context: &context,
            work: &mut work,
        }
        .aggregate(&input, op)
        .unwrap()
    };
    let unit = |shapes, op| run(shapes, op, (1., 1.), (0., 0.));
    let locate = |shape: &Shape, probes: &[(f64, f64)]| {
        let view = crate::geographic::ScalarGeographicView::try_new(frame, shape).unwrap();
        let topology =
            topology::ExactGeographicTopology::from_views_as_set(frame, std::iter::once(view))
                .unwrap();
        probes
            .iter()
            .map(|&(x, y)| topology.locate_point(Point::new_raw_xy(x, y)).unwrap().area)
            .collect::<Vec<_>>()
    };
    let [inside, outside, boundary] = [Loc::Interior, Loc::Exterior, Loc::Boundary];
    let probes = [(-150., 78.), (150., 81.), (0., 85.), (0., 76.)];
    let intersection = OverlayOp::Intersection;
    let union = OverlayOp::Union;
    for (op, expected) in [
        (union, [inside, inside, inside, outside]),
        (intersection, [outside, outside, inside, outside]),
    ] {
        let oracle = overlay::overlay_all(
            &[a.clone(), b.clone()],
            TopologyDomain::Chart(frame),
            op,
            Strictness::Strict,
        )
        .unwrap();
        assert_eq!(locate(&oracle, &probes), expected);
        assert_eq!(
            locate(&oracle, &[(180., 79.5), (-180., 79.5), (0., 79.5)]),
            [boundary; 3]
        );
        assert_eq!(locate(&oracle, &[(180., 80.)]), [inside]);
        for (left, right, root) in [
            (a.clone(), b.clone(), parse("POINT(180 79.5)")),
            (rev_b.clone(), rev_a.clone(), parse("POINT(-180 79.5)")),
        ] {
            let shape = ready(unit(vec![left.clone(), right.clone()], op));
            assert_eq!(locate(&shape, &probes), expected);
            assert_eq!(
                locate(&shape, &[(180., 80.), (-180., 80.), (0., 80.)]),
                [boundary; 3]
            );
            let Shape::Polygon(poly) = &shape else {
                panic!("expected a cap across the signed seam");
            };
            let coords = poly.shell().unwrap().coords();
            assert_eq!(
                coords
                    .points()
                    .skip(1)
                    .filter(|p| p.x.abs() == 180. && p.y == 80.)
                    .count(),
                1
            );
            assert!(
                coords
                    .points()
                    .all(|p| p.x.fract() == 0. && p.y.fract() == 0.)
            );
            // Use an independent original point row on either seam alias.
            let selected = ready(unit(vec![root, left, right], intersection));
            let Shape::Point(p) = &selected else {
                panic!("expected the original seam root");
            };
            assert_eq!((p.x, p.y), (-180., 80.));
            let reused = ready(unit(vec![shape, selected], intersection));
            let Shape::Point(p) = reused else {
                panic!("expected seam point after re-ingress");
            };
            assert_eq!((p.x, p.y), (-180., 80.));
        }
    }
    // -180 is a literal on this longitude lattice, but +180 is not.
    assert!(matches!(
        run(vec![a.clone(), b.clone()], union, (7., 1.), (-180., 0.)),
        GridOutcome::Unresolved(_)
    ));
    // The scalar is originally interior to both caps. Its mandatory
    // image coincides with the separately retained transverse crossing.
    assert_eq!(
        ready(unit(vec![a, b, parse("POINT(-180 80)")], intersection)),
        parse("POINT(-180 80)")
    );
}

#[test]
fn chart_grid_recovers_measured_periodic_transverse_seam_contacts() {
    let frame = crate::geographic::GeographicFrame::crs84();
    let model = crate::crs::metric_model(Some("OGC:CRS84")).unwrap();
    let metric = crate::crs::GeodesicMetric::from_model(&model).unwrap();
    let access = || Ok(&metric);
    let context =
        SourceArcContext::new(crate::geometry::TopologyDomain::Chart(frame), Some(&access));
    let run = |shapes, op, budget| {
        let mut work = GridWork::new("Chart measured periodic seam recovery", budget);
        GeographicGrid {
            size: (1.0, 1.0),
            origin: (0.0, 0.0),
            context: &context,
            work: &mut work,
        }
        .aggregate(&rows(shapes, &[]), op)
    };
    let aggregate = |shapes, budget| run(shapes, OverlayOp::Intersection, budget);
    let host = |shape: &Shape, x, y| {
        let view = crate::geographic::ScalarGeographicView::try_new(frame, shape).unwrap();
        topology::ExactGeographicTopology::from_views(frame, std::iter::once(view))
            .unwrap()
            .locate_point(crate::geometry::Point::new_raw_xy(x, y))
            .unwrap()
            .area
    };
    for (reverse, m) in [(false, 10), (true, 10), (false, 20), (true, 20)] {
        // The full-turn boundaries cross in the original seam and at
        // Greenwich. Strict-order cap certification cannot own them.
        let a = parse(if reverse {
            "POLYGON ZM((-150 77 10 10,150 82 10 10,60 82 10 10,-60 77 10 10,-150 77 10 10))"
        } else {
            "POLYGON ZM((-150 77 10 10,-60 77 10 10,60 82 10 10,150 82 10 10,-150 77 10 10))"
        });
        let b = parse(&format!(
            "POLYGON ZM({})",
            if reverse {
                format!(
                    "(-135 79.5 50 {m},135 79.5 50 {m},45 79.5 50 {m},-45 79.5 50 {m},-135 79.5 50 {m})"
                )
            } else {
                format!(
                    "(-135 79.5 50 {m},-45 79.5 50 {m},45 79.5 50 {m},135 79.5 50 {m},-135 79.5 50 {m})"
                )
            }
        ));
        let (left, right) = if reverse { (b, a) } else { (a, b) };
        let mut work = GridWork::new("Chart measured periodic binary", 750_000);
        let output = ready(
            GeographicGrid {
                size: (1.0, 1.0),
                origin: (0.0, 0.0),
                context: &context,
                work: &mut work,
            }
            .binary(
                Column::Scalar((&left).into()),
                Column::Scalar((&right).into()),
                OverlayOp::Intersection,
            )
            .unwrap(),
        )
        .pop()
        .flatten()
        .unwrap();
        let Shape::Polygon(polygon) = &output else {
            panic!("the transverse intersection is a cap");
        };
        let mut seam = polygon
            .shell()
            .unwrap()
            .coords()
            .points()
            .skip(1)
            .filter(|p| p.x.abs() == 180.0);
        let p = seam.next().unwrap();
        let retained_m = (m == 10).then_some(10.0);
        assert_eq!(
            (p.x, p.y, p.z(), p.m()),
            (-180.0, 80.0, Some(30.0), retained_m)
        );
        assert!(seam.next().is_none());
        assert_eq!(
            ready(aggregate(vec![output, parse("POINT(180 80)")], 750_000).unwrap()),
            Shape::Point(p)
        );
        let real = parse(if reverse {
            "POINT Z(-180 79.5 90)"
        } else {
            "POINT Z(180 79.5 90)"
        });
        let admitted = vec![real, left.clone(), right.clone()];
        let Shape::Point(p) = ready(aggregate(admitted.clone(), 750_000).unwrap()) else {
            panic!("the real original seam point is selected");
        };
        assert_eq!(
            (p.x, p.y, p.z(), p.m()),
            (-180.0, 80.0, Some(50.0), retained_m)
        );
        for x in [-180., 180.] {
            for cap in [&left, &right] {
                use crate::geometry::relate::Loc;
                assert_eq!(host(cap, x, 79.5), Loc::Boundary);
                assert_eq!(host(cap, x, 80.), Loc::Interior);
                assert_eq!(host(cap, x, 79.), Loc::Exterior);
            }
        }
        for x in [-180, 180] {
            let detached = parse(&format!("POINT ZM({x} 80 90 10)"));
            let rows = if reverse {
                vec![detached, left.clone(), right.clone()]
            } else {
                vec![left.clone(), right.clone(), detached]
            };
            let Shape::Point(hit) = ready(aggregate(rows.clone(), 750_000).unwrap()) else {
                panic!("expected the mandatory joint station")
            };
            assert_eq!(
                (hit.x, hit.y, hit.z(), hit.m()),
                (-180., 80., Some(50.), retained_m)
            );
            let union = ready(run(rows, OverlayOp::Union, 750_000).unwrap());
            assert!(matches!(union, Shape::Polygon(_)));
            assert_eq!(host(&union, f64::from(x), 80.), relate::Loc::Boundary);
            let read =
                ready(aggregate(vec![union, parse(&format!("POINT({x} 80)"))], 750_000).unwrap());
            assert_eq!(read, Shape::Point(hit));
        }
        let above = parse("POINT ZM(-180 81 90 40)");
        assert_eq!(
            ready(aggregate(vec![left, right, above.clone()], 750_000).unwrap()),
            above
        );
        assert!(matches!(
            aggregate(admitted, 100).unwrap_err().kind(),
            crate::error::ErrorKind::Geometry(GeometryErrorKind::GeographicGridWorkLimit { .. })
        ));
    }
}

#[test]
fn chart_grid_retries_an_incidental_periodic_shared_chord() {
    use crate::geometry::relate::Loc;
    use crate::geometry::{Point, Strictness, TopologyDomain};
    let frame = crate::geographic::GeographicFrame::crs84();
    let model = crate::crs::metric_model(Some("OGC:CRS84")).unwrap();
    let metric = crate::crs::GeodesicMetric::from_model(&model).unwrap();
    let access = || Ok(&metric);
    let context = SourceArcContext::new(TopologyDomain::Chart(frame), Some(&access));
    let a = parse("POLYGON((-80 76,-2 69,10 75,100 75,170 76,-80 76))");
    let b = parse("POLYGON((-80 78,0 70,4 71.75,8 74,10 76,100 78,170 78,-80 78))");
    let run = |case, shapes, op| {
        let input = rows(shapes, &[]);
        let mut work = GridWork::new("Chart incidental periodic chord", 750_000);
        let result = GeographicGrid {
            size: (1., 1.),
            origin: (0., 0.),
            context: &context,
            work: &mut work,
        }
        .aggregate(&input, op);
        eprintln!("{case}: {} work ticks", work.spent());
        result.unwrap_or_else(|error| panic!("{case}: {error}"))
    };
    let locate = |shape: &Shape, probes: &[(f64, f64)]| {
        let view = crate::geographic::ScalarGeographicView::try_new(frame, shape).unwrap();
        let topology =
            topology::ExactGeographicTopology::from_views_as_set(frame, std::iter::once(view))
                .unwrap();
        probes
            .iter()
            .map(|&(x, y)| topology.locate_point(Point::new_raw_xy(x, y)).unwrap().area)
            .collect::<Vec<_>>()
    };
    let union = OverlayOp::Union;
    let intersection = OverlayOp::Intersection;
    // Between two true contacts A is above B. The nearest-grid anchor
    // (4,72) on B is on A's chord; A can visit a source-backed literal
    // such as (3,72) instead, leaving the whole open lens unshared.
    let probes = [(0., 70.), (8., 74.), (4., 71.875), (4., 85.)];
    for (op, expected) in [(union, Loc::Interior), (intersection, Loc::Exterior)] {
        let oracle = overlay::overlay_all(
            &[a.clone(), b.clone()],
            TopologyDomain::Chart(frame),
            op,
            Strictness::Strict,
        )
        .unwrap();
        assert_eq!(locate(&oracle, &probes), [
            Loc::Boundary,
            Loc::Boundary,
            expected,
            Loc::Interior
        ]);
        let output = ready(run("avoidable overlap", vec![a.clone(), b.clone()], op));
        let lens = if op == union {
            Loc::Boundary
        } else {
            Loc::Exterior
        };
        assert_eq!(
            locate(&output, &[(0., 70.), (8., 74.), (4., 72.), (4., 85.)]),
            [Loc::Boundary, Loc::Boundary, lens, Loc::Interior]
        );
        let reused = ready(run(
            "re-ingress",
            vec![output, parse("MULTIPOINT((4 72),(4 85))")],
            intersection,
        ));
        match (op, reused) {
            (OverlayOp::Union, Shape::MultiPoint(points)) => {
                assert_eq!(points.points().count(), 2);
            },
            (OverlayOp::Intersection, Shape::Point(p)) => assert_eq!((p.x, p.y), (4., 85.)),
            (_, other) => panic!("unexpected reused contact: {other:?}"),
        }
    }
}

#[test]
fn chart_grid_measured_periodic_retry_uses_only_its_original_carrier() {
    let frame = crate::geographic::GeographicFrame::crs84();
    let model = crate::crs::metric_model(Some("OGC:CRS84")).unwrap();
    let metric = crate::crs::GeodesicMetric::from_model(&model).unwrap();
    let access = || Ok(&metric);
    let context =
        SourceArcContext::new(crate::geometry::TopologyDomain::Chart(frame), Some(&access));
    let input = rows(
        vec![
            parse(
                "POLYGON ZM((-80 76 10 10,-2 69 10 10,10 75 10 10,100 75 10 10,170 76 10 10,-80 76 10 10))",
            ),
            parse(
                "POLYGON ZM((-80 78 50 10,0 70 50 10,4 71.75 50 10,8 74 50 10,10 76 50 10,100 78 50 10,170 78 50 10,-80 78 50 10))",
            ),
        ],
        &[],
    );
    let mut work = GridWork::new("Chart measured optional periodic visit", 750_000);
    let output = ready(
        GeographicGrid {
            size: (1., 1.),
            origin: (0., 0.),
            context: &context,
            work: &mut work,
        }
        .aggregate(&input, OverlayOp::Intersection)
        .unwrap(),
    );
    let Shape::Polygon(polygon) = output else {
        panic!("recovery must retain the original higher boundary");
    };
    let mut visits = 0;
    for p in polygon.shell().unwrap().coords().points().skip(1) {
        if p.x > 0.0 && p.x < 8.0 && p.x != 4.0 {
            // Between the original crossings only A owns this selected
            // boundary. A retry knot is a source visit, not a B contact.
            assert_eq!((p.z(), p.m()), (Some(10.0), Some(10.0)));
            visits += 1;
        }
    }
    assert!(visits > 0, "the conflicting chord needed an original visit");
}

#[test]
fn chart_grid_selects_a_certified_forced_parallel_once_for_both_rows() {
    use crate::geometry::relate::Loc;
    use crate::geometry::{Point, Strictness, TopologyDomain};
    let frame = crate::geographic::GeographicFrame::crs84();
    let model = crate::crs::metric_model(Some("OGC:CRS84")).unwrap();
    let metric = crate::crs::GeodesicMetric::from_model(&model).unwrap();
    let access = || Ok(&metric);
    let context = SourceArcContext::new(TopologyDomain::Chart(frame), Some(&access));
    let a = parse("POLYGON((0 78,90 78,170 78,-90 78,0 78))");
    let b = parse("POLYGON((15 78.25,105 78.25,175 78.25,-75 78.25,15 78.25))");
    let rev_a = parse("POLYGON((0 78,-90 78,170 78,90 78,0 78))");
    let rev_b = parse("POLYGON((15 78.25,-75 78.25,175 78.25,105 78.25,15 78.25))");
    let grid = |shapes, op, allowance| {
        let input = rows(shapes, &[]);
        let mut work = GridWork::new("Chart forced common parallel", allowance);
        GeographicGrid {
            size: (1., 1.),
            origin: (0., 0.),
            context: &context,
            work: &mut work,
        }
        .aggregate(&input, op)
    };
    let oracle = |shapes: &[Shape], op| {
        overlay::overlay_all(shapes, TopologyDomain::Chart(frame), op, Strictness::Strict).unwrap()
    };
    let locate = |shape: &Shape| {
        let view = crate::geographic::ScalarGeographicView::try_new(frame, shape).unwrap();
        let q = topology::ExactGeographicTopology::from_views_as_set(frame, std::iter::once(view))
            .unwrap();
        [
            (0., 77.),
            (15., 78.125),
            (90., 80.),
            (-180., 78.),
            (180., 78.),
        ]
        .map(|(x, y)| q.locate_point(Point::new_raw_xy(x, y)).unwrap().area)
    };
    let [inside, outside, boundary] = [Loc::Interior, Loc::Exterior, Loc::Boundary];
    let [union, intersection, difference] = [
        OverlayOp::Union,
        OverlayOp::Intersection,
        OverlayOp::Difference,
    ];
    assert_eq!(locate(&oracle(&[a.clone(), b.clone()], union)), [
        outside, inside, inside, boundary, boundary
    ]);
    assert_eq!(locate(&oracle(&[a.clone(), b.clone()], intersection)), [
        outside, outside, inside, outside, outside
    ]);
    assert_eq!(locate(&oracle(&[a.clone(), b.clone()], difference)), [
        outside, inside, outside, boundary, boundary
    ]);
    let snapped_b = parse("POLYGON((15 78,105 78,175 78,-75 78,15 78))");
    for (a, b) in [(a.clone(), b.clone()), (rev_b, rev_a)] {
        for op in [union, intersection] {
            let output = ready(grid(vec![a.clone(), b.clone()], op, 750_000).unwrap());
            assert_eq!(
                locate(&output),
                locate(&oracle(
                    &[
                        parse("POLYGON((0 78,90 78,170 78,-90 78,0 78))"),
                        snapped_b.clone()
                    ],
                    op
                ))
            );
            let Shape::Polygon(poly) = &output else {
                panic!("expected one periodic cap");
            };
            let vertices = poly
                .shell()
                .unwrap()
                .coords()
                .points()
                .skip(1)
                .map(|p| {
                    assert_eq!(p.y, 78.);
                    p.x as i32
                })
                .collect::<std::collections::BTreeSet<_>>();
            assert_eq!(
                vertices,
                [-90, -75, 0, 15, 90, 105, 170, 175].into_iter().collect()
            );
            let reuse = ready(
                grid(
                    vec![
                        output,
                        parse("MULTIPOINT((-180 78),(180 78),(15 80),(15 77))"),
                    ],
                    intersection,
                    750_000,
                )
                .unwrap(),
            );
            let Shape::MultiPoint(points) = reuse else {
                panic!("expected seam boundary and north probe");
            };
            assert_eq!(points.points().count(), 2);
        }
        for pair in [[a.clone(), b.clone()], [b, a]] {
            assert!(ready(grid(pair.into(), difference, 750_000).unwrap()).is_empty());
        }
    }
    let err = grid(vec![a, b], union, 40).unwrap_err();
    assert!(matches!(
        err.kind(),
        crate::error::ErrorKind::Geometry(
            crate::geometry::GeometryErrorKind::GeographicGridWorkLimit { .. }
        )
    ));
}

#[test]
fn chart_grid_measures_forced_parallel_seam_and_foreign_vertices() {
    let frame = crate::geographic::GeographicFrame::crs84();
    let model = crate::crs::metric_model(Some("OGC:CRS84")).unwrap();
    let metric = crate::crs::GeodesicMetric::from_model(&model).unwrap();
    let access = || Ok(&metric);
    let context =
        SourceArcContext::new(crate::geometry::TopologyDomain::Chart(frame), Some(&access));
    let run = |shapes, op, budget| {
        let mut work = GridWork::new("Chart measured forced parallel", budget);
        GeographicGrid {
            size: (1., 1.),
            origin: (0., 0.),
            context: &context,
            work: &mut work,
        }
        .aggregate(&rows(shapes, &[]), op)
    };
    let agreeing = 10.0_f64.next_up();
    for (reverse, b_m) in [
        (false, agreeing),
        (true, agreeing),
        (false, 20.0),
        (true, 20.0),
    ] {
        let a = parse(if reverse {
            "POLYGON ZM((0 78 0 10,-90 78 60 10,-180 78 20 10,90 78 90 10,0 78 0 10))"
        } else {
            "POLYGON ZM((0 78 0 10,90 78 90 10,180 78 20 10,-90 78 60 10,0 78 0 10))"
        });
        let b = parse(&format!(
            "POLYGON ZM({})",
            if reverse {
                format!(
                    "(15 78.25 100 {b_m},-75 78.25 160 {b_m},175 78.25 50 {b_m},105 78.25 190 {b_m},15 78.25 100 {b_m})"
                )
            } else {
                format!(
                    "(15 78.25 100 {b_m},105 78.25 190 {b_m},175 78.25 50 {b_m},-75 78.25 160 {b_m},15 78.25 100 {b_m})"
                )
            }
        ));
        let operands = if reverse { vec![b, a] } else { vec![a, b] };
        for op in [OverlayOp::Union, OverlayOp::Intersection] {
            let result = ready(run(operands.clone(), op, 750_000).unwrap());
            let Shape::Polygon(polygon) = &result else {
                panic!("the forced shared boundary has one selected cap");
            };
            let ports = polygon
                .shell()
                .unwrap()
                .coords()
                .points()
                .skip(1)
                .collect::<Vec<_>>();
            assert_eq!(ports.len(), 8);
            for (x, z, m) in [(-180.0, 37.5, 10.0), (15.0, 57.5, b_m), (90.0, 132.5, 10.0)] {
                let p = ports.iter().find(|p| p.x == x).unwrap();
                // A stored value wins only after all eligible source
                // measures agree. Conflict drops M for the whole cap.
                assert_eq!((p.y, p.m()), (78.0, (b_m == agreeing).then_some(m)));
                assert!((p.z().unwrap() - z).abs() < 1e-10, "{p:?}");
            }
            let p = ready(
                run(
                    vec![result.clone(), parse("POINT(180 78)")],
                    OverlayOp::Intersection,
                    750_000,
                )
                .unwrap(),
            );
            let Shape::Point(p) = p else {
                panic!("the authored seam is still on the returned boundary");
            };
            assert_eq!(
                (p.x, p.y, p.m()),
                (-180.0, 78.0, (b_m == agreeing).then_some(10.0))
            );
            assert!((p.z().unwrap() - 37.5).abs() < 1e-10);
            assert!(
                ready(
                    run(
                        vec![result, parse("POINT(15 77)")],
                        OverlayOp::Intersection,
                        750_000
                    )
                    .unwrap()
                )
                .is_empty()
            );
        }
        assert!(matches!(
            run(operands, OverlayOp::Union, 100).unwrap_err().kind(),
            crate::error::ErrorKind::Geometry(GeometryErrorKind::GeographicGridWorkLimit { .. })
        ));
    }
}

#[test]
fn chart_grid_reuses_a_bounded_lobe_with_authored_seam_ports() {
    use crate::geometry::relate::Loc;
    use crate::geometry::{Point, Strictness, TopologyDomain};
    let frame = crate::geographic::GeographicFrame::crs84();
    let model = crate::crs::metric_model(Some("OGC:CRS84")).unwrap();
    let metric = crate::crs::GeodesicMetric::from_model(&model).unwrap();
    let access = || Ok(&metric);
    let context = SourceArcContext::new(TopologyDomain::Chart(frame), Some(&access));
    let a = parse("POLYGON((0 78,90 78,180 78,-90 78,0 78))");
    let b = parse("POLYGON((0 82,45 78.25,135 78.25,180 82,-135 78.25,-45 78.25,0 82))");
    let reversed_b = parse("POLYGON((0 82,-45 78.25,-135 78.25,-180 82,135 78.25,45 78.25,0 82))");
    let grid = |shapes, op, limit| {
        let input = rows(shapes, &[]);
        let mut work = GridWork::new("Chart partially shared periodic boundaries", limit);
        GeographicGrid {
            size: (1., 1.),
            origin: (0., 0.),
            context: &context,
            work: &mut work,
        }
        .aggregate(&input, op)
    };
    let oracle = |shapes: &[Shape], op| {
        overlay::overlay_all(shapes, TopologyDomain::Chart(frame), op, Strictness::Strict).unwrap()
    };
    let locate = |shape: &Shape, probes: &[(f64, f64)]| {
        let view = crate::geographic::ScalarGeographicView::try_new(frame, shape).unwrap();
        let q = topology::ExactGeographicTopology::from_views_as_set(frame, std::iter::once(view))
            .unwrap();
        probes
            .iter()
            .map(|&(x, y)| q.locate_point(Point::new_raw_xy(x, y)).unwrap().area)
            .collect::<Vec<_>>()
    };
    let [inside, outside, boundary] = [Loc::Interior, Loc::Exterior, Loc::Boundary];
    let i = OverlayOp::Intersection;
    let d = OverlayOp::Difference;
    let probes = [
        (0., 80.),
        (180., 80.),
        (90., 78.125),
        (-90., 78.125),
        (90., 78.),
        (45., 78.),
        (0., 85.),
    ];
    assert_eq!(locate(&oracle(&[a.clone(), b.clone()], d), &probes), [
        inside, inside, inside, inside, boundary, boundary, outside
    ]);
    for upper in [b.clone(), reversed_b] {
        let output = ready(grid(vec![a.clone(), upper], d, 750_000).unwrap());
        assert_eq!(locate(&output, &probes), [
            inside, inside, outside, outside, outside, boundary, outside
        ]);
        let Shape::MultiPolygon(parts) = &output else {
            panic!("expected two surviving band components: {output:?}");
        };
        assert_eq!(parts.iter().count(), 2);
        let selected = ready(
            grid(
                vec![
                    output.clone(),
                    parse("MULTIPOINT((0 80),(180 80),(90 78),(-90 78))"),
                ],
                i,
                750_000,
            )
            .unwrap(),
        );
        let Shape::MultiPoint(points) = selected else {
            panic!("expected both surviving lobes");
        };
        let sites = points.points().map(|p| (p.x, p.y)).collect::<Vec<_>>();
        assert_eq!(sites.len(), 2);
        assert!(sites.contains(&(0., 80.)));
        assert!(sites.iter().any(|&(x, y)| x.abs() == 180. && y == 80.));
        for alias in ["180", "-180"] {
            let boundary = parse(&format!(
                "MULTIPOINT(({alias} 82),({alias} 78),({alias} 83))"
            ));
            let selected = ready(grid(vec![output.clone(), boundary], i, 750_000).unwrap());
            let Shape::MultiPoint(points) = selected else {
                panic!("expected both authored seam endpoints")
            };
            let mut ys = points
                .points()
                .map(|p| {
                    assert_eq!(p.x.abs(), 180.);
                    p.y
                })
                .collect::<Vec<_>>();
            ys.sort_unstable_by(f64::total_cmp);
            assert_eq!(ys, [78., 82.]);
            let near = parse(&format!("POINT({alias} 82.25)"));
            assert_eq!(locate(&output, &[(alias.parse().unwrap(), 82.25)]), [
                outside
            ]);
            assert!(matches!(
                grid(vec![output.clone(), near], i, 750_000).unwrap(),
                GridOutcome::Unresolved(_)
            ));
        }
    }
    let refused = grid(vec![a, b], d, 40).unwrap_err();
    assert!(matches!(
        refused.kind(),
        crate::error::ErrorKind::Geometry(
            crate::geometry::GeometryErrorKind::GeographicGridWorkLimit { .. }
        )
    ));
}

#[test]
fn chart_grid_keeps_both_bands_beyond_mandatory_partial_parallels() {
    use crate::geometry::relate::Loc;
    use crate::geometry::{Point, Strictness, TopologyDomain};
    let frame = crate::geographic::GeographicFrame::crs84();
    let model = crate::crs::metric_model(Some("OGC:CRS84")).unwrap();
    let metric = crate::crs::GeodesicMetric::from_model(&model).unwrap();
    let access = || Ok(&metric);
    let context = SourceArcContext::new(TopologyDomain::Chart(frame), Some(&access));
    let a = parse("POLYGON((-160 78,-70 78,20 78,110 78,-160 78))");
    let b = parse("POLYGON((-135 78.25,-90 82,-45 78.25,45 78.25,90 82,135 78.25,-135 78.25))");
    let reversed_b =
        parse("POLYGON((-135 78.25,135 78.25,90 82,45 78.25,-45 78.25,-90 82,-135 78.25))");
    let grid = |shapes, op, limit| {
        let input = rows(shapes, &[]);
        let mut work = GridWork::new("Chart partially shared periodic boundaries", limit);
        GeographicGrid {
            size: (1., 1.),
            origin: (0., 0.),
            context: &context,
            work: &mut work,
        }
        .aggregate(&input, op)
    };
    let oracle = |shapes: &[Shape], op| {
        overlay::overlay_all(shapes, TopologyDomain::Chart(frame), op, Strictness::Strict).unwrap()
    };
    let locate = |shape: &Shape, probes: &[(f64, f64)]| {
        let view = crate::geographic::ScalarGeographicView::try_new(frame, shape).unwrap();
        let q = topology::ExactGeographicTopology::from_views_as_set(frame, std::iter::once(view))
            .unwrap();
        probes
            .iter()
            .map(|&(x, y)| q.locate_point(Point::new_raw_xy(x, y)).unwrap().area)
            .collect::<Vec<_>>()
    };
    let [inside, outside, boundary] = [Loc::Interior, Loc::Exterior, Loc::Boundary];
    let [u, i, d] = [
        OverlayOp::Union,
        OverlayOp::Intersection,
        OverlayOp::Difference,
    ];
    let probes = [
        (-90., 80.),
        (90., 80.),
        (0., 78.125),
        (180., 78.125),
        (180., 78.),
        (45., 78.),
        (0., 85.),
    ];
    let expected = [
        (
            u,
            [inside, inside, inside, inside, boundary, boundary, inside],
            [inside, inside, inside, inside, boundary, boundary, inside],
        ),
        (
            i,
            [outside, outside, outside, outside, outside, outside, inside],
            [outside, outside, inside, inside, boundary, boundary, inside],
        ),
        (
            d,
            [inside, inside, inside, inside, boundary, boundary, outside],
            [inside, inside, outside, outside, outside, boundary, outside],
        ),
    ];
    let snapped = parse("POLYGON((-135 78,-90 82,-45 78,45 78,90 82,135 78,-135 78))");
    // Observe the reconstructed operands directly. Ordinary aggregate
    // publication on this seam-sharing arrangement can fill the two
    // recesses; it is not the oracle for the precision selection.
    assert_eq!(locate(&a, &probes), [
        inside, inside, inside, inside, boundary, boundary, inside
    ]);
    assert_eq!(locate(&snapped, &probes), [
        outside, outside, inside, inside, boundary, boundary, inside
    ]);
    for (op, original, drawn) in expected {
        assert_eq!(
            locate(&oracle(&[a.clone(), b.clone()], op), &probes),
            original
        );
        for (reverse, upper) in [(false, b.clone()), (true, reversed_b.clone())] {
            let pair = if op != d && reverse {
                vec![upper, a.clone()]
            } else {
                vec![a.clone(), upper]
            };
            let output = ready(grid(pair, op, 750_000).unwrap());
            assert_eq!(locate(&output, &probes), drawn);
            if op == d {
                let Shape::MultiPolygon(parts) = &output else {
                    panic!("expected two surviving band components: {output:?}");
                };
                assert_eq!(parts.iter().count(), 2);
                let selected = ready(
                    grid(
                        vec![
                            output,
                            parse("MULTIPOINT((-90 80),(90 80),(0 78),(-170 78))"),
                        ],
                        i,
                        750_000,
                    )
                    .unwrap(),
                );
                let Shape::MultiPoint(points) = selected else {
                    panic!("expected both surviving lobes");
                };
                let sites = points.points().map(|p| (p.x, p.y)).collect::<Vec<_>>();
                assert_eq!(sites.len(), 2);
                assert!(sites.contains(&(-90., 80.)));
                assert!(sites.contains(&(90., 80.)));
            }
        }
    }
    assert!(ready(grid(vec![b.clone(), a.clone()], d, 750_000).unwrap()).is_empty());
    let refused = grid(vec![a, b], u, 40).unwrap_err();
    assert!(matches!(
        refused.kind(),
        crate::error::ErrorKind::Geometry(
            crate::geometry::GeometryErrorKind::GeographicGridWorkLimit { .. }
        )
    ));
}

#[test]
fn chart_grid_reuses_a_measured_periodic_row_with_four_exterior_tails() {
    use crate::geometry::Component;
    let frame = crate::geographic::GeographicFrame::crs84();
    let model = crate::crs::metric_model(Some("OGC:CRS84")).unwrap();
    let metric = crate::crs::GeodesicMetric::from_model(&model).unwrap();
    let access = || Ok(&metric);
    let context =
        SourceArcContext::new(crate::geometry::TopologyDomain::Chart(frame), Some(&access));
    let run = |shapes, op, budget| {
        let mut work = GridWork::new("Chart periodic mixed row", budget);
        GeographicGrid {
            size: (1., 1.),
            origin: (0., 0.),
            context: &context,
            work: &mut work,
        }
        .aggregate(&rows(shapes, &[]), op)
    };
    let outer =
        parse("POLYGON ZM((0 70 10 100,90 75 10 100,180 80 10 100,-90 75 10 100,0 70 10 100))");
    let inner =
        parse("POLYGON ZM((0 81 50 100,90 86 50 100,180 84 50 100,-90 86 50 100,0 81 50 100))");
    let belt = ready(run(vec![outer, inner], OverlayOp::Difference, 500_000).unwrap());
    let meridians =
        parse("MULTILINESTRING ZM((36 68 30 100,36 88 30 100),(-36 88 70 100,-36 68 70 100))");
    let selected = ready(run(vec![belt.clone(), meridians], OverlayOp::Union, 500_000).unwrap());
    let Shape::GeometryCollection(parts) = &selected else {
        panic!("expect the belt and separately exposed line tails");
    };
    assert_eq!(parts.iter().count(), 5);
    let probes = parse("MULTIPOINT((36 68),(-36 88),(0 77),(0 68))");
    let hits = |shape: &Shape| {
        let mut points = Vec::new();
        shape
            .try_for_each_component::<()>(&mut |member| {
                let Component::Point(p) = member else {
                    panic!("probe selection must be puntal");
                };
                points.push((p.x, p.y, p.z(), p.m()));
                Ok(())
            })
            .unwrap();
        points.sort_unstable_by(|a, b| a.0.total_cmp(&b.0));
        points
    };
    let expected = [
        (-36., 88., Some(70.), Some(100.)),
        (0., 77., None, None),
        (36., 68., Some(30.), Some(100.)),
    ];
    for swap in [false, true] {
        let (left, right) = if swap {
            (&probes, &selected)
        } else {
            (&selected, &probes)
        };
        assert_eq!(
            hits(&ready(
                run(
                    vec![left.clone(), right.clone()],
                    OverlayOp::Intersection,
                    500_000
                )
                .unwrap()
            )),
            expected
        );
        let mut work = GridWork::new("Chart periodic scalar readback", 500_000);
        let binary = ready(
            GeographicGrid {
                size: (1., 1.),
                origin: (0., 0.),
                context: &context,
                work: &mut work,
            }
            .binary(
                Column::Scalar(left.into()),
                Column::Scalar(right.into()),
                OverlayOp::Intersection,
            )
            .unwrap(),
        );
        assert_eq!(hits(binary[0].as_ref().unwrap()), expected);
    }
    let mut separated = parts.iter().cloned().collect::<Vec<_>>();
    separated.push(probes.clone());
    assert!(ready(run(separated, OverlayOp::Intersection, 500_000).unwrap()).is_empty());
    assert!(matches!(
        run(vec![selected, probes], OverlayOp::Intersection, 100)
            .unwrap_err()
            .kind(),
        crate::error::ErrorKind::Geometry(GeometryErrorKind::GeographicGridWorkLimit { .. })
    ));
    // The independent tail must remain detached even when its image
    // reaches the fixed lower chord. The original interval visits
    // (9,71); the backed chord through that site passes above (36,72).
    let near = parse("LINESTRING ZM(36 68 30 100,36 71.75 30 100)");
    let image = parse("LINESTRING ZM(36 68 30 100,36 72 30 100)");
    let backed = parse(
        "POLYGON ZM((0 70 10 100,9 71 10 100,90 75 10 100,180 80 10 100,-90 75 10 100,0 70 10 100),(0 81 50 100,-90 86 50 100,-180 84 50 100,90 86 50 100,0 81 50 100))",
    );
    let ordinary = |a, b, op| {
        overlay_all_with_metric(
            &[a, b],
            crate::geometry::TopologyDomain::Chart(frame),
            op,
            crate::geometry::Strictness::Lenient,
            &access,
        )
        .unwrap()
    };
    let intersection = OverlayOp::Intersection;
    let union = OverlayOp::Union;
    assert!(ordinary(belt.clone(), near.clone(), intersection).is_empty());
    assert!(ordinary(backed.clone(), image.clone(), intersection).is_empty());
    assert!(
        ready(run(vec![belt.clone(), near.clone()], intersection, 500_000).unwrap()).is_empty()
    );
    let result = ready(run(vec![belt, near], union, 500_000).unwrap());
    let Shape::GeometryCollection(parts) = &result else {
        panic!("belt and independent tail");
    };
    assert_eq!(parts.len(), 2);
    let area = parts
        .iter()
        .find(|p| matches!(p, Shape::Polygon(_)))
        .unwrap();
    let line = parts
        .iter()
        .find(|p| matches!(p, Shape::LineString(_)))
        .unwrap();
    assert!(ordinary(area.clone(), line.clone(), intersection).is_empty());
    assert!(
        ordinary(
            result.clone(),
            ordinary(backed, image, union),
            OverlayOp::SymmetricDifference
        )
        .is_empty()
    );
    assert_eq!(
        ordinary(line.clone(), parse("POINT(36 72)"), intersection),
        parse("POINT ZM(36 72 30 100)")
    );
    assert_eq!(
        ordinary(line.clone(), parse("POINT(36 68)"), intersection),
        parse("POINT ZM(36 68 30 100)")
    );
}

#[test]
fn chart_grid_selects_both_meridians_without_collapsing_the_belt() {
    use crate::geometry::{ChartMetric as _, Point};

    let frame = crate::geographic::GeographicFrame::crs84();
    let model = crate::crs::metric_model(Some("OGC:CRS84")).unwrap();
    let metric = crate::crs::GeodesicMetric::from_model(&model).unwrap();
    let access = || Ok(&metric);
    let context =
        SourceArcContext::new(crate::geometry::TopologyDomain::Chart(frame), Some(&access));
    let run = |shapes, op, budget| {
        let input = rows(shapes, &[]);
        let mut work = GridWork::new("Chart periodic dual occupancy", budget);
        GeographicGrid {
            size: (1.0, 1.0),
            origin: (0.0, 0.0),
            context: &context,
            work: &mut work,
        }
        .aggregate(&input, op)
    };
    let choose = |shapes, op| ready(run(shapes, op, 500_000).unwrap());
    let belt = choose(
        vec![
            parse("POLYGON((0 70,90 75,180 80,-90 75,0 70))"),
            parse("POLYGON((0 81,90 86,180 84,-90 86,0 81))"),
        ],
        OverlayOp::Difference,
    );
    let lines = parse("MULTILINESTRING((36 68,36 88),(-36 88,-36 68))");
    let span = |seq: &crate::geometry::LineSeq| {
        let mut points = seq.points();
        let a = points.next().unwrap();
        let b = points.next().unwrap();
        assert!(points.next().is_none());
        assert_eq!(a.x, b.x);
        (a.x, a.y.min(b.y), a.y.max(b.y))
    };
    let middle = choose(vec![belt.clone(), lines.clone()], OverlayOp::Intersection);
    let Shape::MultiLineString(seqs) = &middle else {
        panic!("expected both middle intervals: {middle:?}");
    };
    let mut spans = seqs.iter().map(span).collect::<Vec<_>>();
    spans.sort_unstable_by(|a, b| a.0.total_cmp(&b.0));
    assert_eq!(spans, [(-36.0, 72.0, 83.0), (36.0, 72.0, 83.0)]);
    let combined = choose(vec![lines.clone(), belt], OverlayOp::Union);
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
    let belt = area.expect("one reusable belt");
    let probes = parse("MULTIPOINT((0 77),(180 82),(0 68),(180 86))");
    let two_sectors = |shape: Shape| {
        let Shape::MultiPoint(points) = shape else {
            panic!("both sector probes must survive: {shape:?}");
        };
        let mut ys = points.points().map(|p| p.y).collect::<Vec<_>>();
        ys.sort_unstable_by(f64::total_cmp);
        assert_eq!(ys, [77.0, 82.0]);
    };
    two_sectors(choose(
        vec![belt.clone(), probes.clone()],
        OverlayOp::Intersection,
    ));
    // Including probes alongside the lines tests isolated hosts
    // without requiring line membership at the probes.
    let with_lines = choose(vec![belt.clone(), lines.clone(), probes], OverlayOp::Union);
    let view = crate::geographic::ScalarGeographicView::try_new(frame, &with_lines).unwrap();
    let topology =
        topology::ExactGeographicTopology::from_views(frame, std::iter::once(view)).unwrap();
    for (x, y) in [(0.0, 77.0), (180.0, 82.0)] {
        assert_eq!(
            topology
                .locate_point(crate::geometry::Point::new_raw_xy(x, y))
                .unwrap()
                .area,
            relate::Loc::Interior
        );
    }
    let overlap = parse(
        "MULTILINESTRING ZM((36 68 10 100,36 88 30 100),(36.25 68 110 100,36.25 88 150 100))",
    );
    let ordinary = |parts: &[Shape]| {
        overlay_all_with_metric(
            parts,
            crate::geometry::TopologyDomain::Chart(frame),
            OverlayOp::Intersection,
            crate::geometry::Strictness::Strict,
            &access,
        )
        .unwrap()
    };
    let source_middle = ordinary(&[belt.clone(), overlap.clone()]);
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
            let fraction = metric.chart_edge_interval_length(&edge, 0., t).unwrap()
                / metric.chart_edge_interval_length(&edge, 0., 1.).unwrap();
            assert!((p.z().unwrap() - (base + rise * fraction)).abs() < 1e-9);
            assert_eq!(p.m(), Some(100.));
        }
    }
    let snapped = parse("LINESTRING(36 68,36 88)");
    let candidate = ordinary(&[belt.clone(), snapped]);
    let Shape::LineString(seq) = candidate else {
        panic!("expected one drawn interval")
    };
    assert_eq!(span(&seq), (36., 72., 83.));
    for (lat, snapped_lat) in [(72., 72.), (83., 83.)] {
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
        for input in [vec![belt.clone(), overlap.clone()], vec![
            overlap.reverse().unwrap(),
            belt.reverse().unwrap(),
        ]] {
            let actual = ready(run(input, OverlayOp::Intersection, 500_000).unwrap());
            let Shape::LineString(line) = &actual else {
                panic!("expected shared clipped interval: {actual:?}")
            };
            assert_eq!(span(line), (36., 72., 83.));
            let mark = ordinary(&[actual, parse(&format!("POINT(36 {snapped_lat})"))]);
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
    let pair = parse("MULTILINESTRING((36 68,36 88),(36.25 88,36.25 68))");
    let expected_tails = [(36., 68., 72.), (36., 83., 88.)];
    for reversed in [false, true] {
        let (area, wires) = if reversed {
            (belt.reverse().unwrap(), pair.reverse().unwrap())
        } else {
            (belt.clone(), pair.clone())
        };
        let difference = choose(vec![wires.clone(), area.clone()], OverlayOp::Difference);
        let Shape::MultiLineString(tails) = &difference else {
            panic!("expected exterior tails: {difference:?}")
        };
        let mut ends = tails.iter().map(span).collect::<Vec<_>>();
        ends.sort_unstable_by(|a, b| a.1.total_cmp(&b.1));
        assert_eq!(ends, expected_tails);
        let union = choose(
            if reversed {
                vec![wires, area]
            } else {
                vec![area, wires]
            },
            OverlayOp::Union,
        );
        assert_eq!(
            ordinary(&[union, parse("POINT(36 68)")]),
            parse("POINT(36 68)")
        );
    }
    let separated = choose(
        vec![
            belt.clone(),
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
    assert!(matches!(
        run(vec![belt, lines], OverlayOp::Intersection, 40)
            .unwrap_err()
            .kind(),
        crate::error::ErrorKind::Geometry(
            crate::geometry::GeometryErrorKind::GeographicGridWorkLimit { .. }
        )
    ));
}

#[test]
fn chart_grid_reuses_a_measured_full_turn_cap_and_crossing_meridian() {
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
    let context =
        SourceArcContext::new(crate::geometry::TopologyDomain::Chart(frame), Some(&access));
    let run = |shapes, op, limit| {
        let mut work = GridWork::new("measured periodic cap meridian", limit);
        GeographicGrid {
            size: (1., 1.),
            origin: (0., 0.),
            context: &context,
            work: &mut work,
        }
        .aggregate(&rows(shapes, &[]), op)
    };
    let choose = |shapes, op| ready(run(shapes, op, 600_000).unwrap());
    for reverse in [false, true] {
        let cap = parse(if reverse {
            "POLYGON ZM((0 70.25 10 100,-100 75.25 10 100,190 80.25 10 100,100 75.25 10 100,0 70.25 10 100))"
        } else {
            "POLYGON ZM((0 70.25 10 100,100 75.25 10 100,190 80.25 10 100,-100 75.25 10 100,0 70.25 10 100))"
        });
        let line = parse(if reverse {
            "LINESTRING ZM(40 90 88 100,40 68 0 100)"
        } else {
            "LINESTRING ZM(40 68 0 100,40 90 88 100)"
        });
        let rows = if reverse {
            vec![line, cap]
        } else {
            vec![cap, line]
        };
        let selected = choose(rows.clone(), OverlayOp::Intersection);
        let measure = |shape: &Shape, ys: [f64; 2], zs: [f64; 2]| {
            let Shape::LineString(line) = shape else {
                panic!("expected one meridian interval: {shape:?}")
            };
            let mut points = line.points().collect::<Vec<_>>();
            points.sort_unstable_by(|a, b| a.y.total_cmp(&b.y));
            assert_eq!(points.len(), 2);
            for ((p, y), z) in points.into_iter().zip(ys).zip(zs) {
                assert_eq!((p.x, p.y, p.m()), (40., y, Some(100.)));
                assert!((p.z().unwrap() - z).abs() < 1e-9, "{p:?}");
            }
        };
        // The original crossing is y=72.25 on both carriers. The
        // line contributes Z=17 and the cap contributes Z=10.
        measure(&selected, [72., 90.], [13.5, 88.]);
        let Shape::GeometryCollection(parts) = choose(rows.clone(), OverlayOp::Union) else {
            panic!("expected cap and one exterior tail")
        };
        let tail = parts
            .iter()
            .find(|p| matches!(p, Shape::LineString(_)))
            .unwrap();
        measure(tail, [68., 72.], [0., 13.5]);
        let shell = parts
            .iter()
            .find(|p| matches!(p, Shape::Polygon(_)))
            .unwrap();
        measure(
            &choose(vec![shell.clone(), selected], OverlayOp::Intersection),
            [72., 90.],
            [13.5, 88.],
        );
        assert_eq!(
            choose(
                vec![shell.clone(), parse("POINT(40 90)")],
                OverlayOp::Intersection
            ),
            parse("POINT(40 90)")
        );
        assert!(
            choose(
                vec![shell.clone(), parse("POINT(40 68)")],
                OverlayOp::Intersection
            )
            .is_empty()
        );
        assert!(matches!(
            run(rows, OverlayOp::Intersection, 40).unwrap_err().kind(),
            crate::error::ErrorKind::Geometry(GeometryErrorKind::GeographicGridWorkLimit { .. })
        ));
    }
    // Returning along the longitude band rather than taking the seam
    // lap is an ordinary bounded shell, not a north-cap occupation.
    let alias = parse("POLYGON((0 70,100 75,190 80,100 79,0 70))");
    assert!(choose(vec![alias, parse("POINT(40 90)")], OverlayOp::Intersection).is_empty());
}

#[test]
fn chart_grid_preserves_strictly_detached_periodic_meridians() {
    use crate::geometry::relate::Loc;

    let frame = crate::geographic::GeographicFrame::crs84();
    let model = crate::crs::metric_model(Some("OGC:CRS84")).unwrap();
    let metric = crate::crs::GeodesicMetric::from_model(&model).unwrap();
    let access = || Ok(&metric);
    let context =
        SourceArcContext::new(crate::geometry::TopologyDomain::Chart(frame), Some(&access));
    let run = |parts, op| {
        let mut work = GridWork::new("detached periodic meridian", 500_000);
        GeographicGrid {
            size: (1., 1.),
            origin: (0., 0.),
            context: &context,
            work: &mut work,
        }
        .aggregate(&rows(parts, &[]), op)
        .unwrap()
    };
    let locate = |shape: &Shape, x, y| {
        let view = crate::geographic::ScalarGeographicView::try_new(frame, shape).unwrap();
        let chart =
            topology::ExactGeographicTopology::from_views_as_set(frame, std::iter::once(view))
                .unwrap();
        chart
            .locate_point(crate::geometry::Point::new_raw_xy(x, y))
            .unwrap()
            .area
    };
    let measure = |shape: &Shape, lo, hi| {
        let Shape::LineString(line) = shape else {
            panic!("one wholly retained meridian: {shape:?}")
        };
        let mut records = line
            .points()
            .map(|p| (p.x, p.y, p.z(), p.m()))
            .collect::<Vec<_>>();
        records.sort_unstable_by(|a, b| a.1.total_cmp(&b.1));
        assert_eq!(records, [
            (36., lo, Some(10.), Some(100.)),
            (36., hi, Some(40.), Some(100.))
        ]);
    };
    for reverse in [false, true] {
        let cap = parse(if reverse {
            "POLYGON ZM((0 70 500 700,-90 75 500 700,-180 80 500 700,90 75 500 700,0 70 500 700))"
        } else {
            "POLYGON ZM((0 70 500 700,90 75 500 700,180 80 500 700,-90 75 500 700,0 70 500 700))"
        });
        let outside = parse(if reverse {
            "LINESTRING ZM(36.25 68.25 40 100,36.25 65.25 10 100)"
        } else {
            "LINESTRING ZM(36.25 65.25 10 100,36.25 68.25 40 100)"
        });
        let operand_rows = |a: Shape, b: Shape| if reverse { vec![b, a] } else { vec![a, b] };
        assert_eq!(locate(&cap, 36.25, 68.25), Loc::Exterior);
        let pair = operand_rows(cap.clone(), outside);
        assert!(ready(run(pair.clone(), OverlayOp::Intersection)).is_empty());
        let union = ready(run(pair, OverlayOp::Union));
        let Shape::GeometryCollection(parts) = &union else {
            panic!("cap and detached line must both survive")
        };
        let line = parts
            .iter()
            .find(|s| matches!(s, Shape::LineString(_)))
            .unwrap();
        measure(line, 65., 68.);
        assert_eq!(locate(&union, 36., 68.), Loc::Exterior);
        let reused = ready(run(
            operand_rows(union, parse("POINT(36 65)")),
            OverlayOp::Intersection,
        ));
        assert_eq!(reused, parse("POINT ZM(36 65 10 100)"));

        let upper = parse(
            "POLYGON ZM((0 81 500 700,90 86 500 700,180 84 500 700,-90 82 500 700,0 81 500 700))",
        );
        let belt = ready(run(vec![cap.clone(), upper], OverlayOp::Difference));
        let inside = parse(if reverse {
            "LINESTRING ZM(36.25 79.25 40 100,36.25 76.25 10 100)"
        } else {
            "LINESTRING ZM(36.25 76.25 10 100,36.25 79.25 40 100)"
        });
        assert_eq!(locate(&belt, 36.25, 76.25), Loc::Interior);
        let pair = operand_rows(belt, inside);
        let selected = ready(run(pair.clone(), OverlayOp::Intersection));
        measure(&selected, 76., 79.);
        let union = ready(run(pair, OverlayOp::Union));
        assert!(matches!(union, Shape::Polygon(_)));
        let reused = ready(run(operand_rows(union, selected), OverlayOp::Intersection));
        measure(&reused, 76., 79.);

        let near = parse("LINESTRING ZM(36.25 65.25 10 100,36.25 71.75 40 100)");
        assert_eq!(locate(&cap, 36.25, 71.75), Loc::Exterior);
        let image = parse("LINESTRING ZM(36 65 10 100,36 72 40 100)");
        let backed = parse(
            "POLYGON ZM((0 70 500 700,9 71 500 700,90 75 500 700,180 80 500 700,-90 75 500 700,0 70 500 700))",
        );
        let ordinary = |a, b, op| {
            overlay_all_with_metric(
                &[a, b],
                crate::geometry::TopologyDomain::Chart(frame),
                op,
                crate::geometry::Strictness::Lenient,
                &access,
            )
            .unwrap()
        };
        let intersection = OverlayOp::Intersection;
        let union = OverlayOp::Union;
        assert!(ordinary(cap.clone(), near.clone(), intersection).is_empty());
        assert!(ordinary(backed.clone(), image.clone(), intersection).is_empty());
        let operands = operand_rows(cap, near);
        assert!(ready(run(operands.clone(), intersection)).is_empty());
        let result = ready(run(operands, union));
        let Shape::GeometryCollection(parts) = &result else {
            panic!("cap and detached meridian");
        };
        assert_eq!(parts.len(), 2);
        let area = parts
            .iter()
            .find(|p| matches!(p, Shape::Polygon(_)))
            .unwrap();
        let line = parts
            .iter()
            .find(|p| matches!(p, Shape::LineString(_)))
            .unwrap();
        assert!(ordinary(area.clone(), line.clone(), intersection).is_empty());
        assert!(
            ordinary(
                result.clone(),
                ordinary(backed, image, union),
                OverlayOp::SymmetricDifference
            )
            .is_empty()
        );
        measure(line, 65., 72.);
    }
}

#[test]
fn chart_grid_contracts_a_confined_link_of_a_surviving_mixed_ring() {
    let frame = crate::geographic::GeographicFrame::crs84();
    let model = crate::crs::metric_model(Some("OGC:CRS84")).unwrap();
    let metric = crate::crs::GeodesicMetric::from_model(&model).unwrap();
    let access = || Ok(&metric);
    let context =
        SourceArcContext::new(crate::geometry::TopologyDomain::Chart(frame), Some(&access));
    let run = |parts, op| {
        let mut work = GridWork::new("Chart confined ring link", 500_000);
        GeographicGrid {
            size: (1., 1.),
            origin: (0., 0.),
            context: &context,
            work: &mut work,
        }
        .aggregate(&rows(parts, &[]), op)
        .unwrap()
    };
    for reverse in [false, true] {
        let cap = parse(if reverse {
            "POLYGON ZM((0 74 10 100,-90 74 10 100,-180 74 10 100,90 74 10 100,0 74 10 100))"
        } else {
            "POLYGON ZM((0 74 10 100,90 74 10 100,180 74 10 100,-90 74 10 100,0 74 10 100))"
        });
        let bounded = parse(if reverse {
            "POLYGON ZM((31 72 20 100,31.0625 72.25 60 100,32 76 40 100,37 76 40 100,37 72 40 100,31 72 20 100))"
        } else {
            "POLYGON ZM((31 72 20 100,37 72 40 100,37 76 40 100,32 76 40 100,31.0625 72.25 60 100,31 72 20 100))"
        });
        let rows = if reverse {
            vec![bounded.clone(), cap.clone()]
        } else {
            vec![cap.clone(), bounded.clone()]
        };
        let clip = ready(run(rows.clone(), OverlayOp::Intersection));
        let Shape::Polygon(clip) = clip else {
            panic!("the occupied box must survive")
        };
        let mut corners = clip
            .shell()
            .unwrap()
            .coords()
            .points()
            .skip(1)
            .map(|p| (p.x, p.y))
            .collect::<Vec<_>>();
        corners.sort_unstable_by(|a, b| a.0.total_cmp(&b.0).then(a.1.total_cmp(&b.1)));
        assert_eq!(corners, [(32., 74.), (32., 76.), (37., 74.), (37., 76.)]);
        let union = ready(run(rows.clone(), OverlayOp::Union));
        let at = ready(run(
            vec![union, parse("POINT(31 72)")],
            OverlayOp::Intersection,
        ));
        // The vanished support is not an additional edge, but both
        // distinct authored endpoint records are eligible here.
        assert_eq!(at, parse("POINT ZM(31 72 40 100)"));
        let mark = parse("POINT ZM(34 75 200 300)");
        let mut hosted = rows;
        hosted.push(mark.clone());
        assert_eq!(ready(run(hosted, OverlayOp::Intersection)), mark);
        let exterior = parse("POINT ZM(31.625 73.875 999 300)");
        let Shape::Point(hit) = ready(run(vec![bounded, cap, exterior], OverlayOp::Intersection))
        else {
            panic!("the surviving cap and box already have a mandatory contact")
        };
        assert_eq!((hit.x, hit.y, hit.m()), (32., 74., None));
    }
}

#[test]
fn chart_grid_contracts_a_confined_station_block_of_a_surviving_mixed_ring() {
    let frame = crate::geographic::GeographicFrame::crs84();
    let model = crate::crs::metric_model(Some("OGC:CRS84")).unwrap();
    let metric = crate::crs::GeodesicMetric::from_model(&model).unwrap();
    let access = || Ok(&metric);
    let context =
        SourceArcContext::new(crate::geometry::TopologyDomain::Chart(frame), Some(&access));
    let run = |parts, op| {
        let mut work = GridWork::new("Chart confined ring path", 500_000);
        GeographicGrid {
            size: (1., 1.),
            origin: (0., 0.),
            context: &context,
            work: &mut work,
        }
        .aggregate(&rows(parts, &[]), op)
        .unwrap()
    };
    for reverse in [false, true] {
        let cap = parse(if reverse {
            "POLYGON ZM((0 74 10 100,-90 74 10 100,-180 74 10 100,90 74 10 100,0 74 10 100))"
        } else {
            "POLYGON ZM((0 74 10 100,90 74 10 100,180 74 10 100,-90 74 10 100,0 74 10 100))"
        });
        let bounded = parse(if reverse {
            "POLYGON ZM((31.03125 72.125 100 100,31.0625 72.25 60 100,32 76 40 100,37 76 40 100,37 72 40 100,31 72 20 100,31.03125 72.125 100 100))"
        } else {
            "POLYGON ZM((31.03125 72.125 100 100,31 72 20 100,37 72 40 100,37 76 40 100,32 76 40 100,31.0625 72.25 60 100,31.03125 72.125 100 100))"
        });
        let rows = if reverse {
            vec![bounded.clone(), cap.clone()]
        } else {
            vec![cap.clone(), bounded.clone()]
        };
        let clip = ready(run(rows.clone(), OverlayOp::Intersection));
        let Shape::Polygon(clip) = clip else {
            panic!("the occupied box must survive")
        };
        let mut corners = clip
            .shell()
            .unwrap()
            .coords()
            .points()
            .skip(1)
            .map(|p| (p.x, p.y))
            .collect::<Vec<_>>();
        corners.sort_unstable_by(|a, b| a.0.total_cmp(&b.0).then(a.1.total_cmp(&b.1)));
        assert_eq!(corners, [(32., 74.), (32., 76.), (37., 74.), (37., 76.)]);
        let union = ready(run(rows.clone(), OverlayOp::Union));
        // The authored path crosses the ring's storage closure at Z100.
        // Closure repeats that record; the three vertices contribute once
        // each, including the vertex without any surviving edge.
        let at = ready(run(
            vec![union, parse("POINT(31 72)")],
            OverlayOp::Intersection,
        ));
        assert_eq!(at, parse("POINT ZM(31 72 60 100)"));
        let mark = parse("POINT ZM(34 75 200 300)");
        let mut hosted = rows.clone();
        hosted.push(mark.clone());
        assert_eq!(ready(run(hosted, OverlayOp::Intersection)), mark);

        let ordinary = |parts: &[Shape], op| {
            overlay_all_with_metric(
                parts,
                crate::geometry::TopologyDomain::Chart(frame),
                op,
                crate::geometry::Strictness::Strict,
                &access,
            )
            .unwrap()
        };
        let point = parse("POINT ZM(31.25 72.25 400 100)");
        let i = OverlayOp::Intersection;
        assert!(ordinary(&[cap.clone(), point.clone()], i).is_empty());
        assert_eq!(ordinary(&[bounded.clone(), point.clone()], i), point);
        let mut foreign = rows.clone();
        foreign.push(point);
        let result = ready(run(foreign.clone(), OverlayOp::Union));
        assert!(ready(run(foreign, i)).is_empty());
        assert_eq!(
            ordinary(&[result, parse("POINT(31 72)")], i),
            parse("POINT ZM(31 72 145 100)")
        );
        let wire = parse(if reverse {
            "LINESTRING ZM(31.25 73 100 100,31 72 100 100)"
        } else {
            "LINESTRING ZM(31 72 100 100,31.25 73 100 100)"
        });
        let d = OverlayOp::Difference;
        let x = OverlayOp::SymmetricDifference;
        assert!(ordinary(&[wire.clone(), bounded.clone()], d).is_empty());
        assert!(ordinary(&[wire.clone(), cap.clone()], i).is_empty());
        let expected = parse("LINESTRING(31 72,31 73)");
        let fixed = parse("POLYGON((31 72,37 72,37 76,32 76,32 74,31 73,31 72))");
        assert!(ordinary(&[expected.clone(), fixed.clone()], d).is_empty());
        assert!(ordinary(&[ordinary(&[expected.clone(), fixed], i), expected], x).is_empty());
        let mut shared = rows.clone();
        shared.push(wire.clone());
        let selected = ready(run(shared.clone(), OverlayOp::Union));
        let wanted = ordinary(
            &[
                cap.clone(),
                parse(
                    "POLYGON ZM((31 72 0 100,37 72 0 100,37 76 0 100,32 76 0 100,32 74 0 100,31 73 0 100,31 72 0 100))",
                ),
            ],
            OverlayOp::Union,
        );
        assert!(ordinary(&[selected.clone(), wanted], x).is_empty());
        assert_eq!(
            ordinary(&[selected.clone(), parse("POINT(31 72)")], i),
            parse("POINT ZM(31 72 70 100)")
        );
        let Shape::Point(old_terminal) = ordinary(&[bounded.clone(), parse("POINT(31.25 73)")], i)
        else {
            panic!("original rim terminal")
        };
        let Shape::Point(terminal) = ordinary(&[selected, parse("POINT(31 73)")], i) else {
            panic!("retained terminal")
        };
        assert!(
            (terminal.z().unwrap() - f64::midpoint(100.0, old_terminal.z().unwrap())).abs() < 1e-9
        );
        assert_eq!(terminal.m(), Some(100.));
        assert!(ready(run(shared, i)).is_empty());
        assert!(ready(run(vec![wire, bounded.clone(), cap.clone()], d)).is_empty());
        let near = parse("LINESTRING ZM(30.99 72 100 100,31.24 73 100 100)");
        assert!(ordinary(&[near.clone(), cap], i).is_empty());
        // Both source line endpoint cells have x=31. Its only complete
        // image is the vertical interval, not a borrowed rim word.
        let vertical = parse("LINESTRING(31 72,31 73)");
        let clear = parse("POLYGON((31 72,37 72,37 76,32 76,31 72))");
        let overlap = parse("POLYGON((31 72,37 72,37 76,32 76,32 74,31 73,31 72))");
        assert_eq!(
            ordinary(&[vertical.clone(), clear], i),
            parse("POINT(31 72)")
        );
        assert!(ordinary(&[vertical.clone(), overlap], d).is_empty());
        assert!(ordinary(&[near.clone(), bounded], i).is_empty());
        let near = if reverse {
            near.reverse().unwrap()
        } else {
            near
        };
        let [a, b]: [Shape; 2] = rows.try_into().unwrap();
        let private = if reverse {
            vec![near.clone(), a.clone(), b.clone()]
        } else {
            vec![a.clone(), b.clone(), near.clone()]
        };
        let selected = ready(run(private.clone(), OverlayOp::Union));
        let Shape::GeometryCollection(parts) = &selected else {
            panic!("expected area and exterior wire: {selected:?}")
        };
        assert_eq!(parts.iter().count(), 2);
        let polygon = parts
            .iter()
            .find(|p| matches!(p, Shape::Polygon(_)))
            .unwrap();
        let line = parts
            .iter()
            .find(|p| matches!(p, Shape::LineString(_)))
            .unwrap();
        assert_eq!(
            ordinary(&[polygon.clone(), line.clone()], i),
            parse("POINT ZM(31 72 70 100)")
        );
        assert_eq!(
            ordinary(&[selected.clone(), parse("POINT(31 73)")], i),
            parse("POINT ZM(31 73 100 100)")
        );
        assert!(ordinary(&[line.clone(), vertical.clone()], x).is_empty());
        let Shape::Polygon(area) = polygon else {
            unreachable!()
        };
        assert!(
            area.shell()
                .unwrap()
                .coords()
                .points()
                .any(|p| p.x == 32. && p.y == 74.)
        );
        assert!(ready(run(private, i)).is_empty());
        let remainder = ready(run(vec![near, a, b], d));
        assert!(ordinary(&[remainder, vertical], x).is_empty());
    }
}

#[test]
fn chart_grid_contracts_a_path_with_a_genuinely_attached_point() {
    let frame = crate::geographic::GeographicFrame::crs84();
    let model = crate::crs::metric_model(Some("OGC:CRS84")).unwrap();
    let metric = crate::crs::GeodesicMetric::from_model(&model).unwrap();
    let access = || Ok(&metric);
    let context =
        SourceArcContext::new(crate::geometry::TopologyDomain::Chart(frame), Some(&access));
    let run = |parts, op| {
        let mut work = GridWork::new(
            "Chart contraction with an authored point incidence",
            500_000,
        );
        GeographicGrid {
            size: (1., 1.),
            origin: (0., 0.),
            context: &context,
            work: &mut work,
        }
        .aggregate(&rows(parts, &[]), op)
        .unwrap()
    };
    for reverse in [false, true] {
        use crate::geometry::{Loc, Point};

        let cap = parse(if reverse {
            "POLYGON ZM((0 74 10 100,-90 74 10 100,-180 74 10 100,90 74 10 100,0 74 10 100))"
        } else {
            "POLYGON ZM((0 74 10 100,90 74 10 100,180 74 10 100,-90 74 10 100,0 74 10 100))"
        });
        let bounded = parse(if reverse {
            "POLYGON ZM((31 72 40 100,31.9375 75.75 100 100,31.96875 75.875 60 100,32 76 20 100,37 76 40 100,37 72 40 100,31 72 40 100))"
        } else {
            "POLYGON ZM((31 72 40 100,37 72 40 100,37 76 40 100,32 76 20 100,31.96875 75.875 60 100,31.9375 75.75 100 100,31 72 40 100))"
        });
        let rows = if reverse {
            vec![bounded.clone(), cap.clone()]
        } else {
            vec![cap.clone(), bounded.clone()]
        };
        let mut attached = rows.clone();
        attached.push(parse("POINT ZM(31.96875 75.875 200 100)"));
        let at = parse("POINT ZM(32 76 95 100)");
        // Two confined links vanish, but the three stored ring records
        // and the independent incident point all remain eligible.
        let selected = ready(run(attached.clone(), OverlayOp::Intersection));
        assert_eq!(selected, at);
        let probe = parse("POINT(32 76)");
        assert_eq!(
            ready(run(vec![selected, probe.clone()], OverlayOp::Intersection)),
            at,
        );
        let union = ready(run(attached.clone(), OverlayOp::Union));
        // The cap covers this site, so Union has no boundary record here.
        assert_eq!(
            ready(run(vec![union, probe.clone()], OverlayOp::Intersection)),
            probe,
        );

        let mut coincident = attached.clone();
        coincident.push(parse("POINT ZM(31.96875 75.875 300 100)"));
        assert_eq!(
            ready(run(coincident, OverlayOp::Intersection)),
            parse("POINT ZM(32 76 136 100)")
        );
        // The two distinct original point roots both have this
        // mandatory image. Intersection happens after reconstruction;
        // each root still supplies its own row and original ordinates.
        let mut distinct = attached.clone();
        distinct.push(parse("POINT ZM(31.9375 75.75 300 100)"));
        let fused = ready(run(distinct, OverlayOp::Intersection));
        assert_eq!(fused, parse("POINT ZM(32 76 136 100)"));
        assert_eq!(
            ready(run(
                vec![fused, parse("POINT(32 76)")],
                OverlayOp::Intersection
            )),
            parse("POINT ZM(32 76 136 100)"),
        );
        attached.push(parse("POINT ZM(31.9375 75.75 300 300)"));
        assert_eq!(
            ready(run(attached, OverlayOp::Intersection)),
            parse("POINT Z(32 76 136)"),
        );

        let host = |shape: &Shape, x, y| {
            let view = crate::geographic::ScalarGeographicView::try_new(frame, shape).unwrap();
            topology::ExactGeographicTopology::from_views(frame, std::iter::once(view))
                .unwrap()
                .locate_point(Point::new_raw_xy(x, y))
                .unwrap()
                .area
        };
        for region in [&cap, &bounded] {
            assert_eq!(host(region, 31.98, 75.875), Loc::Interior);
            assert_eq!(host(region, 32.75, 75.125), Loc::Interior);
        }
        assert_eq!(host(&bounded, 31.96875, 75.875), Loc::Boundary);
        let ordinary = |parts: &[Shape], op| {
            overlay_all_with_metric(
                parts,
                crate::geometry::TopologyDomain::Chart(frame),
                op,
                crate::geometry::Strictness::Strict,
                &access,
            )
            .unwrap()
        };
        let fixed = parse("POLYGON((31 72,37 72,37 76,32 76,31 72))");
        assert_eq!(host(&fixed, 32., 76.), Loc::Boundary);
        assert_eq!(host(&fixed, 33., 75.), Loc::Interior);
        assert!(!ordinary(&[fixed, probe.clone()], OverlayOp::Intersection).is_empty());
        let root = parse("POINT ZM(31.98 75.875 200 100)");
        let mut detached = rows.clone();
        detached.push(root.clone());
        let selected = ready(run(detached.clone(), OverlayOp::Intersection));
        assert_eq!(selected, at);
        assert_eq!(
            ordinary(&[selected, probe.clone()], OverlayOp::Intersection),
            at
        );
        let union = ready(run(detached, OverlayOp::Union));
        assert_eq!(
            ordinary(&[union, probe.clone()], OverlayOp::Intersection),
            probe
        );
        assert!(ready(run(vec![root, bounded, cap], OverlayOp::Difference)).is_empty());
        let neighbor = parse("POINT ZM(32.75 75.125 210 120)");
        let mut input = rows;
        input.push(neighbor);
        assert_eq!(
            ready(run(input, OverlayOp::Intersection)),
            parse("POINT ZM(33 75 210 120)")
        );
    }
}

#[test]
fn chart_grid_contracts_a_path_through_a_true_polygon_crossing() {
    use crate::geometry::{ChartMetric as _, Point};

    let frame = crate::geographic::GeographicFrame::crs84();
    let model = crate::crs::metric_model(Some("OGC:CRS84")).unwrap();
    let metric = crate::crs::GeodesicMetric::from_model(&model).unwrap();
    let access = || Ok(&metric);
    let context =
        SourceArcContext::new(crate::geometry::TopologyDomain::Chart(frame), Some(&access));
    let run = |parts, op| {
        let mut work = GridWork::new(
            "Chart contraction with a transverse polygon incidence",
            500_000,
        );
        GeographicGrid {
            size: (1., 1.),
            origin: (0., 0.),
            context: &context,
            work: &mut work,
        }
        .aggregate(&rows(parts, &[]), op)
        .unwrap()
    };
    for reverse in [false, true] {
        use crate::geometry::relate::Loc;

        let cap = parse(if reverse {
            "POLYGON ZM((0 74 10 100,-90 74 10 100,-180 74 10 100,90 74 10 100,0 74 10 100))"
        } else {
            "POLYGON ZM((0 74 10 100,90 74 10 100,180 74 10 100,-90 74 10 100,0 74 10 100))"
        });
        let bounded = parse(if reverse {
            "POLYGON ZM((31 72 40 100,31.9375 75.75 100 100,31.96875 75.875 60 100,32 76 20 100,37 76 40 100,37 72 40 100,31 72 40 100))"
        } else {
            "POLYGON ZM((31 72 40 100,37 72 40 100,37 76 40 100,32 76 20 100,31.96875 75.875 60 100,31.9375 75.75 100 100,31 72 40 100))"
        });
        let rows = if reverse {
            vec![bounded, cap.clone()]
        } else {
            vec![cap.clone(), bounded]
        };
        let crossing = parse(if reverse {
            "POLYGON ZM((30 77.84375 50 100,35 78 80 100,33 74.84375 130 100,30 77.84375 50 100))"
        } else {
            "POLYGON ZM((30 77.84375 50 100,33 74.84375 130 100,35 78 80 100,30 77.84375 50 100))"
        });
        let mut rows = rows;
        rows.push(crossing);
        let result = ready(run(rows.clone(), OverlayOp::Intersection));
        let Shape::Polygon(polygon) = &result else {
            panic!("expected the occupied triangle");
        };
        let mut points = polygon
            .shell()
            .unwrap()
            .coords()
            .points()
            .skip(1)
            .map(|p| (p.x, p.y))
            .collect::<Vec<_>>();
        points.sort_unstable_by(|a, b| a.0.total_cmp(&b.0).then(a.1.total_cmp(&b.1)));
        // A base of 2 and height of 1 give area 1.
        assert_eq!(points, [(32., 76.), (33., 75.), (34., 76.)]);
        let fraction = |[a, b]: [(f64, f64); 2], t| {
            let edge = crate::crs::ChartEdge::new(
                Point::new_raw_xy(a.0, a.1),
                Point::new_raw_xy(b.0, b.1),
                frame,
            )
            .unwrap();
            metric.chart_edge_interval_length(&edge, 0., t).unwrap()
                / metric.chart_edge_interval_length(&edge, 0., 1.).unwrap()
        };
        let l = fraction([(30., 77.84375), (33., 74.84375)], 21. / 32.);
        let r = fraction([(33., 74.84375), (35., 78.)], 37. / 101.);
        let top = fraction([(32., 76.), (37., 76.)], 35. / 101.);
        for (x, z) in [
            (32., (100. + 60. + 20. + 50. + 80. * l) / 4.),
            (34., (20. + 20. * top + 130. - 50. * r) / 2.),
        ] {
            let probe = parse(&format!("POINT({x} 76)"));
            let Shape::Point(out) =
                ready(run(vec![result.clone(), probe], OverlayOp::Intersection))
            else {
                panic!("expected an original crossing")
            };
            assert_eq!((out.x, out.y, out.m()), (x, 76., Some(100.)));
            assert!((out.z().unwrap() - z).abs() < 1e-9);
        }
        let union = ready(run(rows.clone(), OverlayOp::Union));
        let probe = parse("POINT(33 73)");
        assert!(!ready(run(vec![union, probe], OverlayOp::Intersection)).is_empty());
        let scalar = parse("POINT ZM(31.98 75.875 200 100)");
        let locate = |shape: &Shape, x, y| {
            let view = crate::geographic::ScalarGeographicView::try_new(frame, shape).unwrap();
            topology::ExactGeographicTopology::from_views(frame, std::iter::once(view))
                .unwrap()
                .locate_point(Point::new_raw_xy(x, y))
                .unwrap()
                .area
        };
        for region in &rows {
            assert_eq!(locate(region, 31.98, 75.875), Loc::Interior);
        }
        assert_eq!(locate(&result, 32., 76.), Loc::Boundary);
        assert_eq!(locate(&result, 33., 75.5), Loc::Interior);
        let ordinary = |parts: &[Shape]| {
            overlay_all_with_metric(
                parts,
                crate::geometry::TopologyDomain::Chart(frame),
                OverlayOp::Intersection,
                crate::geometry::Strictness::Strict,
                &access,
            )
            .unwrap()
        };
        let exterior_point = parse("POINT ZM(31.96 75.875 201 100)");
        for region in rows.iter().filter(|region| *region != &cap) {
            assert_eq!(locate(region, 31.96, 75.875), Loc::Exterior);
            assert_eq!(locate(region, 31.96875, 75.875), Loc::Boundary);
        }
        let mut exterior = rows.clone();
        exterior.push(exterior_point.clone());
        assert!(ordinary(&exterior).is_empty());
        let hit = ready(run(exterior.clone(), OverlayOp::Intersection));
        let Shape::Point(p) = hit else {
            panic!("expected unavoidable contact: {hit:?}")
        };
        assert_eq!((p.x, p.y, p.m()), (32., 76., Some(100.)));
        let exterior_z = (100. + 60. + 20. + 50. + 80. * l + 201.) / 5.;
        assert!(
            (p.z().unwrap() - exterior_z).abs() < 1e-9,
            "{p:?}, expected {exterior_z}"
        );
        assert_eq!(ordinary(&[hit.clone(), parse("POINT(32 76)")]), hit);
        let union = ready(run(exterior, OverlayOp::Union));
        assert_eq!(locate(&union, 32., 76.), Loc::Interior);
        let mut difference = vec![exterior_point];
        difference.extend(rows.clone());
        assert!(ready(run(difference, OverlayOp::Difference)).is_empty());
        let mut detached = rows.clone();
        let neighbor = parse("POINT ZM(31.49 75.875 202 100)");
        detached.push(neighbor);
        assert!(ordinary(&detached).is_empty());
        assert!(ready(run(detached, OverlayOp::Intersection)).is_empty());
        rows.push(scalar.clone());
        assert_eq!(ordinary(&rows), scalar);
        let selected = ready(run(rows, OverlayOp::Intersection));
        let Shape::Point(point) = selected else {
            panic!("expected an occupied station")
        };
        assert_eq!((point.x, point.y, point.m()), (32., 76., Some(100.)));
        let z = (100. + 60. + 20. + 50. + 80. * l + 200.) / 5.;
        assert!(
            (point.z().unwrap() - z).abs() < 1e-9,
            "{point:?}, expected {z}"
        );
        assert_eq!(
            ordinary(&[selected.clone(), parse("POINT(32 76)")]),
            selected
        );
    }
}

#[test]
fn chart_grid_contracts_one_confined_sewn_face_of_surviving_members() {
    use crate::geometry::types::{SurfaceRing, SurfaceSide};
    use crate::geometry::{Polygon, TopologyDomain};
    let frame = crate::geographic::GeographicFrame::crs84();
    let model = crate::crs::metric_model(Some("OGC:CRS84")).unwrap();
    let metric = crate::crs::GeodesicMetric::from_model(&model).unwrap();
    let access = || Ok(&metric);
    let context = SourceArcContext::new(TopologyDomain::Chart(frame), Some(&access));
    let run = |parts, op| {
        let mut work = GridWork::new("Chart confined overlap cycle", 500_000);
        GeographicGrid {
            size: (1., 1.),
            origin: (0., 0.),
            context: &context,
            work: &mut work,
        }
        .aggregate(&rows(parts, &[]), op)
        .unwrap()
    };
    for reverse in [false, true] {
        let cap = parse(if reverse {
            "POLYGON ZM((0 74 0 200,-90 74 0 200,-180 74 0 200,90 74 90 200,0 74 0 200))"
        } else {
            "POLYGON ZM((0 74 0 200,90 74 90 200,180 74 0 200,-90 74 0 200,0 74 0 200))"
        });
        let tip = parse(if reverse {
            "POLYGON ZM((31 72 40 100,31 73 40 100,31.875 74.125 60 100,32.125 74.125 100 100,33 73 40 100,33 72 40 100,31 72 40 100))"
        } else {
            "POLYGON ZM((31 72 40 100,33 72 40 100,33 73 40 100,32.125 74.125 100 100,31.875 74.125 60 100,31 73 40 100,31 72 40 100))"
        });
        let pair = |cap: Shape| {
            if reverse {
                vec![tip.clone(), cap]
            } else {
                vec![cap, tip.clone()]
            }
        };
        let inputs = pair(cap.clone());
        let check_station = |shape| {
            let Shape::Point(p) = shape else {
                panic!("expected the forced closed point, got {shape:?}")
            };
            assert_eq!((p.x, p.y, p.m()), (32., 74., None));
            // The two stored tip vertices suppress their legs' generated samples.
            // The unsplit cap votes once: the distance tie selects the west crossing.
            let z = (60. + 100. + 286. / 9.) / 3.;
            assert!((p.z().unwrap() - z).abs() < 1e-9, "{p:?}, expected Z {z}");
        };
        let selected = ready(run(inputs.clone(), OverlayOp::Intersection));
        check_station(selected.clone());
        check_station(ready(run(
            vec![selected, parse("POINT(32 74)")],
            OverlayOp::Intersection,
        )));
        let probes = parse("MULTIPOINT((32 75),(32 73),(30 73))");
        let coverage = |shape| ready(run(vec![shape, probes.clone()], OverlayOp::Intersection));
        let union = ready(run(inputs.clone(), OverlayOp::Union));
        let Shape::MultiPoint(covered) = coverage(union.clone()) else {
            panic!("union must cover both member interiors");
        };
        let mut sites = covered.points().map(|p| (p.x, p.y)).collect::<Vec<_>>();
        sites.sort_unstable_by(|a, b| a.1.total_cmp(&b.1));
        assert_eq!(sites, [(32., 73.), (32., 75.)]);
        check_station(ready(run(
            vec![union, parse("POINT(32 74)")],
            OverlayOp::Intersection,
        )));

        let Shape::Polygon(cap) = cap else {
            unreachable!()
        };
        let opposite = if reverse {
            SurfaceSide::Left
        } else {
            SurfaceSide::Right
        };
        let complement = Shape::Polygon(Polygon::surface(
            SurfaceRing::new(cap.shell().unwrap().clone(), opposite),
            vec![],
        ));
        let clipped = ready(run(pair(complement.clone()), OverlayOp::Intersection));
        let Shape::Polygon(p) = &clipped else {
            panic!("expected the surviving box, got {clipped:?}")
        };
        let mut sites = p
            .shell()
            .unwrap()
            .coords()
            .points()
            .skip(1)
            .map(|p| (p.x, p.y))
            .collect::<Vec<_>>();
        sites.sort_unstable_by(|a, b| a.0.total_cmp(&b.0).then(a.1.total_cmp(&b.1)));
        assert_eq!(sites, [
            (31., 72.),
            (31., 73.),
            (32., 74.),
            (33., 72.),
            (33., 73.)
        ]);
        check_station(ready(run(
            vec![clipped, parse("POINT(32 74)")],
            OverlayOp::Intersection,
        )));

        let hosted = parse("POINT ZM(32 74.0625 999 300)");
        let mut with_host = inputs.clone();
        with_host.push(hosted.clone());
        let check_host = |shape| {
            let Shape::Point(p) = shape else {
                panic!("expected transfer of the authored point")
            };
            assert_eq!((p.x, p.y, p.m()), (32., 74., None));
            let z = (60. + 100. + 286. / 9. + 999.) / 4.;
            assert!((p.z().unwrap() - z).abs() < 1e-9, "{p:?}, expected Z {z}");
        };
        let selected = ready(run(with_host.clone(), OverlayOp::Intersection));
        check_host(selected.clone());
        check_host(ready(run(
            vec![selected, parse("POINT(32 74)")],
            OverlayOp::Intersection,
        )));
        let union = ready(run(with_host, OverlayOp::Union));
        check_host(ready(run(
            vec![union, parse("POINT(32 74)")],
            OverlayOp::Intersection,
        )));

        // The same literal cannot transfer a root from a surviving
        // face, or change the closed support under the opposite cap.
        let mut foreign = inputs;
        foreign.push(parse("POINT(32 73.875)"));
        let mut opposite = pair(complement);
        opposite.push(hosted);
        for rows in [foreign, opposite] {
            assert!(matches!(
                run(rows, OverlayOp::Union),
                GridOutcome::Unresolved(_)
            ));
        }
    }
}

#[test]
fn chart_grid_contracts_confined_clock_subranges_at_a_true_polygon_crossing() {
    use crate::geometry::{ChartMetric as _, Point};

    let frame = crate::geographic::GeographicFrame::crs84();
    let model = crate::crs::metric_model(Some("OGC:CRS84")).unwrap();
    let metric = crate::crs::GeodesicMetric::from_model(&model).unwrap();
    let access = || Ok(&metric);
    let context =
        SourceArcContext::new(crate::geometry::TopologyDomain::Chart(frame), Some(&access));
    let run = |parts, op| {
        let mut work = GridWork::new(
            "Chart contraction with a transverse polygon incidence",
            500_000,
        );
        GeographicGrid {
            size: (1., 1.),
            origin: (0., 0.),
            context: &context,
            work: &mut work,
        }
        .aggregate(&rows(parts, &[]), op)
        .unwrap()
    };
    for reverse in [false, true] {
        let cap = parse(if reverse {
            "POLYGON ZM((0 74 10 100,-90 74 10 100,-180 74 10 100,90 74 10 100,0 74 10 100))"
        } else {
            "POLYGON ZM((0 74 10 100,90 74 10 100,180 74 10 100,-90 74 10 100,0 74 10 100))"
        });
        let bounded = parse(if reverse {
            "POLYGON ZM((31 72 40 100,31.9375 75.75 100 100,31.96875 75.875 60 100,32 76 20 100,37 76 40 100,37 72 40 100,31 72 40 100))"
        } else {
            "POLYGON ZM((31 72 40 100,37 72 40 100,37 76 40 100,32 76 20 100,31.96875 75.875 60 100,31.9375 75.75 100 100,31 72 40 100))"
        });
        let rows = if reverse {
            vec![bounded, cap]
        } else {
            vec![cap, bounded]
        };
        let crossing = parse(if reverse {
            "POLYGON ZM((30 77.765625 50 100,35 78 80 100,33 74.765625 130 100,30 77.765625 50 100))"
        } else {
            "POLYGON ZM((30 77.765625 50 100,33 74.765625 130 100,35 78 80 100,30 77.765625 50 100))"
        });
        let mut rows = rows;
        rows.push(crossing);
        let result = ready(run(rows.clone(), OverlayOp::Intersection));
        let Shape::Polygon(polygon) = &result else {
            panic!("expected the occupied triangle");
        };
        let mut points = polygon
            .shell()
            .unwrap()
            .coords()
            .points()
            .skip(1)
            .map(|p| (p.x, p.y))
            .collect::<Vec<_>>();
        points.sort_unstable_by(|a, b| a.0.total_cmp(&b.0).then(a.1.total_cmp(&b.1)));
        // A base of 2 and height of 1 give area 1.
        assert_eq!(points, [(32., 76.), (33., 75.), (34., 76.)]);
        let fraction = |[a, b]: [(f64, f64); 2], t| {
            let edge = crate::crs::ChartEdge::new(
                Point::new_raw_xy(a.0, a.1),
                Point::new_raw_xy(b.0, b.1),
                frame,
            )
            .unwrap();
            metric.chart_edge_interval_length(&edge, 0., t).unwrap()
                / metric.chart_edge_interval_length(&edge, 0., 1.).unwrap()
        };
        let l = fraction([(30., 77.765_625), (33., 74.765_625)], 125. / 192.);
        let r = fraction([(33., 74.765_625), (35., 78.)], 79. / 207.);
        let top = fraction([(32., 76.), (37., 76.)], 73. / 207.);
        // Authored endpoints at the same site take precedence over
        // interpolation on their own edge. The other carrier's exact
        // interior clock still contributes independently.
        for (x, z) in [
            (32., (100. + 60. + 20. + 50. + 80. * l) / 4.),
            (34., (20. + 20. * top + 130. - 50. * r) / 2.),
        ] {
            let probe = parse(&format!("POINT({x} 76)"));
            let Shape::Point(out) =
                ready(run(vec![result.clone(), probe], OverlayOp::Intersection))
            else {
                panic!("expected an original crossing")
            };
            assert_eq!((out.x, out.y, out.m()), (x, 76., Some(100.)));
            assert!(
                (out.z().unwrap() - z).abs() < 1e-9,
                "x={x}, reverse={reverse}: {out:?}, expected Z {z}"
            );
        }
        let union = ready(run(rows.clone(), OverlayOp::Union));
        let probe = parse("POINT(33 73)");
        assert!(!ready(run(vec![union, probe], OverlayOp::Intersection)).is_empty());
        let ordinary = |parts: &[Shape]| {
            overlay_all_with_metric(
                parts,
                crate::geometry::TopologyDomain::Chart(frame),
                OverlayOp::Intersection,
                crate::geometry::Strictness::Strict,
                &access,
            )
            .unwrap()
        };
        // The transverse event is inside both original edges at
        // (31.953125, 75.8125), not at an authored vertex. It shares
        // the mandatory (32,76) site with the retained rim endpoint.
        let scalar = parse("POINT ZM(31.98 75.875 200 100)");
        for region in &rows {
            let view = crate::geographic::ScalarGeographicView::try_new(frame, region).unwrap();
            let topology =
                topology::ExactGeographicTopology::from_views(frame, std::iter::once(view))
                    .unwrap();
            assert_eq!(
                topology
                    .locate_point(Point::new_raw_xy(31.98, 75.875))
                    .unwrap()
                    .area,
                relate::Loc::Interior
            );
        }
        rows.push(scalar.clone());
        assert_eq!(ordinary(&rows), scalar);
        let probe = parse("POINT(32 76)");
        let view = crate::geographic::ScalarGeographicView::try_new(frame, &result).unwrap();
        let topology =
            topology::ExactGeographicTopology::from_views(frame, std::iter::once(view)).unwrap();
        assert_eq!(
            topology
                .locate_point(Point::new_raw_xy(32., 76.))
                .unwrap()
                .area,
            relate::Loc::Boundary
        );
        let selected = ready(run(rows, OverlayOp::Intersection));
        let Shape::Point(point) = selected else {
            panic!("expected the retained station: {selected:?}")
        };
        assert_eq!((point.x, point.y, point.m()), (32., 76., Some(100.)));
        let z = (100. + 60. + 20. + 50. + 80. * l + 200.) / 5.;
        assert!(
            (point.z().unwrap() - z).abs() < 1e-9,
            "reverse={reverse}: {point:?}, expected Z {z}"
        );
        assert_eq!(ordinary(&[selected.clone(), probe]), selected);
    }
}

#[test]
fn chart_grid_composes_contracted_atoms_with_a_shared_schedule() {
    use crate::geometry::{ChartMetric as _, Point};
    let frame = crate::geographic::GeographicFrame::crs84();
    let model = crate::crs::metric_model(Some("OGC:CRS84")).unwrap();
    let metric = crate::crs::GeodesicMetric::from_model(&model).unwrap();
    let access = || Ok(&metric);
    let context =
        SourceArcContext::new(crate::geometry::TopologyDomain::Chart(frame), Some(&access));
    let run = |parts, op| {
        let mut work = GridWork::new("Chart contraction and live shared routing", 500_000);
        GeographicGrid {
            size: (1., 1.),
            origin: (0., 0.),
            context: &context,
            work: &mut work,
        }
        .aggregate(&rows(parts, &[]), op)
        .unwrap()
    };
    for reverse in [false, true] {
        let cap = parse(if reverse {
            "POLYGON ZM((0 70.25 0 100,-90 70.25 30 100,-180 78 20 100,90 74 10 100,50 74 10 100,45 74.125 10 100,0 70.25 0 100))"
        } else {
            "POLYGON ZM((0 70.25 0 100,45 74.125 10 100,50 74 10 100,90 74 10 100,180 78 20 100,-90 70.25 30 100,0 70.25 0 100))"
        });
        let bounded = parse(if reverse {
            "POLYGON ZM((61 72 40 100,61.9375 75.75 100 100,61.96875 75.875 60 100,62 76 20 100,67 76 40 100,67 72 40 100,61 72 40 100))"
        } else {
            "POLYGON ZM((61 72 40 100,67 72 40 100,67 76 40 100,62 76 20 100,61.96875 75.875 60 100,61.9375 75.75 100 100,61 72 40 100))"
        });
        let rows = if reverse {
            vec![bounded, cap]
        } else {
            vec![cap, bounded]
        };
        let crossing = parse(if reverse {
            "POLYGON ZM((60 77.765625 50 100,65 78 80 100,63 74.765625 130 100,60 77.765625 50 100))"
        } else {
            "POLYGON ZM((60 77.765625 50 100,63 74.765625 130 100,65 78 80 100,60 77.765625 50 100))"
        });
        let mut rows = rows;
        rows.push(crossing);
        rows.push(parse(if reverse {
            "LINESTRING ZM(45 74.125 220 100,0 70.25 200 100)"
        } else {
            "LINESTRING ZM(0 70.25 200 100,45 74.125 220 100)"
        }));
        rows.push(parse("POINT ZM(20.4 71.99 100 900)"));
        assert!(ready(run(rows.clone(), OverlayOp::Intersection)).is_empty());
        let union = ready(run(rows.clone(), OverlayOp::Union));
        let Shape::GeometryCollection(parts) = &union else {
            panic!("union must keep the detached point")
        };
        let isolated = parse("POINT ZM(20 72 100 900)");
        assert!(parts.iter().any(|part| part == &isolated));
        let cap = parts.iter().find_map(as_polygon).unwrap();
        assert!(
            ready(run(
                vec![Shape::Polygon(cap.clone()), isolated],
                OverlayOp::Intersection
            ))
            .is_empty()
        );
        let bend = cap
            .shell()
            .unwrap()
            .coords()
            .points()
            .find(|p| 0. < p.x && p.x < 45.)
            .expect("a surviving shared bend");
        let fraction = |[a, b]: [(f64, f64); 2], t: f64| {
            let edge = crate::crs::ChartEdge::new(
                Point::new_raw_xy(a.0, a.1),
                Point::new_raw_xy(b.0, b.1),
                frame,
            )
            .unwrap();
            metric.chart_edge_interval_length(&edge, 0., t).unwrap()
                / metric.chart_edge_interval_length(&edge, 0., 1.).unwrap()
        };
        let lo = (bend.x - 0.5).max((bend.y - 0.5 - 70.25) * 360. / 31.);
        let hi = (bend.x + 0.5).min((bend.y + 0.5 - 70.25) * 360. / 31.);
        assert!(lo < hi);
        let clock = fraction([(0., 70.25), (45., 74.125)], (lo + hi) / 90.);
        let probe = |shape: Shape, x: f64, y: f64, z: f64| {
            let point = parse(&format!("POINT({x} {y})"));
            let Shape::Point(p) = ready(run(vec![shape, point], OverlayOp::Intersection)) else {
                panic!("expected original donor at {x} {y}")
            };
            assert_eq!(p.m(), Some(100.));
            assert!((p.z().unwrap() - z).abs() < 1e-8, "{p:?}, expected {z}");
        };
        probe(union, bend.x, bend.y, f64::midpoint(200., 30. * clock));
        // Cap ∩ box ∩ triangle is selected by odd parity, unlike
        // either two-way overlap. The contracted crossing is visible.
        let parity = ready(run(rows, OverlayOp::SymmetricDifference));
        let lower = fraction([(60., 77.765_625), (63., 74.765_625)], 125. / 192.);
        let upper = fraction([(63., 74.765_625), (65., 78.)], 79. / 207.);
        let top = fraction([(62., 76.), (67., 76.)], 73. / 207.);
        probe(
            parity.clone(),
            62.,
            76.,
            (100. + 60. + 20. + 50. + 80. * lower) / 4.,
        );
        probe(
            parity,
            64.,
            76.,
            (20. + 20. * top + 130. - 50. * upper) / 2.,
        );
    }
}

#[test]
fn chart_grid_contracts_a_private_path_with_an_independently_shared_run() {
    let frame = crate::geographic::GeographicFrame::crs84();
    let model = crate::crs::metric_model(Some("OGC:CRS84")).unwrap();
    let metric = crate::crs::GeodesicMetric::from_model(&model).unwrap();
    let access = || Ok(&metric);
    let context =
        SourceArcContext::new(crate::geometry::TopologyDomain::Chart(frame), Some(&access));
    let run = |parts, op| {
        let mut work = GridWork::new("Chart contraction with original sharing", 500_000);
        GeographicGrid {
            size: (1., 1.),
            origin: (0., 0.),
            context: &context,
            work: &mut work,
        }
        .aggregate(&rows(parts, &[]), op)
        .unwrap()
    };
    for reverse in [false, true] {
        let cap = parse(if reverse {
            "POLYGON ZM((0 74 10 100,-90 74 10 100,-180 74 10 100,90 74 10 100,0 74 10 100))"
        } else {
            "POLYGON ZM((0 74 10 100,90 74 10 100,180 74 10 100,-90 74 10 100,0 74 10 100))"
        });
        let bounded = parse(if reverse {
            "POLYGON ZM((31.03125 72.125 100 100,31.0625 72.25 60 100,32 76 40 100,37 76 40 100,37 72 40 100,31 72 20 100,31.03125 72.125 100 100))"
        } else {
            "POLYGON ZM((31.03125 72.125 100 100,31 72 20 100,37 72 40 100,37 76 40 100,32 76 40 100,31.0625 72.25 60 100,31.03125 72.125 100 100))"
        });
        let rows = if reverse {
            vec![bounded.clone(), cap.clone()]
        } else {
            vec![cap.clone(), bounded.clone()]
        };
        let line = parse(if reverse {
            "LINESTRING ZM(37 76 100 100,37 75 80 100)"
        } else {
            "LINESTRING ZM(37 75 80 100,37 76 100 100)"
        });
        let mut rows = rows;
        rows.push(line);
        let clip = ready(run(rows.clone(), OverlayOp::Intersection));
        let Shape::LineString(line) = &clip else {
            panic!("expected the original east-side run")
        };
        let mut endpoints = line
            .points()
            .map(|p| (p.x, p.y, p.z(), p.m()))
            .collect::<Vec<_>>();
        endpoints.sort_unstable_by(|a, b| a.1.total_cmp(&b.1));
        // The boundary contributes its constant original Z40 alongside
        // the independent line endpoint Z80/100. The cap is interior.
        assert_eq!(endpoints, [
            (37., 75., Some(60.), Some(100.)),
            (37., 76., Some(70.), Some(100.))
        ]);
        assert_eq!(
            ready(run(
                vec![clip, parse("POINT(37 75)")],
                OverlayOp::Intersection
            )),
            parse("POINT ZM(37 75 60 100)")
        );
        let union = ready(run(rows.clone(), OverlayOp::Union));
        assert_eq!(
            ready(run(
                vec![union, parse("POINT(31 72)")],
                OverlayOp::Intersection
            )),
            parse("POINT ZM(31 72 60 100)")
        );

        let extra = parse(if reverse {
            "LINESTRING ZM(37.25 73 220 300,37.25 72 200 300)"
        } else {
            "LINESTRING ZM(37.25 72 200 300,37.25 73 220 300)"
        });
        let upper = rows.last().unwrap().clone();
        let wire_row = Shape::geometry_collection(vec![upper.clone(), extra.clone()]).unwrap();
        let rebuilt_box = parse(
            "POLYGON ZM((31 72 60 100,37 72 40 100,37 74 40 100,37 76 40 100,32 76 40 100,32 74 50 100,31 72 60 100))",
        );
        let extra_image = parse("LINESTRING ZM(37 72 200 300,37 73 220 300)");
        let image_row = Shape::geometry_collection(vec![upper, extra_image]).unwrap();
        let area_row = Shape::geometry_collection(vec![cap.clone(), bounded.clone()]).unwrap();
        let image_area = Shape::geometry_collection(vec![cap, rebuilt_box]).unwrap();
        let ordinary = |operands: &[Shape], op| {
            overlay_all_with_metric(
                operands,
                crate::geometry::TopologyDomain::Chart(frame),
                op,
                crate::geometry::Strictness::Lenient,
                &access,
            )
            .unwrap()
        };
        let i = OverlayOp::Intersection;
        let u = OverlayOp::Union;
        let xor = OverlayOp::SymmetricDifference;
        assert!(ordinary(&[bounded.clone(), extra.clone()], i).is_empty());
        let expect_i = ordinary(&[image_area.clone(), image_row.clone()], i);
        let expect_u = ordinary(&[image_area, image_row], u);
        for (y, z) in [(72, 120.), (73, 130.)] {
            let mark = parse(&format!("POINT(37 {y})"));
            let Shape::Point(hit) = ordinary(&[expect_i.clone(), mark], i) else {
                panic!("missing ordinary hit at {y}");
            };
            assert_eq!((hit.z(), hit.m()), (Some(z), None));
        }
        if !reverse {
            // The next longitude cell pins the wire at x38, so the
            // very same box has no authority to absorb it.
            let off = parse("LINESTRING ZM(37.75 72 200 300,37.75 73 220 300)");
            let off_image = parse("LINESTRING ZM(38 72 200 300,38 73 220 300)");
            let mut detached = rows.clone();
            detached.push(off.clone());
            let result = ready(run(detached, u));
            assert_eq!(ordinary(&[result, off_image.clone()], i), off_image);
            let off_wires =
                Shape::geometry_collection(vec![rows.last().unwrap().clone(), off]).unwrap();
            let clip = ready(run(vec![area_row.clone(), off_wires], i));
            assert!(ordinary(&[clip, parse("POINT(37 73)")], i).is_empty());
        }
        // The bottom rim and the independent southern wire are also
        // pinned to one ordinate. Their interval is separate from the
        // east meridian, the old upper bundle and the west contraction.
        let parallel = parse(if reverse {
            "LINESTRING ZM(35.25 71.75 320 400,33.25 71.75 300 400)"
        } else {
            "LINESTRING ZM(33.25 71.75 300 400,35.25 71.75 320 400)"
        });
        let parallel_image = parse("LINESTRING ZM(33 72 300 400,35 72 320 400)");
        assert!(ordinary(&[bounded, parallel.clone()], i).is_empty());
        let expected_parallel_u = ordinary(&[expect_u.clone(), parallel_image.clone()], u);
        let expected_parallel_i = ordinary(&[expect_i.clone(), parallel_image], u);
        let mixed_row =
            Shape::geometry_collection(vec![wire_row.clone(), parallel.clone()]).unwrap();
        let mut mixed = rows.clone();
        mixed.extend([extra.clone(), parallel]);
        if reverse {
            mixed.reverse();
        }
        let actual_u = ready(run(mixed, u));
        let actual_i = ready(run(
            if reverse {
                vec![mixed_row, area_row.clone()]
            } else {
                vec![area_row.clone(), mixed_row]
            },
            i,
        ));
        for (actual, expected) in [
            (actual_u, expected_parallel_u),
            (actual_i, expected_parallel_i),
        ] {
            let difference = ordinary(&[actual.clone(), expected], xor);
            assert!(
                difference.is_empty(),
                "mixed-axis support differs: {difference:?}"
            );
            for (mark, z) in [
                ("POINT(33 72)", 490. / 3.),
                ("POINT(35 72)", 530. / 3.),
                ("POINT(37 73)", 130.),
            ] {
                let Shape::Point(hit) = ordinary(&[actual.clone(), parse(mark)], i) else {
                    panic!("missing mixed-axis station {mark}");
                };
                assert!((hit.z().unwrap() - z).abs() < 1e-8, "{mark}: {hit:?}");
                assert_eq!(hit.m(), None);
            }
        }

        rows.push(extra);
        if reverse {
            rows.rotate_right(2);
        }
        let got_u = ready(run(rows, u));
        let pair = if reverse {
            vec![wire_row, area_row]
        } else {
            vec![area_row, wire_row]
        };
        let got_i = ready(run(pair, i));
        for (got, expected) in [(got_u, expect_u), (got_i, expect_i)] {
            assert!(ordinary(&[got.clone(), expected], xor).is_empty());
            for (y, z) in [(72, 120.), (73, 130.)] {
                let hit = ordinary(&[got.clone(), parse(&format!("POINT(37 {y})"))], i);
                let Shape::Point(hit) = hit else {
                    panic!("missing published contact at {y}");
                };
                assert_eq!((hit.z(), hit.m()), (Some(z), None));
            }
        }
    }
}

#[test]
fn chart_grid_selects_an_aligned_bounded_region_crossing_a_cap() {
    use crate::geometry::relate::Loc;
    use crate::geometry::{ChartMetric as _, Point};

    let frame = crate::geographic::GeographicFrame::crs84();
    let model = crate::crs::metric_model(Some("OGC:CRS84")).unwrap();
    let metric = crate::crs::GeodesicMetric::from_model(&model).unwrap();
    let access = || Ok(&metric);
    let context =
        SourceArcContext::new(crate::geometry::TopologyDomain::Chart(frame), Some(&access));
    let run = |parts, op| {
        let mut work = GridWork::new("Chart aligned mixed winding", 500_000);
        GeographicGrid {
            size: (1., 1.),
            origin: (0., 0.),
            context: &context,
            work: &mut work,
        }
        .aggregate(&rows(parts, &[]), op)
        .unwrap()
    };
    let sites = [(34., 73.), (34., 75.), (28., 75.), (28., 73.), (34., 80.)];
    let locate = |shape: &Shape| {
        let view = crate::geographic::ScalarGeographicView::try_new(frame, shape).unwrap();
        let chart =
            topology::ExactGeographicTopology::from_views_as_set(frame, std::iter::once(view))
                .unwrap();
        sites.map(|(x, y)| chart.locate_point(Point::new_raw_xy(x, y)).unwrap().area)
    };
    let [inside, outside] = [Loc::Interior, Loc::Exterior];
    for reverse in [false, true] {
        let cap = parse(if reverse {
            "POLYGON ZM((0 74 10 100,-90 74 10 100,-180 74 10 100,90 74 10 100,0 74 10 100))"
        } else {
            "POLYGON ZM((0 74 10 100,90 74 10 100,180 74 10 100,-90 74 10 100,0 74 10 100))"
        });
        let region = parse(if reverse {
            "POLYGON ZM((31 72 40 100,31 76 40 100,37 76 40 100,37 72 40 100,31 72 40 100))"
        } else {
            "POLYGON ZM((31 72 40 100,37 72 40 100,37 76 40 100,31 76 40 100,31 72 40 100))"
        });
        for (op, expected) in [
            (OverlayOp::Union, [inside, inside, inside, outside, inside]),
            (OverlayOp::Intersection, [
                outside, inside, outside, outside, outside,
            ]),
            (OverlayOp::Difference, [
                outside, outside, inside, outside, inside,
            ]),
        ] {
            let mut parts = vec![cap.clone(), region.clone()];
            if reverse && op != OverlayOp::Difference {
                parts.reverse();
            }
            let result = ready(run(parts, op));
            assert_eq!(locate(&result), expected);
            for x in [31, 37] {
                let mark = parse(&format!("POINT({x} 74)"));
                let preserved = ready(run(vec![result.clone(), mark], OverlayOp::Intersection));
                assert_eq!(preserved, parse(&format!("POINT ZM({x} 74 25 100)")));
            }
        }
    }
    // The next case cannot use the unchanged certificate: the slant
    // meets the cap at x=31.5, with original clocks 1/2 and 7/20.
    let left = crate::crs::ChartEdge::new(
        Point::new_raw_xy(31., 72.),
        Point::new_raw_xy(32., 76.),
        frame,
    )
    .unwrap();
    let f = metric.chart_edge_interval_length(&left, 0., 0.5).unwrap()
        / metric.chart_edge_interval_length(&left, 0., 1.).unwrap();
    let expected_left = (31.5 + 20. + 20. * f) / 2.;
    for reverse in [false, true] {
        let cap = parse(if reverse {
            "POLYGON ZM((0 74 0 100,-90 74 50 100,-180 74 60 100,90 74 90 100,0 74 0 100))"
        } else {
            "POLYGON ZM((0 74 0 100,90 74 90 100,180 74 60 100,-90 74 50 100,0 74 0 100))"
        });
        let slant = parse(if reverse {
            "POLYGON ZM((31 72 20 100,32 76 40 100,37 76 40 100,37 72 40 100,31 72 20 100))"
        } else {
            "POLYGON ZM((31 72 20 100,37 72 40 100,37 76 40 100,32 76 40 100,31 72 20 100))"
        });
        for (op, expected) in [
            (OverlayOp::Union, [inside, inside, inside, outside, inside]),
            (OverlayOp::Intersection, [
                outside, inside, outside, outside, outside,
            ]),
            (OverlayOp::Difference, [
                outside, outside, inside, outside, inside,
            ]),
        ] {
            let mut inputs = vec![cap.clone(), slant.clone()];
            if reverse && op != OverlayOp::Difference {
                inputs.reverse();
            }
            let selected = ready(run(inputs, op));
            assert_eq!(locate(&selected), expected);
            if op == OverlayOp::Intersection {
                let Shape::Polygon(clip) = &selected else {
                    panic!("one occupied rectangle")
                };
                let shell = clip.shell().unwrap();
                let mut corners = shell
                    .coords()
                    .points()
                    .skip(1)
                    .map(|p| (p.x, p.y))
                    .collect::<Vec<_>>();
                corners.sort_unstable_by(|a, b| a.0.total_cmp(&b.0).then(a.1.total_cmp(&b.1)));
                assert_eq!(corners, [(32., 74.), (32., 76.), (37., 74.), (37., 76.)]);
            }
            for (x, z) in [(32., expected_left), (37., 38.5)] {
                let mark = parse(&format!("POINT({x} 74)"));
                let Shape::Point(point) =
                    ready(run(vec![selected.clone(), mark], OverlayOp::Intersection))
                else {
                    panic!("retained mixed-winding contact")
                };
                assert_eq!((point.x, point.y, point.m()), (x, 74., Some(100.)));
                assert!((point.z().unwrap() - z).abs() < 1e-9);
            }
        }
        // Independent original point and actual crossing both have
        // mandatory image (32,74). Do not sample either carrier at
        // the point's authored coordinates.
        let point = parse("POINT ZM(31.75 74.25 999 300)");
        let order = |point: Shape| {
            if reverse {
                vec![point, slant.clone(), cap.clone()]
            } else {
                vec![cap.clone(), slant.clone(), point]
            }
        };
        let intersection = ready(run(order(point.clone()), OverlayOp::Intersection));
        let expected = (999. + 2. * expected_left) / 3.;
        let check = |shape| {
            let Shape::Point(p) = shape else {
                panic!("the independent point row must select its mandatory site")
            };
            assert_eq!((p.x, p.y, p.m()), (32., 74., None));
            assert!(
                (p.z().unwrap() - expected).abs() < 1e-9,
                "{p:?} expected Z{expected}"
            );
        };
        check(intersection.clone());
        check(ready(run(
            vec![intersection, parse("POINT(32 74)")],
            OverlayOp::Intersection,
        )));
        let union = ready(run(order(point), OverlayOp::Union));
        check(ready(run(
            vec![union.clone(), parse("POINT(32 74)")],
            OverlayOp::Intersection,
        )));
        assert_eq!(locate(&union), [inside, inside, inside, outside, inside]);
        // The originally cap-exterior root shares a *mandatory* visit
        // of both original carriers. This gains closed cap membership
        // without merging any open sectors or manufacturing clocks.
        let exterior = parse("POINT ZM(31.625 73.875 999 300)");
        let selected = ready(run(order(exterior.clone()), OverlayOp::Intersection));
        check(selected.clone());
        check(ready(run(
            vec![selected, parse("POINT(32 74)")],
            OverlayOp::Intersection,
        )));
        let union = ready(run(order(exterior.clone()), OverlayOp::Union));
        assert_eq!(locate(&union), [inside, inside, inside, outside, inside]);
        check(ready(run(
            vec![union, parse("POINT(32 74)")],
            OverlayOp::Intersection,
        )));
        let mut work = GridWork::new("Chart forced boundary point", 40);
        let error = GeographicGrid {
            size: (1., 1.),
            origin: (0., 0.),
            context: &context,
            work: &mut work,
        }
        .aggregate(&rows(order(exterior), &[]), OverlayOp::Intersection)
        .unwrap_err();
        assert!(matches!(
            error.kind(),
            crate::error::ErrorKind::Geometry(
                crate::geometry::GeometryErrorKind::GeographicGridWorkLimit {
                    operation: "Chart forced boundary point",
                    limit: 40
                }
            )
        ));
    }
}

#[test]
fn chart_grid_keeps_detached_lines_in_their_moved_periodic_band() {
    use crate::geometry::Point;
    use crate::geometry::relate::Loc;

    let frame = crate::geographic::GeographicFrame::crs84();
    let model = crate::crs::metric_model(Some("OGC:CRS84")).unwrap();
    let metric = crate::crs::GeodesicMetric::from_model(&model).unwrap();
    let access = || Ok(&metric);
    let context =
        SourceArcContext::new(crate::geometry::TopologyDomain::Chart(frame), Some(&access));
    let run = |parts, op| {
        let mut work = GridWork::new("Chart detached spans in moved periodic band", 500_000);
        GeographicGrid {
            size: (1., 1.),
            origin: (0., 0.),
            context: &context,
            work: &mut work,
        }
        .aggregate(&rows(parts, &[]), op)
        .unwrap()
    };
    let locate = |shape: &Shape, x, y| {
        let view = crate::geographic::ScalarGeographicView::try_new(frame, shape).unwrap();
        let chart =
            topology::ExactGeographicTopology::from_views_as_set(frame, std::iter::once(view))
                .unwrap();
        chart.locate_point(Point::new_raw_xy(x, y)).unwrap()
    };
    for reverse in [false, true] {
        let cap = parse(if reverse {
            "POLYGON ZM((0 70.25 0 100,-90 70.25 40 100,-180 78 90 100,90 78 80 100,0 70.25 0 100))"
        } else {
            "POLYGON ZM((0 70.25 0 100,90 78 80 100,180 78 90 100,-90 70.25 40 100,0 70.25 0 100))"
        });
        let attached = parse(if reverse {
            "LINESTRING ZM(35 82 90 100,32 71 20 100,20.4 71.99 10 100)"
        } else {
            "LINESTRING ZM(20.4 71.99 10 100,32 71 20 100,35 82 90 100)"
        });
        let detached = parse(if reverse {
            "LINESTRING ZM(22.25 72.03125 220 300,21.25 72.03125 200 300)"
        } else {
            "LINESTRING ZM(21.25 72.03125 200 300,22.25 72.03125 220 300)"
        });
        let parts = if reverse {
            vec![detached, attached]
        } else {
            vec![attached, detached]
        };
        let lines = Shape::geometry_collection(parts).unwrap();
        let rows = if reverse {
            vec![lines, cap]
        } else {
            vec![cap, lines]
        };
        let hit = ready(run(rows.clone(), OverlayOp::Intersection));
        let Shape::LineString(hit) = hit else {
            panic!("only the actual attached member intersects the cap")
        };
        let mut hit = hit.points().collect::<Vec<_>>();
        hit.sort_unstable_by(|a, b| a.x.total_cmp(&b.x));
        assert_eq!(hit.iter().map(|p| (p.x, p.y, p.m())).collect::<Vec<_>>(), [
            (33., 73., Some(100.)),
            (35., 82., Some(100.))
        ]);
        let contact = hit[0];
        let union = ready(run(rows, OverlayOp::Union));
        let at = locate(&union, 21.5, 72.);
        assert_eq!((at.area, at.geometry), (Loc::Exterior, Loc::Interior));
        let mut detached_count = 0;
        let mut attached_count = 0;
        union
            .try_for_each_component(&mut |part| -> crate::error::Result<()> {
                if let crate::geometry::Component::LineString(line) = part {
                    let mut points = line.points().collect::<Vec<_>>();
                    points.sort_unstable_by(|a, b| a.x.total_cmp(&b.x));
                    if points[0].x == 21. {
                        detached_count += 1;
                        assert_eq!(
                            points
                                .iter()
                                .map(|p| (p.x, p.y, p.z(), p.m()))
                                .collect::<Vec<_>>(),
                            [
                                (21., 72., Some(200.), Some(300.)),
                                (22., 72., Some(220.), Some(300.))
                            ]
                        );
                    } else {
                        attached_count += 1;
                        assert_eq!(points.iter().map(|p| (p.x, p.y)).collect::<Vec<_>>(), [
                            (20., 72.),
                            (32., 71.),
                            (33., 73.)
                        ]);
                        assert_eq!(points[2], contact);
                    }
                }
                Ok(())
            })
            .unwrap();
        assert_eq!((attached_count, detached_count), (1, 1));
        let reused = ready(run(
            vec![union, parse("POINT(21 72)")],
            OverlayOp::Intersection,
        ));
        assert_eq!(reused, parse("POINT ZM(21 72 200 300)"));
    }
}

#[test]
fn chart_grid_moves_a_connected_periodic_line_host_without_moving_its_contact() {
    use crate::geometry::relate::Loc;
    use crate::geometry::{ChartMetric as _, Point};

    let frame = crate::geographic::GeographicFrame::crs84();
    let model = crate::crs::metric_model(Some("OGC:CRS84")).unwrap();
    let metric = crate::crs::GeodesicMetric::from_model(&model).unwrap();
    let access = || Ok(&metric);
    let context =
        SourceArcContext::new(crate::geometry::TopologyDomain::Chart(frame), Some(&access));
    let run = |parts, op| {
        let mut work = GridWork::new("Chart connected host repair", 500_000);
        GeographicGrid {
            size: (1., 1.),
            origin: (0., 0.),
            context: &context,
            work: &mut work,
        }
        .aggregate(&rows(parts, &[]), op)
        .unwrap()
    };
    let value = |a: [f64; 3], b: [f64; 3], t: f64| {
        let edge = crate::crs::ChartEdge::new(
            Point::new_raw_xy(a[0], a[1]),
            Point::new_raw_xy(b[0], b[1]),
            frame,
        )
        .unwrap();
        let part = metric.chart_edge_interval_length(&edge, 0., t).unwrap();
        let whole = metric.chart_edge_interval_length(&edge, 0., 1.).unwrap();
        a[2] + (b[2] - a[2]) * part / whole
    };
    let expected = f64::midpoint(
        value([0., 70.25, 0.], [90., 78., 80.], 1399. / 3867.),
        value([32., 71., 20.], [35., 82., 90.], 722. / 3867.),
    );
    let location = |shape: &Shape, x, y| {
        let view = crate::geographic::ScalarGeographicView::try_new(frame, shape).unwrap();
        let topo =
            topology::ExactGeographicTopology::from_views_as_set(frame, std::iter::once(view))
                .unwrap();
        topo.locate_point(Point::new_raw_xy(x, y)).unwrap()
    };
    let examine = |line: &Shape, ys: &[(f64, f64)]| {
        let Shape::LineString(line) = line else {
            panic!("expected clipped line: {line:?}")
        };
        let mut p = line.points().collect::<Vec<_>>();
        p.sort_unstable_by(|a, b| a.x.total_cmp(&b.x));
        assert_eq!(p.iter().map(|p| (p.x, p.y)).collect::<Vec<_>>(), ys);
        assert!(p.iter().all(|p| p.m() == Some(100.)));
        let z = p.iter().find(|p| p.x == 33.).unwrap().z().unwrap();
        assert!((z - expected).abs() < 1e-9, "{z} vs {expected}");
        z
    };
    for reverse in [false, true] {
        let cap = parse(if reverse {
            "POLYGON ZM((0 70.25 0 100,-90 70.25 40 100,-180 78 90 100,90 78 80 100,0 70.25 0 100))"
        } else {
            "POLYGON ZM((0 70.25 0 100,90 78 80 100,180 78 90 100,-90 70.25 40 100,0 70.25 0 100))"
        });
        let line = parse(if reverse {
            "LINESTRING ZM(35 82 90 100,32 71 20 100,20.4 71.99 10 100)"
        } else {
            "LINESTRING ZM(20.4 71.99 10 100,32 71 20 100,35 82 90 100)"
        });
        assert_eq!(location(&cap, 20.4, 71.99).area, Loc::Exterior);
        let pair = if reverse {
            vec![line, cap]
        } else {
            vec![cap, line]
        };
        let hit = ready(run(pair.clone(), OverlayOp::Intersection));
        let z = examine(&hit, &[(33., 73.), (35., 82.)]);
        let union = ready(run(pair, OverlayOp::Union));
        let Shape::GeometryCollection(parts) = &union else {
            panic!("cap and repaired exterior line")
        };
        let tail = parts
            .iter()
            .find(|p| matches!(p, Shape::LineString(_)))
            .unwrap();
        assert_eq!(examine(tail, &[(20., 72.), (32., 71.), (33., 73.)]), z);
        let at = location(&union, 20., 72.);
        assert_eq!((at.area, at.geometry), (Loc::Exterior, Loc::Boundary));
        assert_eq!(
            ready(run(
                vec![union, parse("POINT(33 73)")],
                OverlayOp::Intersection
            )),
            parse(&format!("POINT ZM(33 73 {z} 100)"))
        );
    }
}

#[test]
fn chart_grid_keeps_true_seam_crossings_on_connected_lines() {
    use crate::geometry::ChartMetric as _;

    let frame = crate::geographic::GeographicFrame::crs84();
    let model = crate::crs::metric_model(Some("OGC:CRS84")).unwrap();
    let metric = crate::crs::GeodesicMetric::from_model(&model).unwrap();
    let access = || Ok(&metric);
    let context =
        SourceArcContext::new(crate::geometry::TopologyDomain::Chart(frame), Some(&access));
    let run = |parts, op| {
        let mut work = GridWork::new("Chart true seam crossing", 500_000);
        GeographicGrid {
            size: (1., 1.),
            origin: (0., 0.),
            context: &context,
            work: &mut work,
        }
        .aggregate(&rows(parts, &[]), op)
        .unwrap()
    };
    let edge = crate::crs::ChartEdge::new(
        crate::geometry::Point::new_raw_xy(170., 78.),
        crate::geometry::Point::new_raw_xy(-170., 82.),
        frame,
    )
    .unwrap();
    let f = metric.chart_edge_interval_length(&edge, 0., 0.5).unwrap()
        / metric.chart_edge_interval_length(&edge, 0., 1.).unwrap();
    let line_z = 10. + 40. * f;
    let sites = |line: &Shape| {
        let Shape::LineString(line) = line else {
            panic!("expected a clipped line: {line:?}")
        };
        let coords = line.points().collect::<Vec<_>>();
        assert_eq!(coords.len(), 2);
        let seam = coords.iter().find(|p| p.x.abs() == 180.).unwrap();
        let authored = coords.iter().find(|p| p.x.abs() == 170.).unwrap();
        assert_eq!((seam.y, seam.m()), (80., Some(100.)));
        (*seam, *authored)
    };
    for (authored, reversal, cap) in [
        (
            true,
            false,
            "POLYGON ZM((0 70 70 100,90 75 90 100,180 80 100 100,-90 75 110 100,0 70 70 100))",
        ),
        (
            true,
            true,
            "POLYGON ZM((0 70 70 100,-90 75 110 100,-180 80 100 100,90 75 90 100,0 70 70 100))",
        ),
        (
            false,
            false,
            "POLYGON ZM((0 70 70 100,90 75 90 100,170 80 100 100,-170 80 140 100,-90 75 110 100,0 70 70 100))",
        ),
        (
            false,
            true,
            "POLYGON ZM((0 70 70 100,-90 75 110 100,-170 80 140 100,170 80 100 100,90 75 90 100,0 70 70 100))",
        ),
    ] {
        let cap = parse(cap);
        let line = parse(if reversal {
            "LINESTRING ZM(-170 82 50 100,170 78 10 100)"
        } else {
            "LINESTRING ZM(170 78 10 100,-170 82 50 100)"
        });
        let pair = |a, b| if reversal { vec![b, a] } else { vec![a, b] };
        let expected_z = f64::midpoint(line_z, if authored { 100. } else { 120. });
        let clip = ready(run(
            pair(cap.clone(), line.clone()),
            OverlayOp::Intersection,
        ));
        let (seam, last) = sites(&clip);
        assert_eq!(
            (last.x, last.y, last.z(), last.m()),
            (-170., 82., Some(50.), Some(100.))
        );
        assert!(
            (seam.z().unwrap() - expected_z).abs() < 1e-9,
            "{seam:?} vs {expected_z}"
        );
        let union = ready(run(pair(cap.clone(), line), OverlayOp::Union));
        let Shape::GeometryCollection(parts) = &union else {
            panic!("cap and one exterior tail")
        };
        let tail = parts
            .iter()
            .find(|p| matches!(p, Shape::LineString(_)))
            .unwrap();
        let (from, first) = sites(tail);
        assert_eq!(
            (first.x, first.y, first.z(), first.m()),
            (170., 78., Some(10.), Some(100.))
        );
        assert_eq!(from.z(), seam.z());
        let Shape::Polygon(result_cap) = parts
            .iter()
            .find(|p| matches!(p, Shape::Polygon(_)))
            .unwrap()
        else {
            unreachable!()
        };
        assert_eq!(
            result_cap
                .shell()
                .unwrap()
                .coords()
                .points()
                .skip(1)
                .filter(|p| p.x.abs() == 180.)
                .count(),
            1
        );
        for x in [180, -180] {
            let hit = ready(run(
                pair(union.clone(), parse(&format!("POINT({x} 80)"))),
                OverlayOp::Intersection,
            ));
            let Shape::Point(hit) = hit else {
                panic!("both seam spellings refer to one physical crossing")
            };
            assert_eq!(
                (hit.x.abs(), hit.y, hit.z(), hit.m()),
                (180., 80., seam.z(), Some(100.))
            );
        }
        if authored {
            let ordinary = |parts: &[Shape], op| {
                overlay_all_with_metric(
                    parts,
                    crate::geometry::TopologyDomain::Chart(frame),
                    op,
                    crate::geometry::Strictness::Strict,
                    &access,
                )
                .unwrap()
            };
            let i = OverlayOp::Intersection;
            let line = parse("LINESTRING(170 80.25,-170 80.25)");
            let expected = parse("LINESTRING(170 80,-170 80)");
            let original = ordinary(&[cap.clone(), line.clone()], i);
            assert!(ordinary(&[original, line.clone()], OverlayOp::SymmetricDifference).is_empty());
            let drawn = ready(run(pair(cap.clone(), line), i));
            assert!(
                ordinary(&[drawn.clone(), expected], OverlayOp::SymmetricDifference).is_empty(),
                "{drawn:?}"
            );
            for x in [-180, 180] {
                assert_eq!(
                    ordinary(&[drawn.clone(), parse(&format!("POINT({x} 80)"))], i),
                    parse("POINT(-180 80)")
                );
            }
            // The XY line has no fields at its endpoints. On the measured
            // counterpart, the original line midpoint and authored peak
            // each contribute once to the forced boundary station.
            let measured = parse(if reversal {
                "LINESTRING ZM(-170 80.25 50 100,170 80.25 10 100)"
            } else {
                "LINESTRING ZM(170 80.25 10 100,-170 80.25 50 100)"
            });
            let output = ready(run(pair(cap, measured), i));
            for x in [-180, 180] {
                assert_eq!(
                    ordinary(&[output.clone(), parse(&format!("POINT({x} 80)"))], i),
                    parse("POINT ZM(-180 80 65 100)")
                );
            }
        }
    }
}

#[test]
fn chart_grid_hosts_a_detached_sloped_line_across_the_signed_seam() {
    use crate::geometry::relate::Loc;

    let frame = crate::geographic::GeographicFrame::crs84();
    let model = crate::crs::metric_model(Some("OGC:CRS84")).unwrap();
    let metric = crate::crs::GeodesicMetric::from_model(&model).unwrap();
    let access = || Ok(&metric);
    let context =
        SourceArcContext::new(crate::geometry::TopologyDomain::Chart(frame), Some(&access));
    let run = |parts, op| {
        let mut work = GridWork::new("Chart sloped detached winding-cap line", 500_000);
        GeographicGrid {
            size: (1., 1.),
            origin: (0., 0.),
            context: &context,
            work: &mut work,
        }
        .aggregate(&rows(parts, &[]), op)
        .unwrap()
    };
    let locate = |shape: &Shape, x, y| {
        let view = crate::geographic::ScalarGeographicView::try_new(frame, shape).unwrap();
        let chart =
            topology::ExactGeographicTopology::from_views_as_set(frame, std::iter::once(view))
                .unwrap();
        chart
            .locate_point(crate::geometry::Point::new_raw_xy(x, y))
            .unwrap()
            .area
    };
    for reversed in [false, true] {
        let cap = parse(if reversed {
            "POLYGON ZM((0 70 500 700,-90 75 500 700,-180 80 500 700,90 75 500 700,0 70 500 700))"
        } else {
            "POLYGON ZM((0 70 500 700,90 75 500 700,180 80 500 700,-90 75 500 700,0 70 500 700))"
        });
        let line = parse(if reversed {
            "LINESTRING ZM(-175.25 62.25 40 100,175.25 60.25 10 100)"
        } else {
            "LINESTRING ZM(175.25 60.25 10 100,-175.25 62.25 40 100)"
        });
        let operands = |a, b| if reversed { vec![b, a] } else { vec![a, b] };
        assert!(
            ready(run(
                operands(cap.clone(), line.clone()),
                OverlayOp::Intersection
            ))
            .is_empty()
        );
        let union = ready(run(operands(cap.clone(), line), OverlayOp::Union));
        let Shape::GeometryCollection(parts) = &union else {
            panic!("cap and independent line")
        };
        let line = parts
            .iter()
            .find_map(|part| {
                if let Shape::LineString(line) = part {
                    Some(line)
                } else {
                    None
                }
            })
            .unwrap();
        let mut records = line
            .points()
            .map(|p| (p.x, p.y, p.z(), p.m()))
            .collect::<Vec<_>>();
        records.sort_unstable_by(|a, b| a.0.total_cmp(&b.0));
        assert_eq!(records, [
            (-175., 62., Some(40.), Some(100.)),
            (175., 60., Some(10.), Some(100.))
        ]);
        assert_eq!(locate(&union, 180., 61.), Loc::Exterior);
        assert_eq!(
            ready(run(
                operands(union, parse("POINT(-175 62)")),
                OverlayOp::Intersection
            )),
            parse("POINT ZM(-175 62 40 100)")
        );
        // The original and staged contacts are (144,78), (-144,78),
        // with original directed parameters 1/10 and 9/10 eastbound.
        assert_eq!(locate(&cap, 135., 78.), Loc::Interior);
        assert_eq!(locate(&cap, -135., 78.), Loc::Interior);
        assert_eq!(locate(&cap, 180., 78.), Loc::Exterior);
        let line = parse(if reversed {
            "LINESTRING ZM(-135 78 50 700,135 78 10 700)"
        } else {
            "LINESTRING ZM(135 78 10 700,-135 78 50 700)"
        });
        let runs = |shape: &Shape| {
            let mut out = Vec::new();
            shape
                .try_for_each_component(&mut |part| -> crate::error::Result<()> {
                    if let crate::geometry::Component::LineString(line) = part {
                        let mut records = line
                            .points()
                            .map(|p| (p.x, p.y, p.z(), p.m()))
                            .collect::<Vec<_>>();
                        records.sort_unstable_by(|a, b| a.0.total_cmp(&b.0));
                        out.push(records);
                    }
                    Ok(())
                })
                .unwrap();
            out.sort_unstable_by(|a, b| a[0].0.total_cmp(&b[0].0));
            out
        };
        let hit = ready(run(
            operands(cap.clone(), line.clone()),
            OverlayOp::Intersection,
        ));
        assert_eq!(runs(&hit), [
            vec![
                (-144., 78., Some(273.), Some(700.)),
                (-135., 78., Some(50.), Some(700.))
            ],
            vec![
                (135., 78., Some(10.), Some(700.)),
                (144., 78., Some(257.), Some(700.))
            ],
        ]);
        let crossed = ready(run(operands(cap.clone(), line), OverlayOp::Union));
        assert_eq!(runs(&crossed), [vec![
            (-144., 78., Some(273.), Some(700.)),
            (144., 78., Some(257.), Some(700.))
        ]]);
        assert_eq!(
            ready(run(
                operands(crossed, parse("POINT(144 78)")),
                OverlayOp::Intersection
            )),
            parse("POINT ZM(144 78 257 700)")
        );
        let ordinary = |parts: &[Shape], op| {
            overlay_all_with_metric(
                parts,
                crate::geometry::TopologyDomain::Chart(frame),
                op,
                crate::geometry::Strictness::Strict,
                &access,
            )
            .unwrap()
        };
        let original_line = parse("LINESTRING(135 80.25,-135 80.25)");
        let fixed_line = parse("LINESTRING(135 80,-135 80)");
        let intersection = ordinary(
            &[original_line.clone(), cap.clone()],
            OverlayOp::Intersection,
        );
        assert!(
            ordinary(
                &[intersection, original_line],
                OverlayOp::SymmetricDifference
            )
            .is_empty()
        );
        assert!(ordinary(&[fixed_line.clone(), cap.clone()], OverlayOp::Difference).is_empty());
        let fixed = ordinary(&[fixed_line, cap.clone()], OverlayOp::Intersection);
        for x in [-180, 180] {
            assert_eq!(locate(&cap, f64::from(x), 80.25), Loc::Interior);
            assert_eq!(locate(&cap, f64::from(x), 80.), Loc::Boundary);
            assert!(
                !ordinary(
                    &[fixed.clone(), parse(&format!("POINT({x} 80)"))],
                    OverlayOp::Intersection
                )
                .is_empty()
            );
        }
        for y in [80.25_f64, 80., 81.] {
            let line = parse(&if reversed {
                format!("LINESTRING ZM(-135 {y} 50 700,135 {y} 10 700)")
            } else {
                format!("LINESTRING ZM(135 {y} 10 700,-135 {y} 50 700)")
            });
            let hit = ready(run(
                operands(cap.clone(), line.clone()),
                OverlayOp::Intersection,
            ));
            assert!(
                runs(&hit)
                    .iter()
                    .flatten()
                    .any(|p| *p == (135., y.round(), Some(10.), Some(700.)))
            );
            assert!(
                runs(&hit)
                    .iter()
                    .flatten()
                    .any(|p| *p == (-135., y.round(), Some(50.), Some(700.)))
            );
            let union = ready(run(operands(cap.clone(), line.clone()), OverlayOp::Union));
            assert!(matches!(union, Shape::Polygon(_)));
            assert!(ready(run(vec![line, cap.clone()], OverlayOp::Difference)).is_empty());
            for x in [-180, 180] {
                let point = parse(&format!("POINT({x} {})", y.round()));
                let Shape::Point(read) =
                    ordinary(&[hit.clone(), point.clone()], OverlayOp::Intersection)
                else {
                    panic!("line must re-enter through both aliases")
                };
                assert!(
                    (read.z().unwrap() - if y == 81. { 30. } else { 265. }).abs() < 1e-10,
                    "{y}: {read:?}"
                );
                assert_eq!(read.m(), Some(700.));
                if y != 81. {
                    assert_eq!(
                        ordinary(&[union.clone(), point], OverlayOp::Intersection),
                        Shape::Point(read)
                    );
                }
            }
        }
    }
    // The unique largest port gap is (5,85). The native cut at 45
    // crosses the detached line, while the signed seam does not.
    let cap = parse("POLYGON((0 70,90 75,135 77.5,180 80,-135 77.5,-90 75,-45 72.5,0 70))");
    let line = parse("LINESTRING ZM(5.25 60.25 10 100,84.75 63.25 40 100)");
    let union = ready(run(vec![cap, line], OverlayOp::Union));
    let Shape::GeometryCollection(parts) = &union else {
        panic!("detached line crossing the computational cut")
    };
    let line = parts
        .iter()
        .find_map(|part| {
            if let Shape::LineString(line) = part {
                Some(line)
            } else {
                None
            }
        })
        .unwrap();
    assert_eq!(line.points().count(), 2);
    assert_eq!(
        ready(run(
            vec![union, parse("POINT(85 63)")],
            OverlayOp::Intersection
        )),
        parse("POINT ZM(85 63 40 100)")
    );
    // Dense authored ports outside the tested interval force the native
    // computational cut through a genuinely connected line, not its rim contact.
    let cap = parse(
        "POLYGON((0 75,90 75,105 75,120 75,135 75,150 75,165 75,180 75,-165 75,-150 75,-135 75,-120 75,-105 75,-90 75,-75 75,-60 75,-45 75,-30 75,-15 75,0 75))",
    );
    let clip = ready(run(
        vec![cap, parse("LINESTRING(5 70,85 80)")],
        OverlayOp::Intersection,
    ));
    let Shape::LineString(line) = clip else {
        panic!("one connected clipped interval")
    };
    let mut coords = line.points().map(|p| (p.x, p.y)).collect::<Vec<_>>();
    coords.sort_unstable_by(|a, b| a.0.total_cmp(&b.0));
    assert_eq!(coords, [(45., 75.), (85., 80.)]);
}

#[test]
fn chart_grid_preserves_detached_and_crossing_meridian_polylines() {
    use crate::geometry::ChartMetric as _;

    let frame = crate::geographic::GeographicFrame::crs84();
    let model = crate::crs::metric_model(Some("OGC:CRS84")).unwrap();
    let metric = crate::crs::GeodesicMetric::from_model(&model).unwrap();
    let access = || Ok(&metric);
    let context =
        SourceArcContext::new(crate::geometry::TopologyDomain::Chart(frame), Some(&access));
    let run = |parts, op| {
        let mut work = GridWork::new("periodic meridian source path", 500_000);
        GeographicGrid {
            size: (1., 1.),
            origin: (0., 0.),
            context: &context,
            work: &mut work,
        }
        .aggregate(&rows(parts, &[]), op)
        .unwrap()
    };
    let line_values = |shape: &Shape| {
        let Shape::LineString(line) = shape else {
            panic!("expected one meridian: {shape:?}")
        };
        let mut records = line
            .points()
            .map(|p| {
                assert_eq!((p.x, p.m()), (36., Some(100.)));
                (p.y, p.z().unwrap())
            })
            .collect::<Vec<_>>();
        records.sort_unstable_by(|a, b| a.0.total_cmp(&b.0));
        records
    };
    // The shared station is exactly halfway on the original forward
    // occurrence in Chart coordinates. Z uses ellipsoidal arclength
    // on that original occurrence, not latitude or the drafted line.
    let edge = crate::crs::ChartEdge::new(
        crate::geometry::Point::new_raw_xy(36.25, 65.25),
        crate::geometry::Point::new_raw_xy(36.25, 69.25),
        frame,
    )
    .unwrap();
    let fraction = metric.chart_edge_interval_length(&edge, 0., 0.5).unwrap()
        / metric.chart_edge_interval_length(&edge, 0., 1.).unwrap();
    let retrace_z = (70. + 10. + 40. * fraction) / 2.;
    for reverse in [false, true] {
        let cap = parse(if reverse {
            "POLYGON ZM((0 70 10 100,-90 75 10 100,-180 80 10 100,90 75 10 100,0 70 10 100))"
        } else {
            "POLYGON ZM((0 70 10 100,90 75 10 100,180 80 10 100,-90 75 10 100,0 70 10 100))"
        });
        let operands = |a: Shape, b: Shape| if reverse { vec![b, a] } else { vec![a, b] };
        for (path, expected) in [
            (
                if reverse {
                    "LINESTRING ZM(36.25 69.25 40 100,36.25 67.25 70 100,36.25 65.25 10 100)"
                } else {
                    "LINESTRING ZM(36.25 65.25 10 100,36.25 67.25 70 100,36.25 69.25 40 100)"
                },
                [(65., 10.), (67., 70.), (69., 40.)],
            ),
            (
                if reverse {
                    "LINESTRING ZM(36.25 67.25 70 100,36.25 69.25 50 100,36.25 65.25 10 100)"
                } else {
                    "LINESTRING ZM(36.25 65.25 10 100,36.25 69.25 50 100,36.25 67.25 70 100)"
                },
                [(65., 10.), (67., retrace_z), (69., 50.)],
            ),
        ] {
            let pair = operands(cap.clone(), parse(path));
            assert!(ready(run(pair.clone(), OverlayOp::Intersection)).is_empty());
            let union = ready(run(pair, OverlayOp::Union));
            let Shape::GeometryCollection(parts) = &union else {
                panic!("the detached line survives with the cap")
            };
            let line = parts
                .iter()
                .find(|s| matches!(s, Shape::LineString(_)))
                .unwrap();
            let records = line_values(line);
            assert_eq!(records.len(), expected.len());
            for ((y, z), (expected_y, expected_z)) in records.iter().zip(expected) {
                assert_eq!(*y, expected_y);
                assert!(
                    (z - expected_z).abs() < 1e-10,
                    "{records:?} vs {expected:?}"
                );
            }
            assert_eq!(
                ready(run(
                    operands(union, parse("POINT(36 67)")),
                    OverlayOp::Intersection
                )),
                parse(&format!("POINT ZM(36 67 {} 100)", records[1].1))
            );
        }
        let crossing = parse(if reverse {
            "LINESTRING ZM(36 79 28 100,36 76 22 100,36 72 14 100,36 65 0 100)"
        } else {
            "LINESTRING ZM(36 65 0 100,36 72 14 100,36 76 22 100,36 79 28 100)"
        });
        let selected = ready(run(operands(cap, crossing), OverlayOp::Intersection));
        assert_eq!(line_values(&selected), [(72., 12.), (76., 22.), (79., 28.)]);
    }
}

#[test]
fn chart_grid_strict_wire_pin_beside_a_genuine_crossing() {
    use crate::geometry::{ChartMetric as _, Point, Strictness, TopologyDomain};
    let domain = TopologyDomain::Chart(crate::geographic::GeographicFrame::crs84());
    let belt = parse("POLYGON((0 70,90 75,180 80,-90 75,0 70),(0 81,-90 82,-180 84,90 86,0 81))");
    let backed = parse(
        "POLYGON((0 70,36 72,90 75,180 80,-90 75,0 70),(0 81,-90 82,-180 84,90 86,9 82,0 81))",
    );
    let wire = parse("LINESTRING(36 68,36 82.75)");
    let image = parse("LINESTRING(36 68,36 72,36 83)");
    let ordinary =
        |a, b| overlay_all(&[a, b], domain, OverlayOp::Intersection, Strictness::Strict).unwrap();
    assert_eq!(ordinary(belt, wire), parse("LINESTRING(36 72,36 82.75)"));
    assert_eq!(
        ordinary(backed.clone(), image),
        parse("LINESTRING(36 72,36 83)")
    );
    let view = crate::geographic::ScalarGeographicView::try_new(
        crate::geographic::GeographicFrame::crs84(),
        &backed,
    )
    .unwrap();
    let native = topology::ExactGeographicTopology::from_views(
        crate::geographic::GeographicFrame::crs84(),
        std::iter::once(view),
    )
    .unwrap();
    assert_eq!(
        native
            .locate_point(crate::geometry::Point::new_raw_xy(36., 83.))
            .unwrap()
            .area,
        relate::Loc::Interior
    );
    let model = crate::crs::metric_model(Some("OGC:CRS84")).unwrap();
    let metric = crate::crs::GeodesicMetric::from_model(&model).unwrap();
    let access = || Ok(&metric);
    let context = SourceArcContext::new(domain, Some(&access));
    let belt = parse(
        "POLYGON ZM((0 70 20 100,90 75 20 100,180 80 20 100,-90 75 20 100,0 70 20 100),(0 81 60 200,-90 82 60 200,-180 84 60 200,90 86 60 200,0 81 60 200))",
    );
    let wire = parse("LINESTRING ZM(36 68 100 100,36 82.75 159 100)");
    let run = |op, limit| {
        let mut work = GridWork::new("Chart strict wire pin beside original crossing", limit);
        GeographicGrid {
            size: (1., 1.),
            origin: (0., 0.),
            context: &context,
            work: &mut work,
        }
        .aggregate(&rows(vec![belt.clone(), wire.clone()], &[]), op)
    };
    let read = |shape, probe| {
        overlay_all_with_metric(
            &[shape, parse(probe)],
            domain,
            OverlayOp::Intersection,
            Strictness::Strict,
            &access,
        )
        .unwrap()
    };
    let inside = ready(run(OverlayOp::Intersection, 500_000).unwrap());
    let arc = crate::crs::ChartEdge::new(
        Point::new_raw_xy(36., 68.),
        Point::new_raw_xy(36., 82.75),
        crate::geographic::GeographicFrame::crs84(),
    )
    .unwrap();
    let f = metric
        .chart_edge_interval_length(&arc, 0., 16. / 59.)
        .unwrap()
        / metric.chart_edge_interval_length(&arc, 0., 1.).unwrap();
    let expected_z = (20. + 100. + 59. * f) / 2.;
    let Shape::Point(hit) = read(inside.clone(), "POINT(36 72)") else {
        panic!("missing genuine lower crossing");
    };
    assert!(
        (hit.z().unwrap() - expected_z).abs() < 1e-8,
        "{hit:?} expected Z {expected_z}"
    );
    assert_eq!(hit.m(), Some(100.));
    assert_eq!(
        read(inside, "POINT(36 83)"),
        parse("POINT ZM(36 83 159 100)")
    );
    let union = ready(run(OverlayOp::Union, 500_000).unwrap());
    assert_eq!(
        read(union.clone(), "POINT(36 68)"),
        parse("POINT ZM(36 68 100 100)")
    );
    let Shape::GeometryCollection(parts) = &union else {
        panic!("belt and exterior lower tail")
    };
    assert_eq!(parts.len(), 2);
    let area = parts
        .iter()
        .find(|s| matches!(s, Shape::Polygon(_)))
        .unwrap();
    let frame = crate::geographic::GeographicFrame::crs84();
    let view = crate::geographic::ScalarGeographicView::try_new(frame, area).unwrap();
    let reviewed =
        topology::ExactGeographicTopology::from_views(frame, std::iter::once(view)).unwrap();
    assert_eq!(
        reviewed
            .locate_point(crate::geometry::Point::new_raw_xy(36., 72.))
            .unwrap()
            .area,
        relate::Loc::Boundary
    );
    assert_eq!(
        reviewed
            .locate_point(crate::geometry::Point::new_raw_xy(36., 83.))
            .unwrap()
            .area,
        relate::Loc::Interior
    );
    assert_eq!(
        read(area.clone(), "POINT(9 82)"),
        parse("POINT ZM(9 82 60 200)")
    );
    assert!(matches!(
        run(OverlayOp::Union, 40).unwrap_err().kind(),
        crate::error::ErrorKind::Geometry(GeometryErrorKind::GeographicGridWorkLimit { .. })
    ));
}

#[test]
fn chart_grid_selects_a_transverse_periodic_meridian_and_its_tails() {
    use crate::geometry::relate::Loc;
    let frame = crate::geographic::GeographicFrame::crs84();
    let model = crate::crs::metric_model(Some("OGC:CRS84")).unwrap();
    let metric = crate::crs::GeodesicMetric::from_model(&model).unwrap();
    let access = || Ok(&metric);
    let context =
        SourceArcContext::new(crate::geometry::TopologyDomain::Chart(frame), Some(&access));
    let outer = "POLYGON((0 70,90 75,180 80,-90 75,0 70))";
    let reverse = "POLYGON((0 70,-90 75,180 80,90 75,0 70))";
    let inner = "POLYGON((0 81,90 86,180 84,-90 82,0 81))";
    let run = |shapes, op, budget| {
        let input = rows(shapes, &[]);
        let mut work = GridWork::new("Chart transverse period meridian", budget);
        GeographicGrid {
            size: (1.0, 1.0),
            origin: (0.0, 0.0),
            context: &context,
            work: &mut work,
        }
        .aggregate(&input, op)
    };
    let choose = |shapes, op| ready(run(shapes, op, 500_000).unwrap());
    let levels = |line: &crate::geometry::LineSeq| {
        let mut ys = line
            .points()
            .map(|p| {
                assert_eq!(p.x, 36.0);
                p.y
            })
            .collect::<Vec<_>>();
        ys.sort_unstable_by(f64::total_cmp);
        ys
    };
    let assert_middle = |shape: &Shape| {
        let Shape::LineString(line) = shape else {
            panic!("expected the inside interval: {shape:?}");
        };
        assert_eq!(levels(line), [72.0, 83.0]);
    };
    for (shell, word, swap) in [
        (outer, "LINESTRING(36 68,36 88)", false),
        (reverse, "LINESTRING(36 88,36 68)", true),
    ] {
        let belt = choose(vec![parse(shell), parse(inner)], OverlayOp::Difference);
        let mut operands = vec![belt.clone(), parse(word)];
        if swap {
            operands.swap(0, 1);
        }
        let middle = choose(operands.clone(), OverlayOp::Intersection);
        assert_middle(&middle);
        let union = choose(operands, OverlayOp::Union);
        let Shape::GeometryCollection(parts) = &union else {
            panic!("expected belt plus exposed tails: {union:?}");
        };
        let mut tails = Vec::new();
        let mut area = None;
        for part in parts {
            match part {
                Shape::LineString(seq) => tails.push(levels(seq)),
                Shape::MultiLineString(lines) => tails.extend(lines.iter().map(levels)),
                Shape::Polygon(region) => {
                    assert!(area.replace(part).is_none());
                    assert_eq!(region.holes().len(), 1);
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
        assert_eq!(tails, [vec![68.0, 72.0], vec![83.0, 88.0]]);
        let area = area.expect("one belt");
        assert_middle(&choose(vec![area.clone(), middle], OverlayOp::Intersection));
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
        let probes = parse("MULTIPOINT((36 70),(36 76),(36 86),(37 70),(37 86))");
        let mut shuffled = parts.iter().cloned().collect::<Vec<_>>();
        shuffled.reverse();
        let shuffled = Shape::geometry_collection(shuffled).unwrap();
        for operands in [[union.clone(), probes.clone()], [probes.clone(), shuffled]] {
            // The intact union is one Boolean row; selecting its
            // leaves separately would drop each independent probe.
            let hit = choose(Vec::from(operands), OverlayOp::Intersection);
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
        let round_trip = choose(vec![union.clone()], OverlayOp::Union);
        let Shape::GeometryCollection(parts) = round_trip else {
            panic!("mixed row lost tails on round trip");
        };
        let mut reentered_tails = Vec::new();
        let mut belt_count = 0;
        for part in &parts {
            match part {
                Shape::LineString(seq) => reentered_tails.push(levels(seq)),
                Shape::MultiLineString(lines) => reentered_tails.extend(lines.iter().map(levels)),
                Shape::Polygon(region) => {
                    assert_eq!(region.holes().len(), 1);
                    belt_count += 1;
                },
                Shape::Point(_)
                | Shape::MultiPoint(_)
                | Shape::MultiPolygon(_)
                | Shape::GeometryCollection(_)
                | Shape::Empty(..) => panic!("unexpected mixed row member: {part:?}"),
                Shape::Extended(_) => unreachable!("test fixtures hold simple features only"),
            }
        }
        reentered_tails.sort_unstable_by(|a, b| a[0].total_cmp(&b[0]));
        assert_eq!(belt_count, 1);
        assert_eq!(reentered_tails, tails);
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
                crate::geometry::TopologyDomain::Chart(frame),
                OverlayOp::Intersection,
                crate::geometry::Strictness::Strict,
            )
            .unwrap()
        };
        let Shape::Polygon(region) = area else {
            unreachable!()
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
                choose(
                    vec![candidate.clone(), probes.clone()],
                    OverlayOp::Intersection
                ),
                ordinary(&[oracle, probes.clone()])
            );
            let published = choose(vec![candidate, contact.clone()], OverlayOp::Union);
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
        let result = choose(vec![inward, probes.clone()], OverlayOp::Intersection);
        let Shape::MultiPoint(points) = result else {
            panic!("lower tail and belt probes only")
        };
        let mut hits = points.points().map(|p| (p.x, p.y)).collect::<Vec<_>>();
        hits.sort_unstable_by(|a, b| a.1.total_cmp(&b.1));
        assert_eq!(hits, [(36., 70.), (36., 76.)]);
        assert!(matches!(
            run(vec![union, probes], OverlayOp::Intersection, 40)
                .unwrap_err()
                .kind(),
            crate::error::ErrorKind::Geometry(
                crate::geometry::GeometryErrorKind::GeographicGridWorkLimit { .. }
            )
        ));
        let near = parse("LINESTRING(36 68,36 82.75)");
        // The snapped top endpoint is covered without becoming a
        // crossing; only the lower rim retains the original crossing.
        assert_middle(&choose(vec![belt.clone(), near], OverlayOp::Intersection));
        assert!(matches!(
            run(vec![belt, parse(word)], OverlayOp::Intersection, 40)
                .unwrap_err()
                .kind(),
            crate::error::ErrorKind::Geometry(
                crate::geometry::GeometryErrorKind::GeographicGridWorkLimit { .. }
            )
        ));
    }
}

#[test]
fn chart_grid_routes_a_periodic_boundary_through_its_original_point() {
    use crate::geometry::{Strictness, TopologyDomain};
    let frame = crate::geographic::GeographicFrame::crs84();
    let domain = TopologyDomain::Chart(frame);
    let model = crate::crs::metric_model(Some("OGC:CRS84")).unwrap();
    let metric = crate::crs::GeodesicMetric::from_model(&model).unwrap();
    let access = || Ok(&metric);
    let context = SourceArcContext::new(domain, Some(&access));
    let outer = "POLYGON((0 70.375,90 75.625,180 80,-90 75,0 70.375))";
    let reverse = "POLYGON((0 70.375,-90 75,180 80,90 75.625,0 70.375))";
    let inner = "POLYGON((0 81,90 82,180 84,-90 82,0 81))";
    let p = parse("POINT(67.5 74.3125)");
    let literal = parse("POINT(68 74)");
    let detached = parse("POINT(67.5 74.25)");
    let independent = parse("POINT(45 73)");
    let run = |shapes, op, budget| {
        let input = rows(shapes, &[]);
        let mut work = GridWork::new("Chart off-chord original incidence", budget);
        GeographicGrid {
            size: (1.0, 1.0),
            origin: (0.0, 0.0),
            context: &context,
            work: &mut work,
        }
        .aggregate(&input, op)
    };
    let choose = |shapes, op| ready(run(shapes, op, 500_000).unwrap());
    let ordinary =
        |shapes: &[Shape], op| overlay_all(shapes, domain, op, Strictness::Strict).unwrap();
    let contains_site = |shape: &Shape| {
        let Shape::Polygon(region) = shape else {
            panic!("expected only the selected area: {shape:?}");
        };
        std::iter::once(region.shell().unwrap())
            .chain(region.holes())
            .flat_map(|r| r.coords().points())
            .any(|q| Shape::Point(q) == literal)
    };
    for source in [outer, reverse] {
        let cap = parse(source);
        assert_eq!(
            ordinary(&[cap.clone(), p.clone()], OverlayOp::Intersection),
            p
        );
        assert_eq!(
            choose(vec![cap.clone(), p.clone()], OverlayOp::Intersection),
            literal
        );
        let marked = choose(vec![p.clone(), cap.clone()], OverlayOp::Union);
        assert!(contains_site(&marked));
        assert_eq!(
            choose(
                vec![marked.clone(), literal.clone()],
                OverlayOp::Intersection
            ),
            literal
        );
        let belt = choose(vec![marked, parse(inner)], OverlayOp::Difference);
        assert!(contains_site(&belt));
        assert_eq!(
            choose(vec![belt, literal.clone()], OverlayOp::Intersection),
            literal
        );
        // A different source contact that already lands on the chord
        // must not inherit the off-chord station from the other input.
        assert_eq!(
            choose(
                vec![cap.clone(), independent.clone()],
                OverlayOp::Intersection
            ),
            independent
        );
        assert!(!contains_site(&choose(
            vec![cap.clone(), independent.clone()],
            OverlayOp::Union
        )));
        // Same snapped literal as the true point, but the original
        // point is detached and must not pull the boundary south.
        assert!(ordinary(&[cap.clone(), detached.clone()], OverlayOp::Intersection).is_empty());
        assert!(choose(vec![cap.clone(), detached.clone()], OverlayOp::Intersection).is_empty());
        let union = choose(vec![cap, detached.clone()], OverlayOp::Union);
        let view = crate::geographic::ScalarGeographicView::try_new(frame, &union).unwrap();
        let chart =
            topology::ExactGeographicTopology::from_views(frame, std::iter::once(view)).unwrap();
        let at = chart
            .locate_point(crate::geometry::Point::new_raw_xy(68.0, 74.0))
            .unwrap();
        assert_eq!(at.area, relate::Loc::Exterior);
        assert_eq!(at.geometry, relate::Loc::Interior);
    }
    assert!(matches!(
        run(vec![parse(outer), p], OverlayOp::Intersection, 40)
            .unwrap_err()
            .kind(),
        crate::error::ErrorKind::Geometry(
            crate::geometry::GeometryErrorKind::GeographicGridWorkLimit { .. }
        )
    ));
}

#[test]
fn chart_grid_retains_only_point_backed_periodic_edge_splits() {
    use crate::geometry::relate::Loc;
    use crate::geometry::{Point, Strictness, TopologyDomain};
    let frame = crate::geographic::GeographicFrame::crs84();
    let domain = TopologyDomain::Chart(frame);
    let model = crate::crs::metric_model(Some("OGC:CRS84")).unwrap();
    let metric = crate::crs::GeodesicMetric::from_model(&model).unwrap();
    let access = || Ok(&metric);
    let context = SourceArcContext::new(domain, Some(&access));
    let outer = "POLYGON((0 70,90 75,180 80,-90 75,0 70))";
    let reverse = "POLYGON((0 70,-90 75,180 80,90 75,0 70))";
    let inner = "POLYGON((0 81,90 82,180 84,-90 82,0 81))";
    let run = |shapes, op, budget| {
        let input = rows(shapes, &[]);
        let mut work = GridWork::new("Chart periodic point splits", budget);
        GeographicGrid {
            size: (1.0, 1.0),
            origin: (0.0, 0.0),
            context: &context,
            work: &mut work,
        }
        .aggregate(&input, op)
    };
    let choose = |shapes, op| ready(run(shapes, op, 500_000).unwrap());
    let p = Point::new_raw_xy(36.0, 72.0);
    let point = Shape::Point(p);
    let other = parse("POINT(126 77)");
    let coincides_only_after_snap = parse("POINT(36 72.25)");
    let unrelated_no_proof = parse("POINT(126 77.25)");
    let ordinary = overlay_all(
        &[parse(outer), parse(inner)],
        domain,
        OverlayOp::Difference,
        Strictness::Strict,
    )
    .unwrap();
    let view = crate::geographic::ScalarGeographicView::try_new(frame, &ordinary).unwrap();
    let oracle =
        topology::ExactGeographicTopology::from_views(frame, std::iter::once(view)).unwrap();
    assert_eq!(oracle.locate_point(p).unwrap().area, Loc::Boundary);
    assert_eq!(
        oracle
            .locate_point(crate::geometry::Point::new_raw_xy(36.0, 72.25))
            .unwrap()
            .area,
        Loc::Interior
    );
    // This is a distinct strict point-host repair, not authority to
    // identify the independently authored point with the rim. The
    // original lower carrier visits (8,70); its backed word places the
    // snapped point strictly inside with no new boundary incidence.
    let backed =
        parse("POLYGON((0 70,8 70,90 75,180 80,-90 75,0 70),(0 81,-90 82,-180 84,90 82,0 81))");
    let view = crate::geographic::ScalarGeographicView::try_new(frame, &backed).unwrap();
    let backed_topology =
        topology::ExactGeographicTopology::from_views(frame, std::iter::once(view)).unwrap();
    assert_eq!(backed_topology.locate_point(p).unwrap().area, Loc::Interior);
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
    let has_station = |shape: &Shape| {
        let Shape::Polygon(region) = shape else {
            panic!("expected one belt: {shape:?}");
        };
        assert_eq!(region.holes().len(), 1);
        std::iter::once(region.shell().unwrap())
            .chain(region.holes())
            .flat_map(|r| r.coords().points())
            .any(|q| q == p)
    };
    for source in [outer, reverse] {
        assert_eq!(
            choose(vec![parse(source), point.clone()], OverlayOp::Intersection),
            point
        );
        let belt = choose(vec![parse(source), parse(inner)], OverlayOp::Difference);
        assert!(!has_station(&belt));
        assert_eq!(
            choose(vec![point.clone(), belt.clone()], OverlayOp::Intersection),
            point
        );
        let marked = choose(vec![belt.clone(), point.clone()], OverlayOp::Union);
        assert!(has_station(&marked));
        assert_eq!(
            choose(vec![marked, point.clone()], OverlayOp::Intersection),
            point
        );
        assert!(has_station(&choose(
            vec![belt.clone(), point.clone(), other.clone()],
            OverlayOp::Union
        )));
        assert_eq!(
            choose(
                vec![belt.clone(), coincides_only_after_snap.clone()],
                OverlayOp::Intersection
            ),
            point
        );
        let strict = choose(
            vec![belt.clone(), coincides_only_after_snap.clone()],
            OverlayOp::Union,
        );
        assert!(!has_station(&strict));
        let view = crate::geographic::ScalarGeographicView::try_new(frame, &strict).unwrap();
        let read =
            topology::ExactGeographicTopology::from_views(frame, std::iter::once(view)).unwrap();
        assert_eq!(read.locate_point(p).unwrap().area, Loc::Interior);
        // The east root is originally interior, whereas the west root
        // really is on the carrier. A backed east-only bend can retain
        // both memberships without treating the east root as a station.
        let east = Point::new_raw_xy(126., 77.);
        assert_eq!(
            oracle
                .locate_point(Point::new_raw_xy(126., 77.25))
                .unwrap()
                .area,
            Loc::Interior
        );
        assert_eq!(oracle.locate_point(east).unwrap().area, Loc::Boundary);
        let backed = parse(
            "POLYGON((0 70,36 72,90 75,91 75,180 80,-90 75,0 70),(0 81,-90 82,-180 84,90 82,0 81))",
        );
        let check = |shape| {
            assert!(has_station(shape));
            let view = crate::geographic::ScalarGeographicView::try_new(frame, shape).unwrap();
            let reader =
                topology::ExactGeographicTopology::from_views(frame, std::iter::once(view))
                    .unwrap();
            assert_eq!(reader.locate_point(p).unwrap().area, Loc::Boundary);
            assert_eq!(reader.locate_point(east).unwrap().area, Loc::Interior);
        };
        check(&backed);
        let selected = run(
            vec![belt.clone(), point.clone(), unrelated_no_proof.clone()],
            OverlayOp::Union,
            500_000,
        )
        .unwrap();
        assert!(matches!(selected, GridOutcome::Ready(_)), "{selected:?}");
        check(&ready(selected));
        assert_eq!(
            choose(
                vec![belt, unrelated_no_proof.clone()],
                OverlayOp::Intersection
            ),
            parse("POINT(126 77)")
        );
    }
    let measured = parse(
        "POLYGON ZM((0 70 11 100,90 75 11 100,180 80 11 100,-90 75 11 100,0 70 11 100),(0 81 22 200,-90 82 22 200,-180 84 22 200,90 82 22 200,0 81 22 200))",
    );
    let mark = parse("POINT ZM(36 72.25 777 600)");
    let retained = parse("POINT ZM(36 72 777 600)");
    assert_eq!(
        choose(
            vec![measured.clone(), mark.clone()],
            OverlayOp::Intersection
        ),
        retained
    );
    let drawn = choose(vec![measured, mark], OverlayOp::Union);
    assert!(!has_station(&drawn));
    let read = |probe| {
        overlay_all_with_metric(
            &[drawn.clone(), parse(probe)],
            domain,
            OverlayOp::Intersection,
            Strictness::Lenient,
            &access,
        )
        .unwrap()
    };
    assert_eq!(read("POINT(1 70)"), parse("POINT ZM(1 70 11 100)"));
    let view = crate::geographic::ScalarGeographicView::try_new(frame, &drawn).unwrap();
    let topology =
        topology::ExactGeographicTopology::from_views(frame, std::iter::once(view)).unwrap();
    assert_eq!(topology.locate_point(p).unwrap().area, Loc::Interior);

    assert!(matches!(
        run(vec![parse(outer), point], OverlayOp::Intersection, 40)
            .unwrap_err()
            .kind(),
        crate::error::ErrorKind::Geometry(
            crate::geometry::GeometryErrorKind::GeographicGridWorkLimit { .. }
        )
    ));
}

#[test]
fn chart_grid_certifies_periodic_order_at_unequal_longitude_breakpoints() {
    use crate::geometry::relate::Loc;
    use crate::geometry::{Strictness, TopologyDomain};
    let frame = crate::geographic::GeographicFrame::crs84();
    let domain = TopologyDomain::Chart(frame);
    let model = crate::crs::metric_model(Some("OGC:CRS84")).unwrap();
    let metric = crate::crs::GeodesicMetric::from_model(&model).unwrap();
    let access = || Ok(&metric);
    let context = SourceArcContext::new(domain, Some(&access));
    let lower = "POLYGON((0 70,90 77,180 80,-90 75,0 70))";
    let upper = "POLYGON((0 72,45 76,90 79,180 82,-90 77,0 72))";
    let reversed_lower = "POLYGON((0 70,-90 75,-180 80,90 77,0 70))";
    let reversed_upper = "POLYGON((0 72,-90 77,-180 82,90 79,45 76,0 72))";
    let run = |shapes, op, budget| {
        let input = rows(shapes, &[]);
        let mut work = GridWork::new("Chart pointwise periodic order", budget);
        GeographicGrid {
            size: (1.0, 1.0),
            origin: (0.0, 0.0),
            context: &context,
            work: &mut work,
        }
        .aggregate(&input, op)
    };
    let select = |shapes, op| ready(run(shapes, op, 500_000).unwrap());
    let locate = |shape: &Shape, point| {
        let view = crate::geographic::ScalarGeographicView::try_new(frame, shape).unwrap();
        topology::ExactGeographicTopology::from_views(frame, std::iter::once(view))
            .unwrap()
            .locate_point(point)
            .unwrap()
            .area
    };
    for (lower, upper) in [(lower, upper), (reversed_lower, reversed_upper)] {
        let operands = vec![parse(lower), parse(upper)];
        let source =
            overlay_all(&operands, domain, OverlayOp::Difference, Strictness::Strict).unwrap();
        let result = select(operands, OverlayOp::Difference);
        let Shape::Polygon(belt) = &result else {
            panic!("expected periodic belt: {result:?}");
        };
        assert_eq!(belt.holes().len(), 1);
        let mut stations = std::iter::once(belt.shell().unwrap())
            .chain(belt.holes())
            .map(|r| {
                let coords = r.coords().points().skip(1).collect::<Vec<_>>();
                assert!(
                    coords
                        .iter()
                        .all(|p| p.x == p.x.round() && p.y == p.y.round())
                );
                coords.len()
            })
            .collect::<Vec<_>>();
        stations.sort_unstable();
        assert_eq!(stations, [4, 5]);
        for (x, y, expected) in [
            (0.0, 71.0, Loc::Interior),
            (90.0, 78.0, Loc::Interior),
            (45.0, 75.0, Loc::Interior),
            (45.0, 76.0, Loc::Boundary),
            (90.0, 77.0, Loc::Boundary),
            (-180.0, 81.0, Loc::Interior),
            (180.0, 81.0, Loc::Interior),
            (0.0, 78.0, Loc::Exterior),
            (90.0, 71.0, Loc::Exterior),
        ] {
            let p = crate::geometry::Point::new_raw_xy(x, y);
            assert_eq!(locate(&source, p), expected);
            assert_eq!(locate(&result, p), expected);
            let output = select(
                vec![Shape::Point(p), result.clone()],
                OverlayOp::Intersection,
            );
            if expected == Loc::Exterior {
                assert!(output.is_empty());
            } else {
                assert!(
                    matches!(output,Shape::Point(q) if q.y == y && (q.x == x || (x.abs() == 180.0 && q.x.abs() == 180.0)))
                );
            }
        }
    }
    // The original separation is 0.25 throughout. All four stored
    // vertices coalesce, but original inverse stations can retain
    // the positive open cells between those pins.
    for reverse in [false, true] {
        let [lo, hi] = if reverse {
            [
                "POLYGON ZM((0 70 10 100,-90 75 10 100,-180 80 10 100,90 77 10 100,0 70 10 100))",
                "POLYGON ZM((0 70.25 30 100,-90 75.25 30 100,-180 80.25 30 100,90 77.25 30 100,0 70.25 30 100))",
            ]
        } else {
            [
                "POLYGON ZM((0 70 10 100,90 77 10 100,180 80 10 100,-90 75 10 100,0 70 10 100))",
                "POLYGON ZM((0 70.25 30 100,90 77.25 30 100,180 80.25 30 100,-90 75.25 30 100,0 70.25 30 100))",
            ]
        };
        let result = select(vec![parse(lo), parse(hi)], OverlayOp::Difference);
        let Shape::MultiPolygon(lobes) = &result else {
            panic!("expected four open cells separated by authored pins: {result:?}")
        };
        assert_eq!(lobes.iter().count(), 4);
        let p = crate::geometry::Point::new_raw_xy;
        for (x, y) in [(45., 73.), (135., 78.), (-135., 77.), (-45., 72.)] {
            assert_eq!(locate(&result, p(x, y + 0.5)), Loc::Interior);
            assert_eq!(locate(&result, p(x, y - 0.5)), Loc::Exterior);
            assert_eq!(locate(&result, p(x, y + 1.5)), Loc::Exterior);
        }
        for (x, y) in [
            (0., 70.),
            (90., 77.),
            (-90., 75.),
            (-180., 80.),
            (180., 80.),
        ] {
            assert_eq!(locate(&result, p(x, y)), Loc::Boundary);
        }
        let written = lobes
            .iter()
            .flat_map(|l| l.shell().unwrap().coords().points())
            .collect::<Vec<_>>();
        for (x, lower_y) in [(45., 73.), (135., 78.), (-135., 77.), (-45., 72.)] {
            for (y, z) in [(lower_y, 10.), (lower_y + 1., 30.)] {
                assert!(
                    written
                        .iter()
                        .any(|p| (p.x, p.y, p.z(), p.m()) == (x, y, Some(z), Some(100.)))
                );
            }
        }
        for (x, y) in [(0., 70.), (90., 77.), (-90., 75.), (-180., 80.)] {
            assert!(
                written
                    .iter()
                    .any(|p| p.x == x && p.y == y && p.z() == Some(20.) && p.m() == Some(100.))
            );
        }
    }
    // The flat interval is forced shared, not a reason to throw away
    // the other three open cells. The third cell needs a longitude
    // off the midpoint to obtain its two independent inverse visits.
    for reverse in [false, true] {
        let flat = if reverse {
            [
                "POLYGON ZM((0 70 10 100,-90 75 10 100,-180 73 10 100,90 70 10 100,0 70 10 100))",
                "POLYGON ZM((0 70.25 30 100,-90 75.25 30 100,-180 73.25 30 100,90 70.25 30 100,0 70.25 30 100))",
            ]
        } else {
            [
                "POLYGON ZM((0 70 10 100,90 70 10 100,180 73 10 100,-90 75 10 100,0 70 10 100))",
                "POLYGON ZM((0 70.25 30 100,90 70.25 30 100,180 73.25 30 100,-90 75.25 30 100,0 70.25 30 100))",
            ]
        };
        let rows = flat.into_iter().map(parse).collect::<Vec<_>>();
        let difference = select(rows.clone(), OverlayOp::Difference);
        let Shape::MultiPolygon(lobes) = &difference else {
            panic!("expected three retained open cells: {difference:?}")
        };
        assert_eq!(lobes.iter().count(), 3);
        let p = crate::geometry::Point::new_raw_xy;
        assert_eq!(locate(&difference, p(45., 70.)), Loc::Exterior);
        assert_eq!(locate(&difference, p(135., 71.5)), Loc::Interior);
        assert_eq!(locate(&difference, p(-45., 72.5)), Loc::Interior);
        for lobe in lobes.iter() {
            let interior = lobe
                .shell()
                .unwrap()
                .coords()
                .points()
                .find(|p| ![0., 90., 180.].contains(&p.x.abs()) && p.z() == Some(10.))
                .unwrap();
            let upper = lobe
                .shell()
                .unwrap()
                .coords()
                .points()
                .find(|p| p.x == interior.x && p.z() == Some(30.))
                .unwrap();
            assert_eq!(interior.m(), Some(100.));
            assert_eq!(upper.m(), Some(100.));
            assert_eq!(
                locate(
                    &difference,
                    p(interior.x, f64::midpoint(interior.y, upper.y))
                ),
                Loc::Interior
            );
        }
        for x in [-180., 180.] {
            assert_eq!(locate(&difference, p(x, 73.)), Loc::Boundary);
        }
        // Independent point row: its literal is mandatory, and both
        // confined original carriers must visit it. Only their own
        // original inverse clocks contribute alongside the point.
        let mut marked = rows.clone();
        marked.push(parse("POINT ZM(45 70.125 90 100)"));
        let Shape::Point(hit) = select(marked.clone(), OverlayOp::Intersection) else {
            panic!("expected the forced incidence on all three rows")
        };
        assert_eq!((hit.x, hit.y, hit.m()), (45., 70., Some(100.)));
        assert!((hit.z().unwrap() - 130. / 3.).abs() < 1e-10, "{hit:?}");
        let cells = |shape| {
            let Shape::MultiPolygon(parts) = shape else {
                panic!("expected the surviving bands")
            };
            let mut cells = parts
                .iter()
                .map(|lobe| {
                    let mut records = lobe
                        .shell()
                        .unwrap()
                        .coords()
                        .points()
                        .skip(1)
                        .map(|p| {
                            (
                                p.x.to_bits(),
                                p.y.to_bits(),
                                p.z().map(f64::to_bits),
                                p.m().map(f64::to_bits),
                            )
                        })
                        .collect::<Vec<_>>();
                    records.sort_unstable();
                    records
                })
                .collect::<Vec<_>>();
            cells.sort_unstable();
            cells
        };
        let marked_difference = select(marked, OverlayOp::Difference);
        assert_eq!(locate(&marked_difference, p(45., 70.)), Loc::Exterior);
        assert_eq!(cells(marked_difference), cells(difference));
        // The sloped edge has an alternative inverse station at
        // longitude 134, so coincidence with the midpoint candidate
        // at (135,71) is not a reason to grant forced point authority.
        let mut avoidable = rows;
        avoidable.push(parse("POINT ZM(135 71.125 90 100)"));
        assert!(select(avoidable.clone(), OverlayOp::Intersection).is_empty());
        let Shape::GeometryCollection(parts) = select(avoidable.clone(), OverlayOp::Union) else {
            panic!("expected the still-detached measured point")
        };
        assert!(parts.iter().any(|p| p == &parse("POINT ZM(135 71 90 100)")));
        let cap = parts
            .iter()
            .find(|p| matches!(p, Shape::Polygon(_)))
            .unwrap();
        assert_eq!(locate(cap, p(135., 71.)), Loc::Exterior);
        let routed = select(avoidable, OverlayOp::Difference);
        assert_eq!(locate(&routed, p(135., 71.)), Loc::Exterior);
        let Shape::MultiPolygon(bands) = &routed else {
            panic!("expected all three open bands")
        };
        assert_eq!(bands.iter().count(), 3);
    }
    let bend_lower = parse("POLYGON((0 70.375,90 75.625,180 80,-90 75,0 70.375))");
    let bend_upper = parse("POLYGON((0 72,23 72.125,90 78,180 82,-90 77,0 72))");
    let pair = vec![bend_lower, bend_upper];
    let original = overlay_all(&pair, domain, OverlayOp::Difference, Strictness::Strict).unwrap();
    let p = crate::geometry::Point::new_raw_xy(22.5, 71.6875);
    assert_eq!(locate(&original, p), Loc::Boundary);
    assert!(matches!(
        select(pair, OverlayOp::Difference),
        Shape::Polygon(_)
    ));
    let operands = vec![
        parse("POLYGON((0 70.375,90 75.625,180 80,-90 75,0 70.375))"),
        parse("POLYGON((0 72,23 72.125,90 78,180 82,-90 77,0 72))"),
    ];
    assert_eq!(locate(&operands[0], p), Loc::Boundary);
    assert_eq!(locate(&operands[1], p), Loc::Exterior);
    let ordinary =
        |terms: &[Shape], op| overlay_all(terms, domain, op, Strictness::Strict).unwrap();
    let u = OverlayOp::Union;
    let i = OverlayOp::Intersection;
    let d = OverlayOp::Difference;
    let fixed = [
        parse("POLYGON((0 70,23 72,90 76,180 80,-90 75,0 70))"),
        parse("POLYGON((0 72,23 72,90 78,180 82,-90 77,0 72))"),
    ];
    let point = crate::geometry::Point::new_raw_xy;
    let drawn_belt = ordinary(&fixed, d);
    for (x, y, host) in [
        (22., 71.96, Loc::Interior),
        (23., 72., Loc::Boundary),
        (24., 72.075, Loc::Interior),
        (-180., 81., Loc::Interior),
        (180., 81., Loc::Interior),
    ] {
        assert_eq!(locate(&drawn_belt, point(x, y)), host);
    }
    let row = Shape::Point(p);
    let slot = Shape::Point(point(23., 72.));
    let x = OverlayOp::SymmetricDifference;
    let drawn_rows = [fixed[0].clone(), fixed[1].clone(), slot.clone()];
    for op in [u, i, d] {
        let expected = ordinary(&drawn_rows, op);
        for terms in [
            vec![operands[0].clone(), operands[1].clone(), row.clone()],
            vec![
                operands[0].reverse().unwrap(),
                row.clone(),
                operands[1].reverse().unwrap(),
            ],
        ] {
            let selected = select(terms, op);
            assert!(
                ordinary(&[selected, expected.clone()], x).is_empty(),
                "separate rows {op:?}"
            );
        }
        let expected = ordinary(&[drawn_belt.clone(), slot.clone()], op);
        for terms in [vec![original.clone(), row.clone()], vec![
            original.reverse().unwrap(),
            row.clone(),
        ]] {
            let selected = select(terms, op);
            // The explicit ordinary belt already has an authored cut
            // sample; snapping it can move the remote rim. Read back
            // the relevant original and signed witnesses instead.
            if op == i {
                assert_eq!(selected, expected.clone());
            } else {
                for (lon, lat) in [
                    (22., 71.96),
                    (24., 72.075),
                    (-180., 81.),
                    (180., 81.),
                    (0., 69.),
                    (0., 85.),
                ] {
                    assert_eq!(
                        locate(&selected, point(lon, lat)),
                        locate(&expected, point(lon, lat))
                    );
                }
            }
        }
    }
    let neighbor = point(16.875, 71.359_375);
    assert_eq!(locate(&operands[0], neighbor), Loc::Boundary);
    assert_eq!(locate(&operands[1], neighbor), Loc::Exterior);
    assert!(
        select(
            vec![
                operands[0].clone(),
                operands[1].clone(),
                Shape::Point(neighbor)
            ],
            i
        )
        .is_empty()
    );
    assert!(matches!(
        run(vec![parse(lower), parse(upper)], OverlayOp::Difference, 40)
            .unwrap_err()
            .kind(),
        crate::error::ErrorKind::Geometry(
            crate::geometry::GeometryErrorKind::GeographicGridWorkLimit { .. }
        )
    ));
}

#[test]
fn chart_grid_reuses_a_periodic_belt_with_two_real_boundaries() {
    use crate::geometry::relate::Loc;
    use crate::geometry::{Strictness, TopologyDomain};
    let frame = crate::geographic::GeographicFrame::crs84();
    let domain = TopologyDomain::Chart(frame);
    let model = crate::crs::metric_model(Some("OGC:CRS84")).unwrap();
    let metric = crate::crs::GeodesicMetric::from_model(&model).unwrap();
    let access = || Ok(&metric);
    let context = SourceArcContext::new(domain, Some(&access));
    let outer = "POLYGON((0 70,90 75,180 80,-90 75,0 70))";
    let reverse_outer = "POLYGON((0 70,-90 75,180 80,90 75,0 70))";
    let shifted_outer = "POLYGON((0 70.25,90 75.25,180 80.25,-90 75.25,0 70.25))";
    let inner = "POLYGON((0 81,90 82,180 84,-90 82,0 81))";
    let reverse_inner = "POLYGON((0 81,-90 82,180 84,90 82,0 81))";
    let run = |shapes, op, budget| {
        let input = rows(shapes, &[]);
        let mut work = GridWork::new("Chart periodic belt", budget);
        GeographicGrid {
            size: (1.0, 1.0),
            origin: (0.0, 0.0),
            context: &context,
            work: &mut work,
        }
        .aggregate(&input, op)
    };
    let choose = |shapes, op| ready(run(shapes, op, 500_000).unwrap());
    let ordinary = overlay_all(
        &[parse(outer), parse(inner)],
        domain,
        OverlayOp::Difference,
        Strictness::Strict,
    )
    .unwrap();
    let locate = |shape: &Shape, point| {
        let view = crate::geographic::ScalarGeographicView::try_new(frame, shape).unwrap();
        topology::ExactGeographicTopology::from_views(frame, std::iter::once(view))
            .unwrap()
            .locate_point(point)
            .unwrap()
            .area
    };
    for (a, b) in [
        (outer, inner),
        (reverse_outer, reverse_inner),
        (shifted_outer, inner),
    ] {
        let belt = choose(vec![parse(a), parse(b)], OverlayOp::Difference);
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
            let expected = locate(&ordinary, p);
            assert_eq!(locate(&belt, p), expected, "({x},{y})");
            let probe = Shape::Point(p);
            let selected = choose(vec![probe, belt.clone()], OverlayOp::Intersection);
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
    // This is the longitude of the synthetic cut in the unmarked
    // fixture, but here it is an authored station on the lower ring.
    let authored = parse("POLYGON((0 70,90 75,180 80,-135 77,-90 74,0 70))");
    let p = crate::geometry::Point::new_raw_xy(-135.0, 77.0);
    let marked = choose(vec![authored, parse(inner)], OverlayOp::Difference);
    let Shape::Polygon(region) = &marked else {
        panic!("missing marked belt");
    };
    assert!(
        std::iter::once(region.shell().unwrap())
            .chain(region.holes())
            .any(|ring| ring.coords().points().any(|q| q == p))
    );
    assert_eq!(
        choose(vec![marked, Shape::Point(p)], OverlayOp::Intersection),
        Shape::Point(p)
    );
    let too_close = "POLYGON((0 84,90 82,180 80.375,-90 82,0 84))";
    let ordinary_op = |parts: &[Shape], op| overlay_all(parts, domain, op, Strictness::Strict);
    let a = parse(shifted_outer);
    let b = parse(too_close);
    let d = OverlayOp::Difference;
    let u = OverlayOp::Union;
    let i = OverlayOp::Intersection;
    let old = ordinary_op(&[a.clone(), b.clone()], d).unwrap();
    let at = crate::geometry::Point::new_raw_xy;
    for x in [-180., 180.] {
        assert_eq!(locate(&a, at(x, 80.3125)), Loc::Interior);
        assert_eq!(locate(&b, at(x, 80.3125)), Loc::Exterior);
        assert_eq!(locate(&old, at(x, 80.3125)), Loc::Interior);
    }
    for x in [-170., 170.] {
        assert_eq!(locate(&old, at(x, 79.875)), Loc::Interior);
    }
    let fixed_a = parse(outer);
    let fixed_b = parse("POLYGON((0 84,90 82,180 80,-90 82,0 84))");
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
    for (x, y, host) in [
        (0., 77., Loc::Interior),
        (-170., 79.875, Loc::Interior),
        (170., 79.875, Loc::Interior),
        (180., 80., Loc::Boundary),
        (0., 85., Loc::Exterior),
        (0., 69., Loc::Exterior),
    ] {
        assert_eq!(locate(&sewn, at(x, y)), host);
        let hit = ordinary_op(&[sewn.clone(), Shape::Point(at(x, y))], i).unwrap();
        assert_eq!(hit.is_empty(), host == Loc::Exterior);
    }
    for op in [u, i, d] {
        let expected = ordinary_op(&[fixed_a.clone(), fixed_b.clone()], op).unwrap();
        for parts in [vec![a.clone(), b.clone()], vec![
            a.reverse().unwrap(),
            b.reverse().unwrap(),
        ]] {
            let actual = choose(parts, op);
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
    for (height, seam_host) in [(80.125, Loc::Exterior), (80.625, Loc::Interior)] {
        let neighbor = parse(&format!("POLYGON((0 84,90 82,180 {height},-90 82,0 84))"));
        let belt = ordinary_op(&[a.clone(), neighbor.clone()], d).unwrap();
        assert_eq!(locate(&belt, at(180., 80.3125)), seam_host);
        let selected = run(vec![a.clone(), neighbor], d, 500_000).unwrap();
        if seam_host == Loc::Exterior {
            assert!(
                matches!(selected, GridOutcome::Unresolved(_)),
                "cannot replace the original crossings by a tangent"
            );
        } else {
            assert_eq!(locate(&ready(selected), at(180., 80.5)), Loc::Interior);
        }
    }
    assert!(matches!(
        run(vec![parse(outer), parse(inner)], OverlayOp::Difference, 40)
            .unwrap_err()
            .kind(),
        crate::error::ErrorKind::Geometry(
            crate::geometry::GeometryErrorKind::GeographicGridWorkLimit { .. }
        )
    ));
}

#[test]
fn chart_grid_reuses_a_belt_with_two_unmarked_signed_seam_joins() {
    use crate::geometry::relate::Loc;
    use crate::geometry::{Strictness, TopologyDomain};
    let frame = crate::geographic::GeographicFrame::crs84();
    let domain = TopologyDomain::Chart(frame);
    let model = crate::crs::metric_model(Some("OGC:CRS84")).unwrap();
    let metric = crate::crs::GeodesicMetric::from_model(&model).unwrap();
    let access = || Ok(&metric);
    let context = SourceArcContext::new(domain, Some(&access));
    let lower = "POLYGON((0 70,90 75,170 80,-90 75,0 70))";
    let upper = "POLYGON((0 72,90 77,170 82,-90 77,0 72))";
    let reverse_lower = "POLYGON((0 70,-90 75,170 80,90 75,0 70))";
    let reverse_upper = "POLYGON((0 72,-90 77,170 82,90 77,0 72))";
    let run = |shapes, op, step, budget| {
        let input = rows(shapes, &[]);
        let mut work = GridWork::new("Chart two signed seam boundaries", budget);
        GeographicGrid {
            size: (1.0, step),
            origin: (0.0, 0.0),
            context: &context,
            work: &mut work,
        }
        .aggregate(&input, op)
    };
    let select = |shapes, op, step| ready(run(shapes, op, step, 500_000).unwrap());
    let locate = |shape: &Shape, p| {
        let view = crate::geographic::ScalarGeographicView::try_new(frame, shape).unwrap();
        topology::ExactGeographicTopology::from_views(frame, std::iter::once(view))
            .unwrap()
            .locate_point(p)
            .unwrap()
            .area
    };
    let sites = |shape: &Shape| {
        let Shape::Polygon(poly) = shape else {
            panic!("expected one seam-spanning belt: {shape:?}");
        };
        assert_eq!(poly.holes().len(), 1);
        std::iter::once(poly.shell().unwrap())
            .chain(poly.holes())
            .flat_map(|r| r.coords().points().skip(1))
            .collect::<Vec<_>>()
    };
    for (a, b) in [(lower, upper), (reverse_lower, reverse_upper)] {
        let pair = vec![parse(a), parse(b)];
        let ordinary =
            overlay_all(&pair, domain, OverlayOp::Difference, Strictness::Strict).unwrap();
        let belt = select(pair, OverlayOp::Difference, 1.0);
        let vertices = sites(&belt);
        assert_eq!(vertices.len(), 8);
        assert!(vertices.iter().all(|p| p.x.abs() != 180.0));
        for x in [-180.0, 180.0] {
            for (y, expected) in [
                (79.0, Loc::Exterior),
                (79.5, Loc::Boundary),
                (80.0, Loc::Interior),
                (81.5, Loc::Boundary),
                (82.0, Loc::Exterior),
            ] {
                let p = crate::geometry::Point::new_raw_xy(x, y);
                assert_eq!(locate(&ordinary, p), expected);
                assert_eq!(locate(&belt, p), expected);
            }
        }
        // A meridian after the signed split must bind to the original
        // ring roots, not to their new piece ordinals.
        let middle = select(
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
        let routed = select(vec![belt.clone(), marks], OverlayOp::Union, 1.0);
        let coords = sites(&routed);
        assert_eq!(coords.len(), 10);
        assert!(coords.iter().all(|p| p.x.abs() != 180.0));
        for (x, y) in [(175.0, 80.0), (-150.0, 80.0)] {
            let p = Shape::Point(crate::geometry::Point::new_raw_xy(x, y));
            assert_eq!(
                select(
                    vec![p.clone(), routed.clone()],
                    OverlayOp::Intersection,
                    1.0
                ),
                p
            );
        }
        for (x, y, expected) in [
            (-180.0, 79.5, Loc::Exterior),
            (180.0, 80.0, Loc::Interior),
            (-180.0, 81.5, Loc::Boundary),
        ] {
            assert_eq!(
                locate(&routed, crate::geometry::Point::new_raw_xy(x, y)),
                expected
            );
        }
        // Preserve a real station on one boundary while the other
        // signed seam join still exists only for topology.
        let retained = select(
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
        assert_eq!(
            locate(&belt, crate::geometry::Point::new_raw_xy(180., 79.625)),
            Loc::Interior
        );
        let backed = parse(
            "POLYGON((0 70,90 75,170 80,-175 79,-90 75,0 70),(0 72,-90 77,170 82,90 77,0 72))",
        );
        assert_eq!(
            locate(&backed, crate::geometry::Point::new_raw_xy(180., 79.5)),
            Loc::Interior
        );
        assert_eq!(
            locate(&backed, crate::geometry::Point::new_raw_xy(180., 82.)),
            Loc::Exterior
        );
        let repaired = select(vec![belt, near], OverlayOp::Union, 0.5);
        assert!(sites(&repaired).iter().all(|p| p.x.abs() != 180.));
        assert_eq!(
            locate(&repaired, crate::geometry::Point::new_raw_xy(180., 79.5)),
            Loc::Interior
        );
        assert_eq!(
            locate(&repaired, crate::geometry::Point::new_raw_xy(180., 82.)),
            Loc::Exterior
        );
    }
    let touching = "POLYGON((0 70.25,90 75.25,170 80.25,-90 75.25,0 70.25))";
    // In each pin-separated span both knots have a source preimage
    // at their exact longitude. The paired chords are strictly ordered
    // on both sides of every knot, including across the signed seam.
    let drawn_lower = parse("POLYGON((0 70,5 70,90 75,95 75,170 80,-179 79,-90 75,-80 74,0 70))");
    let drawn_upper = parse("POLYGON((0 70,5 71,90 75,95 76,170 80,-179 80,-90 75,-80 75,0 70))");
    let difference = |shapes: &[Shape]| {
        overlay_all(shapes, domain, OverlayOp::Difference, Strictness::Strict).unwrap()
    };
    let original = difference(&[parse(lower), parse(touching)]);
    let Shape::Polygon(_) = original else {
        panic!("expected one original band: {original:?}")
    };
    let drawn = difference(&[drawn_lower, drawn_upper]);
    let Shape::MultiPolygon(pieces) = &drawn else {
        panic!("expected four surviving lobes: {drawn:?}")
    };
    assert_eq!(pieces.len(), 4);
    for (x, y) in [(5., 70.5), (95., 75.5), (-179., 79.5), (-80., 74.5)] {
        assert_eq!(
            locate(&drawn, crate::geometry::Point::new_raw_xy(x, y)),
            Loc::Interior
        );
    }
    for (x, y) in [(0., 70.), (90., 75.), (170., 80.), (-90., 75.)] {
        assert_eq!(
            locate(&drawn, crate::geometry::Point::new_raw_xy(x, y)),
            Loc::Boundary
        );
    }
    let selected = select(
        vec![parse(lower), parse(touching)],
        OverlayOp::Difference,
        1.,
    );
    let Shape::MultiPolygon(selected_pieces) = &selected else {
        panic!("expected four grid lobes: {selected:?}")
    };
    assert_eq!(selected_pieces.len(), 4);
    for piece in selected_pieces {
        let points = piece.shell().unwrap().coords().points().collect::<Vec<_>>();
        let mut inside = false;
        for a in &points {
            for b in &points {
                if a.x == b.x && a.y < b.y {
                    inside |= locate(
                        &selected,
                        crate::geometry::Point::new_raw_xy(a.x, f64::midpoint(a.y, b.y)),
                    ) == Loc::Interior;
                }
            }
        }
        assert!(inside, "missing interior at source-backed knot: {piece:?}");
    }
    for (x, y) in [(0., 70.), (90., 75.), (170., 80.), (-90., 75.)] {
        assert_eq!(
            locate(&selected, crate::geometry::Point::new_raw_xy(x, y)),
            Loc::Boundary
        );
    }
    let measured = select(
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
                &[
                    measured.clone(),
                    Shape::Point(crate::geometry::Point::new_raw_xy(p.x, p.y)),
                ],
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
    let reverse = select(
        vec![
            parse(lower).reverse().unwrap(),
            parse(touching).reverse().unwrap(),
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
    assert!(
        select(
            vec![parse(touching), parse(lower)],
            OverlayOp::Difference,
            1.
        )
        .is_empty()
    );
    assert!(matches!(
        run(
            vec![parse(lower), parse(upper)],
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

#[test]
fn chart_grid_strict_seam_point_needs_a_sewn_private_slot() {
    use crate::geometry::relate::Loc;
    use crate::geometry::{ChartMetric as _, Point, Strictness, TopologyDomain};
    let frame = crate::geographic::GeographicFrame::crs84();
    let domain = TopologyDomain::Chart(frame);
    let cap = parse("POLYGON((0 70,90 75,170 80,-90 75,0 70))");
    let image = parse("POINT(-180 79.5)");
    // The source visits (-175,79) at lifted x in [185,185.5).
    // The ordinary link now crosses the codec seam at 79⅓; neither
    // off-grid cut spelling is written in this backed word.
    let drawn = parse("POLYGON((0 70,90 75,170 80,-175 79,-90 75,0 70))");
    let locate = |shape: &Shape, point| {
        let view = crate::geographic::ScalarGeographicView::try_new(frame, shape).unwrap();
        topology::ExactGeographicTopology::from_views(frame, std::iter::once(view))
            .unwrap()
            .locate_point(point)
            .unwrap()
            .area
    };
    assert_eq!(locate(&cap, Point::new_raw_xy(180., 79.625)), Loc::Interior);
    assert_eq!(locate(&cap, Point::new_raw_xy(-180., 79.5)), Loc::Boundary);
    assert_eq!(
        locate(&drawn, Point::new_raw_xy(-180., 79.5)),
        Loc::Interior
    );
    assert_eq!(
        overlay_all(
            &[drawn, image.clone()],
            domain,
            OverlayOp::Intersection,
            Strictness::Strict
        )
        .unwrap(),
        image
    );
    let model = crate::crs::metric_model(Some("OGC:CRS84")).unwrap();
    let metric = crate::crs::GeodesicMetric::from_model(&model).unwrap();
    let access = || Ok(&metric);
    let context = SourceArcContext::new(domain, Some(&access));
    let cap =
        parse("POLYGON ZM((0 70 0 100,90 75 90 100,170 80 170 100,-90 75 270 100,0 70 0 100))");
    let near = parse("POINT ZM(180 79.625 777 600)");
    let run = |op, budget| {
        let mut work = GridWork::new("Chart strict seam pin", budget);
        GeographicGrid {
            size: (1., 0.5),
            origin: (0., 0.),
            context: &context,
            work: &mut work,
        }
        .aggregate(&rows(vec![cap.clone(), near.clone()], &[]), op)
    };
    let Shape::Point(hit) = ready(run(OverlayOp::Intersection, 500_000).unwrap()) else {
        panic!("the independent root must survive")
    };
    assert_eq!(
        (hit.x.abs(), hit.y, hit.z(), hit.m()),
        (180., 79.5, Some(777.), Some(600.))
    );
    let union = ready(run(OverlayOp::Union, 500_000).unwrap());
    assert_eq!(
        locate(&union, Point::new_raw_xy(-180., 79.5)),
        Loc::Interior
    );
    let Shape::Polygon(region) = &union else {
        panic!("strictly enclosed root must not be detached")
    };
    let vertices = region
        .shell()
        .unwrap()
        .coords()
        .points()
        .skip(1)
        .collect::<Vec<_>>();
    assert_eq!(vertices.len(), 5, "unexpected rim stations: {vertices:?}");
    assert!(vertices.iter().all(|p| p.x.abs() != 180.));
    let (knot, t) = vertices
        .iter()
        .find_map(|p| match (p.x, p.y) {
            (175., 79.5) => Some((p, 21. / 400.)),
            (-175., 79.) => Some((p, 61. / 400.)),
            _ => None,
        })
        .expect("an original visit on either signed slice");
    let arc = crate::crs::ChartEdge::new(
        Point::new_raw_xy(170., 80.),
        Point::new_raw_xy(-90., 75.),
        frame,
    )
    .unwrap();
    let z = 170.
        + 100. * metric.chart_edge_interval_length(&arc, 0., t).unwrap()
            / metric.chart_edge_interval_length(&arc, 0., 1.).unwrap();
    assert!(
        (knot.z().unwrap() - z).abs() < 1e-8,
        "{knot:?} expected {z}"
    );
    assert_eq!(knot.m(), Some(100.));
    assert!(matches!(
        run(OverlayOp::Union, 40).unwrap_err().kind(),
        crate::error::ErrorKind::Geometry(GeometryErrorKind::GeographicGridWorkLimit { .. })
    ));
}

#[test]
fn chart_grid_keeps_required_marks_on_both_sheets_of_one_periodic_edge() {
    use crate::geometry::relate::Loc;
    use crate::geometry::{Strictness, TopologyDomain};
    let frame = crate::geographic::GeographicFrame::crs84();
    let domain = TopologyDomain::Chart(frame);
    let model = crate::crs::metric_model(Some("OGC:CRS84")).unwrap();
    let metric = crate::crs::GeodesicMetric::from_model(&model).unwrap();
    let access = || Ok(&metric);
    let context = SourceArcContext::new(domain, Some(&access));
    let forward = "POLYGON((0 70,90 75,170 80,-90 75,0 70))";
    let reverse = "POLYGON((0 70,-90 75,170 80,90 75,0 70))";
    let marks = parse("MULTIPOINT((175 79.75),(-150 78))");
    let run = |shapes, op, lat_step, budget| {
        let input = rows(shapes, &[]);
        let mut work = GridWork::new("Chart marked signed seam", budget);
        GeographicGrid {
            size: (1.0, lat_step),
            origin: (0.0, 0.0),
            context: &context,
            work: &mut work,
        }
        .aggregate(&input, op)
    };
    let choose = |shapes, op, step| ready(run(shapes, op, step, 500_000).unwrap());
    let visits = |shape: &Shape, expected| {
        let Shape::MultiPoint(points) = shape else {
            panic!("expected both marks: {shape:?}");
        };
        let mut found = points.points().map(|p| (p.x, p.y)).collect::<Vec<_>>();
        found.sort_unstable_by(|a, b| a.0.total_cmp(&b.0));
        assert_eq!(found, expected);
    };
    let vertices = |shape: &Shape| {
        let Shape::Polygon(poly) = shape else {
            panic!("expected one cap: {shape:?}");
        };
        poly.shell()
            .unwrap()
            .coords()
            .points()
            .skip(1)
            .collect::<Vec<_>>()
    };
    for wkt in [forward, reverse] {
        let cap = parse(wkt);
        let original = overlay_all(
            &[cap.clone(), marks.clone()],
            domain,
            OverlayOp::Intersection,
            Strictness::Strict,
        )
        .unwrap();
        visits(&original, [(-150.0, 78.0), (175.0, 79.75)]);
        let hit = choose(
            vec![cap.clone(), marks.clone()],
            OverlayOp::Intersection,
            1.0,
        );
        visits(&hit, [(-150.0, 78.0), (175.0, 80.0)]);
        let marked = choose(vec![marks.clone(), cap.clone()], OverlayOp::Union, 1.0);
        let coords = vertices(&marked);
        assert_eq!(coords.len(), 6);
        assert!(
            coords
                .iter()
                .all(|p| p.x.abs() != 180.0 && p.y == p.y.round())
        );
        for (x, y) in [(-150.0, 78.0), (175.0, 80.0)] {
            assert!(coords.iter().any(|p| (p.x, p.y) == (x, y)));
        }
        visits(&choose(vec![marked, hit], OverlayOp::Intersection, 1.0), [
            (-150.0, 78.0),
            (175.0, 80.0),
        ]);
        // An independently retained seam point is a real source mark,
        // not the topology-only cut from the unmarked run.
        for alias in ["POINT(180 79.5)", "POINT(-180 79.5)"] {
            let seam = parse(alias);
            let result = choose(vec![cap.clone(), seam.clone()], OverlayOp::Union, 0.5);
            let vertices = vertices(&result);
            assert_eq!(vertices.len(), 5);
            assert!(vertices.iter().any(|p| p.x.abs() == 180.0 && p.y == 79.5));
            assert!(
                matches!(choose(vec![seam,result],OverlayOp::Intersection,0.5),Shape::Point(p) if p.x.abs() == 180.0 && p.y == 79.5)
            );
        }
        // The root originally lies strictly above the codec cut. Its
        // rounded image must remain interior, not become a rim station.
        let near = parse("POINT(180 79.625)");
        let view = crate::geographic::ScalarGeographicView::try_new(frame, &cap).unwrap();
        let topology =
            topology::ExactGeographicTopology::from_views(frame, std::iter::once(view)).unwrap();
        assert_eq!(
            topology
                .locate_point(crate::geometry::Point::new_raw_xy(180.0, 79.625))
                .unwrap()
                .area,
            Loc::Interior
        );
        let repaired = choose(vec![cap, near], OverlayOp::Union, 0.5);
        assert!(vertices(&repaired).iter().all(|p| p.x.abs() != 180.));
        let view = crate::geographic::ScalarGeographicView::try_new(frame, &repaired).unwrap();
        let native =
            topology::ExactGeographicTopology::from_views(frame, std::iter::once(view)).unwrap();
        assert_eq!(
            native
                .locate_point(crate::geometry::Point::new_raw_xy(180., 79.5))
                .unwrap()
                .area,
            Loc::Interior
        );
    }
    assert!(matches!(
        run(vec![parse(forward), marks], OverlayOp::Union, 1.0, 40)
            .unwrap_err()
            .kind(),
        crate::error::ErrorKind::Geometry(
            crate::geometry::GeometryErrorKind::GeographicGridWorkLimit { .. }
        )
    ));
}

#[test]
fn chart_grid_omits_only_the_unmarked_signed_seam_station_of_a_cap() {
    use crate::geometry::relate::Loc;
    let frame = crate::geographic::GeographicFrame::crs84();
    let model = crate::crs::metric_model(Some("OGC:CRS84")).unwrap();
    let metric = crate::crs::GeodesicMetric::from_model(&model).unwrap();
    let access = || Ok(&metric);
    let context =
        SourceArcContext::new(crate::geometry::TopologyDomain::Chart(frame), Some(&access));
    let forward = "POLYGON((0 70,90 75,170 80,-90 75,0 70))";
    let reverse = "POLYGON((0 70,-90 75,170 80,90 75,0 70))";
    let authored = "POLYGON((0 70,90 75,170 80,180 80,-90 75,0 70))";
    let run = |shapes, op, budget| {
        let input = rows(shapes, &[]);
        let mut work = GridWork::new("Chart unmarked signed seam", budget);
        GeographicGrid {
            size: (1.0, 1.0),
            origin: (0.0, 0.0),
            context: &context,
            work: &mut work,
        }
        .aggregate(&input, op)
    };
    let select = |shapes, op| ready(run(shapes, op, 500_000).unwrap());
    let locate = |shape: &Shape, point| {
        let view = crate::geographic::ScalarGeographicView::try_new(frame, shape).unwrap();
        topology::ExactGeographicTopology::from_views(frame, std::iter::once(view))
            .unwrap()
            .locate_point(point)
            .unwrap()
            .area
    };
    let vertices = |shape: &Shape| {
        let Shape::Polygon(region) = shape else {
            panic!("expected cap: {shape:?}");
        };
        region
            .shell()
            .unwrap()
            .coords()
            .points()
            .skip(1)
            .collect::<Vec<_>>()
    };
    for wkt in [forward, reverse] {
        let original = parse(wkt);
        let cap = select(vec![original.clone()], OverlayOp::Union);
        let coords = vertices(&cap);
        assert_eq!(coords.len(), 4);
        assert!(
            coords
                .iter()
                .all(|p| p.x.abs() != 180.0 && p.y == p.y.round())
        );
        for alias in [-180.0, 180.0] {
            for (y, expected) in [
                (79.0, Loc::Exterior),
                (79.5, Loc::Boundary),
                (80.0, Loc::Interior),
            ] {
                let p = crate::geometry::Point::new_raw_xy(alias, y);
                assert_eq!(locate(&original, p), expected);
                assert_eq!(locate(&cap, p), expected);
                if y == 79.5 {
                    continue;
                }
                let hit = select(vec![Shape::Point(p), cap.clone()], OverlayOp::Intersection);
                if expected == Loc::Exterior {
                    assert!(hit.is_empty());
                } else {
                    assert!(matches!(hit,Shape::Point(q) if q.x.abs() == 180.0 && q.y == y));
                }
            }
        }
        let real = parse("POINT(36 72)");
        let marked = select(vec![original, real.clone()], OverlayOp::Union);
        let coords = vertices(&marked);
        assert_eq!(coords.len(), 5);
        assert!(coords.iter().any(|p| Shape::Point(*p) == real));
        assert!(coords.iter().all(|p| p.x.abs() != 180.0));
        assert_eq!(
            select(vec![marked, real.clone()], OverlayOp::Intersection),
            real
        );
    }
    let seam = parse("POINT(180 80)");
    let authored = select(vec![parse(authored)], OverlayOp::Union);
    assert!(
        vertices(&authored)
            .iter()
            .any(|p| p.x.abs() == 180.0 && p.y == 80.0)
    );
    assert!(
        matches!(select(vec![authored,seam],OverlayOp::Intersection),Shape::Point(p) if p.x.abs() == 180.0 && p.y == 80.0)
    );
    assert!(matches!(
        run(vec![parse(forward)], OverlayOp::Union, 40)
            .unwrap_err()
            .kind(),
        crate::error::ErrorKind::Geometry(
            crate::geometry::GeometryErrorKind::GeographicGridWorkLimit { .. }
        )
    ));
}

#[test]
fn chart_grid_selects_a_full_turn_cap_without_publishing_the_cut() {
    use crate::geometry::relate::Loc;
    let frame = crate::geographic::GeographicFrame::crs84();
    let model = crate::crs::metric_model(Some("OGC:CRS84")).unwrap();
    let metric = crate::crs::GeodesicMetric::from_model(&model).unwrap();
    let access = || Ok(&metric);
    let context =
        SourceArcContext::new(crate::geometry::TopologyDomain::Chart(frame), Some(&access));
    let run = |shapes, op, budget| {
        let input = rows(shapes, &[]);
        let mut work = GridWork::new("Chart full-turn cap", budget);
        GeographicGrid {
            size: (1.0, 1.0),
            origin: (0.0, 0.0),
            context: &context,
            work: &mut work,
        }
        .aggregate(&input, op)
    };
    let choose = |shapes, op| ready(run(shapes, op, 500_000).unwrap());
    let locate = |shape: &Shape, point| {
        let view = crate::geographic::ScalarGeographicView::try_new(frame, shape).unwrap();
        topology::ExactGeographicTopology::from_views(frame, std::iter::once(view))
            .unwrap()
            .locate_point(point)
            .unwrap()
            .area
    };
    let forward = "POLYGON((0 70,90 75,180 80,-90 75,0 70))";
    let reverse = "POLYGON((0 70,-90 75,180 80,90 75,0 70))";
    let off_grid = "POLYGON((0 70.25,90 75.25,180 80.25,-90 75.25,0 70.25))";
    for source in [forward, reverse, off_grid] {
        let original = parse(source);
        let result = choose(vec![original], OverlayOp::Union);
        let Shape::Polygon(polygon) = &result else {
            panic!("expected a cap: {result:?}");
        };
        let mut stations = polygon
            .shell()
            .unwrap()
            .coords()
            .points()
            .skip(1)
            .map(|p| (p.x, p.y))
            .collect::<Vec<_>>();
        stations.sort_unstable_by(|a, b| a.0.total_cmp(&b.0));
        assert_eq!(stations, [
            (-180.0, 80.0),
            (-90.0, 75.0),
            (0.0, 70.0),
            (90.0, 75.0)
        ]);
        for (x, y, loc) in [
            (45.0, 85.0, Loc::Interior),
            (45.0, -85.0, Loc::Exterior),
            (45.0, 74.0, Loc::Interior),
            (170.0, 79.0, Loc::Exterior),
            (90.0, 75.0, Loc::Boundary),
            (-180.0, 80.0, Loc::Boundary),
        ] {
            let point = crate::geometry::Point::new_raw_xy(x, y);
            assert_eq!(locate(&parse(forward), point), loc);
            assert_eq!(locate(&result, point), loc);
            let probe = Shape::Point(point);
            let hit = choose(vec![probe.clone(), result.clone()], OverlayOp::Intersection);
            if loc == Loc::Exterior {
                assert!(hit.is_empty());
            } else {
                assert_eq!(hit, probe);
            }
        }
    }
    // The first widest port gap from the signed seam is [-180,-90].
    // Its midpoint becomes an authored collinear station in this
    // control, so the cut must move rather than delete the station.
    let authored = parse("POLYGON((0 70,90 75,180 80,-135 78,-90 76,0 70))");
    let p = crate::geometry::Point::new_raw_xy(-135.0, 78.0);
    let Shape::Polygon(result) = choose(vec![authored.clone()], OverlayOp::Union) else {
        panic!("missing authored cap");
    };
    assert!(result.shell().unwrap().coords().points().any(|q| q == p));
    assert_eq!(
        choose(vec![Shape::Point(p), authored], OverlayOp::Intersection),
        Shape::Point(p)
    );
    assert!(matches!(
        run(vec![parse(forward)], OverlayOp::Union, 40)
            .unwrap_err()
            .kind(),
        crate::error::ErrorKind::Geometry(
            crate::geometry::GeometryErrorKind::GeographicGridWorkLimit { .. }
        )
    ));
}

#[test]
fn chart_grid_reingresses_native_full_turn_belts_and_measured_contacts() {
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
    let context =
        SourceArcContext::new(crate::geometry::TopologyDomain::Chart(frame), Some(&access));
    let run = |shapes, op| {
        let mut work = GridWork::new("native full-turn Chart grid", 750_000);
        ready(
            GeographicGrid {
                size: (1., 1.),
                origin: (0., 0.),
                context: &context,
                work: &mut work,
            }
            .aggregate(&rows(shapes, &[]), op)
            .unwrap(),
        )
    };
    for reverse in [false, true] {
        let lower = parse(if reverse {
            "POLYGON ZM((0 78 0 10,-100 78 60 10,-200 78 20 10,100 78 90 10,0 78 0 10))"
        } else {
            "POLYGON ZM((0 78 0 10,100 78 90 10,200 78 20 10,-100 78 60 10,0 78 0 10))"
        });
        let upper = parse("POLYGON((5 86.25,105 86.25,-195 86.25,-95 86.25,5 86.25))");
        let belt = run(vec![lower.clone(), upper], OverlayOp::Difference);
        let Shape::Polygon(polygon) = &belt else {
            panic!("expected a native periodic belt")
        };
        assert_eq!(polygon.rings().len(), 2);
        assert!(
            polygon
                .rings()
                .flat_map(|ring| ring.coords().points())
                .all(|p| p.x != 0. || p.y == 78.)
        );
        for (y, included) in [(77, false), (82, true), (90, false)] {
            let probe = parse(&format!("POINT(10 {y})"));
            assert_eq!(
                !run(vec![belt.clone(), probe], OverlayOp::Intersection).is_empty(),
                included
            );
        }
        // The two distinct source parallels snap to one cap boundary.
        // Its authored seam samples the second row at 5/100 of its
        // original signed crossing, not at the computational cut.
        let contact = parse(if reverse {
            "POLYGON ZM((15 78.25 100 10,-105 78.25 160 10,195 78.25 50 10,105 78.25 190 10,15 78.25 100 10))"
        } else {
            "POLYGON ZM((15 78.25 100 10,105 78.25 190 10,195 78.25 50 10,-105 78.25 160 10,15 78.25 100 10))"
        });
        let operands = if reverse {
            vec![contact, lower]
        } else {
            vec![lower, contact]
        };
        let cap = run(operands, OverlayOp::Intersection);
        let Shape::Polygon(polygon) = &cap else {
            panic!("expected one measured forced parallel")
        };
        assert_eq!(polygon.shell().unwrap().coords().points().count(), 9);
        assert_eq!(
            run(
                vec![cap.clone(), parse("POINT(200 78)")],
                OverlayOp::Intersection
            ),
            parse("POINT ZM(-200 78 37.75 10)")
        );
        assert!(
            run(
                vec![cap.clone(), parse("POINT(10 77)")],
                OverlayOp::Intersection
            )
            .is_empty()
        );
        assert_eq!(
            run(vec![cap, parse("POINT(10 79)")], OverlayOp::Intersection),
            parse("POINT(10 79)")
        );
    }
}

#[test]
fn chart_grid_measures_periodic_caps_and_belts_without_cut_donors() {
    let frame = crate::geographic::GeographicFrame::crs84();
    let model = crate::crs::metric_model(Some("OGC:CRS84")).unwrap();
    let metric = crate::crs::GeodesicMetric::from_model(&model).unwrap();
    let access = || Ok(&metric);
    let context =
        SourceArcContext::new(crate::geometry::TopologyDomain::Chart(frame), Some(&access));
    let run = |shapes, op, y_step| {
        let mut work = GridWork::new("Chart periodic original fields", 500_000);
        ready(
            GeographicGrid {
                size: (1.0, y_step),
                origin: (0.0, 0.0),
                context: &context,
                work: &mut work,
            }
            .aggregate(&rows(shapes, &[]), op)
            .unwrap(),
        )
    };
    for reverse in [false, true] {
        let cap = parse(if reverse {
            "POLYGON ZM((0 70 10 100,-90 75 10 100,170 80 10 100,90 75 10 100,0 70 10 100))"
        } else {
            "POLYGON ZM((0 70 10 100,90 75 10 100,170 80 10 100,-90 75 10 100,0 70 10 100))"
        });
        let mark = parse("POINT ZM(175 79.75 70 100)");
        let detached = parse("POINT ZM(175 77 123 321)");
        let mut inputs = vec![cap.clone(), mark, detached.clone()];
        if reverse {
            inputs.reverse();
        }
        let Shape::GeometryCollection(union) = run(inputs, OverlayOp::Union, 1.0) else {
            panic!("original cap and detached point must survive");
        };
        assert_eq!(union.iter().count(), 2);
        assert!(union.iter().any(|p| p == &detached));
        let region = union
            .iter()
            .find(|p| matches!(p, Shape::Polygon(_)))
            .unwrap();
        let Shape::Polygon(polygon) = region else {
            unreachable!()
        };
        let mut actual = polygon
            .shell()
            .unwrap()
            .coords()
            .points()
            .skip(1)
            .map(|p| (p.x, p.y, p.z(), p.m()))
            .collect::<Vec<_>>();
        actual.sort_unstable_by(|a, b| a.0.total_cmp(&b.0));
        assert_eq!(actual, [
            (-90.0, 75.0, Some(10.0), Some(100.0)),
            (0.0, 70.0, Some(10.0), Some(100.0)),
            (90.0, 75.0, Some(10.0), Some(100.0)),
            (170.0, 80.0, Some(10.0), Some(100.0)),
            (175.0, 80.0, Some(40.0), Some(100.0))
        ]);
        assert_eq!(
            run(
                vec![region.clone(), parse("POINT(175 80)")],
                OverlayOp::Intersection,
                1.0
            ),
            parse("POINT ZM(175 80 40 100)")
        );
        assert!(run(vec![region.clone(), detached], OverlayOp::Intersection, 1.0).is_empty());
        let seam = parse(if reverse {
            "POINT ZM(-180 79.5 90 100)"
        } else {
            "POINT ZM(180 79.5 90 100)"
        });
        assert_eq!(
            run(vec![cap.clone(), seam], OverlayOp::Intersection, 0.5),
            parse("POINT ZM(-180 79.5 50 100)")
        );

        let upper = parse(if reverse {
            "POLYGON Z((0 81 30,-90 82 30,170 84 30,90 82 30,0 81 30))"
        } else {
            "POLYGON Z((0 81 30,90 82 30,170 84 30,-90 82 30,0 81 30))"
        });
        let belt = run(vec![cap, upper], OverlayOp::Difference, 1.0);
        let Shape::Polygon(polygon) = &belt else {
            panic!("expected one occupied belt");
        };
        assert_eq!(polygon.rings().len(), 2);
        let mut ring_fields = polygon
            .rings()
            .map(|ring| {
                let records = ring.coords().points().skip(1).collect::<Vec<_>>();
                assert_eq!(records.len(), 4);
                assert!(
                    records
                        .iter()
                        .all(|p| p.x.abs() != 180.0 && p.m().is_none())
                );
                let z = records[0].z().unwrap();
                assert!(records.iter().all(|p| p.z() == Some(z)));
                z
            })
            .collect::<Vec<_>>();
        ring_fields.sort_unstable_by(f64::total_cmp);
        assert_eq!(ring_fields, [10.0, 30.0]);
        for (probe, member) in [
            ("POINT(0 75)", true),
            ("POINT(0 85)", false),
            ("POINT(0 65)", false),
        ] {
            assert_eq!(
                !run(
                    vec![belt.clone(), parse(probe)],
                    OverlayOp::Intersection,
                    1.0
                )
                .is_empty(),
                member
            );
        }
    }
}

#[test]
fn chart_grid_selects_the_forced_common_polar_meridian() {
    use crate::geometry::relate::Loc;
    use crate::geometry::{Strictness, TopologyDomain};
    let frame = crate::geographic::GeographicFrame::crs84();
    let domain = TopologyDomain::Chart(frame);
    let model = crate::crs::metric_model(Some("OGC:CRS84")).unwrap();
    let metric = crate::crs::GeodesicMetric::from_model(&model).unwrap();
    let access = || Ok(&metric);
    let context = SourceArcContext::new(domain, Some(&access));
    let left = "POLYGON((-4 80,1.75 80,1.75 90,-4 90,-4 80))";
    let reverse = "POLYGON((-4 80,-4 90,1.75 90,1.75 80,-4 80))";
    let right = "POLYGON((2.125 80,8 80,8 90,2.125 90,2.125 80))";
    let slanted = "POLYGON((2.125 80,8 80,8 90,2.25 90,2.125 80))";
    let run = |shapes, op, budget| {
        let input = rows(shapes, &[]);
        let mut work = GridWork::new("Chart forced pole meridian", budget);
        GeographicGrid {
            size: (1.0, 1.0),
            origin: (0.0, 0.0),
            context: &context,
            work: &mut work,
        }
        .aggregate(&input, op)
    };
    let select = |shapes, op| ready(run(shapes, op, 500_000).unwrap());
    let assert_meridian = |shape: &Shape| {
        let Shape::LineString(line) = shape else {
            panic!("expected one meridian, got {shape:?}")
        };
        let mut stations = line
            .points()
            .map(|p| {
                assert_eq!(p.x, 2.0);
                p.y
            })
            .collect::<Vec<_>>();
        stations.sort_unstable_by(f64::total_cmp);
        assert_eq!(stations, [80.0, 90.0]);
    };
    let locate = |shape: &Shape, x, y| {
        let view = crate::geographic::ScalarGeographicView::try_new(frame, shape).unwrap();
        topology::ExactGeographicTopology::from_views(frame, std::iter::once(view))
            .unwrap()
            .locate_point(crate::geometry::Point::new_raw_xy(x, y))
            .unwrap()
            .area
    };
    for words in [[left, right], [right, reverse], [left, slanted], [
        slanted, reverse,
    ]] {
        let pair: Vec<_> = words.into_iter().map(parse).collect();
        let original =
            overlay_all(&pair, domain, OverlayOp::Intersection, Strictness::Strict).unwrap();
        assert!(matches!(original, Shape::Point(p) if p.y == 90.0));
        let line = select(pair.clone(), OverlayOp::Intersection);
        assert_meridian(&line);
        for x in [2.0, 0.0] {
            let probe = Shape::Point(crate::geometry::Point::new_raw_xy(x, 85.0));
            let reused = select(vec![line.clone(), probe.clone()], OverlayOp::Intersection);
            if x == 2.0 {
                assert_eq!(reused, probe);
            } else {
                assert!(reused.is_empty());
            }
        }
        let union = select(pair, OverlayOp::Union);
        let Shape::Polygon(polygon) = &union else {
            panic!("expected one joined region, got {union:?}")
        };
        assert_eq!(polygon.holes().len(), 0);
        let mut gauges = polygon
            .shell()
            .unwrap()
            .coords()
            .points()
            .filter(|p| p.y == 90.0)
            .map(|p| p.x)
            .collect::<Vec<_>>();
        gauges.sort_unstable_by(f64::total_cmp);
        gauges.dedup();
        assert_eq!(gauges, [-4.0, 8.0]);
        for (x, membership) in [
            (-5.0, Loc::Exterior),
            (-3.0, Loc::Interior),
            (2.0, Loc::Interior),
            (7.0, Loc::Interior),
            (9.0, Loc::Exterior),
        ] {
            assert_eq!(locate(&union, x, 85.0), membership);
            let probe = Shape::Point(crate::geometry::Point::new_raw_xy(x, 85.0));
            let result = select(vec![union.clone(), probe.clone()], OverlayOp::Intersection);
            if membership == Loc::Interior {
                assert_eq!(result, probe);
            } else {
                assert!(result.is_empty());
            }
        }
    }
    // Use the same original approaches with different stored fields
    // to distinguish the owner votes from a fabricated pole gauge.
    let measured = [
        parse("POLYGON ZM((-4 80 10 30,1.75 80 10 30,1.75 90 50 70,-4 90 50 70,-4 80 10 30))"),
        parse("POLYGON ZM((2.125 80 30 30,8 80 30 30,8 90 70 70,2.25 90 70 70,2.125 80 30 30))"),
    ];
    for pair in [measured.to_vec(), vec![
        measured[1].reverse().unwrap(),
        measured[0].reverse().unwrap(),
    ]] {
        let line = select(pair, OverlayOp::Intersection);
        assert_meridian(&line);
        for (probe, expected) in [
            ("POINT(2 80)", "POINT ZM(2 80 20 30)"),
            ("POINT(2 90)", "POINT ZM(2 90 60 70)"),
        ] {
            let hit = overlay_all_with_metric(
                &[line.clone(), parse(probe)],
                domain,
                OverlayOp::Intersection,
                Strictness::Strict,
                &access,
            )
            .unwrap();
            let Shape::Point(hit) = hit else {
                panic!("ordinary measured readback")
            };
            let Shape::Point(expected) = parse(expected) else {
                unreachable!()
            };
            assert_eq!(
                (hit.y, hit.z(), hit.m()),
                (expected.y, expected.z(), expected.m())
            );
        }
    }
    assert!(matches!(
        run(vec![parse(left), parse(right)], OverlayOp::Intersection, 40)
            .unwrap_err()
            .kind(),
        crate::error::ErrorKind::Geometry(
            crate::geometry::GeometryErrorKind::GeographicGridWorkLimit { .. }
        )
    ));
}

#[test]
fn chart_grid_polar_scalar_preserves_closed_host() {
    use crate::geometry::relate::Loc;
    use crate::geometry::{Point, Strictness, TopologyDomain};
    let frame = crate::geographic::GeographicFrame::crs84();
    let domain = TopologyDomain::Chart(frame);
    let sphere = geographiclib_rs::Geodesic::new(6_371_000., 0.);
    let metric = crate::crs::EllipsoidMetric::for_geodesic_at_frame(&sphere, 0, frame);
    let access = || Ok(&metric);
    let context = SourceArcContext::new(domain, Some(&access));
    let sector = parse(
        "POLYGON ZM((-10 70.25 10 30,20 70.25 10 30,20 90 50 70,-10 90 50 70,-10 70.25 10 30))",
    );
    let backed =
        parse("POLYGON ZM((-10 70 10 30,20 70 10 30,20 90 50 70,-10 90 50 70,-10 70 10 30))");
    let point = parse("POINT ZM(5 89.75 92 21)");
    let pole = parse("POINT ZM(5 90 92 21)");
    let read = |parts: &[Shape], op| {
        overlay_all_with_metric(parts, domain, op, Strictness::Lenient, &access).unwrap()
    };
    let view = crate::geographic::ScalarGeographicView::try_new(frame, &sector).unwrap();
    let native =
        topology::ExactGeographicTopology::from_views(frame, std::iter::once(view)).unwrap();
    assert_eq!(
        native
            .locate_point(Point::new_raw_xy(5., 89.75))
            .unwrap()
            .area,
        Loc::Interior
    );
    assert_eq!(
        native
            .locate_point(Point::new_raw_xy(143., 90.))
            .unwrap()
            .area,
        Loc::Boundary
    );
    let intersection = OverlayOp::Intersection;
    assert_eq!(read(&[sector.clone(), point.clone()], intersection), point);
    let Shape::Point(at) = read(&[backed.clone(), pole.clone()], intersection) else {
        panic!("ordinary pole missing")
    };
    assert_eq!((at.y, at.z(), at.m()), (90., Some(64.), None));
    let union = read(&[backed.clone(), pole.clone()], OverlayOp::Union);
    assert!(read(&[union, backed.clone()], OverlayOp::SymmetricDifference).is_empty());
    let run = |parts, op| {
        let mut work = GridWork::new("Chart scalar pole host", 500_000);
        GeographicGrid {
            size: (1., 1.),
            origin: (0., 0.),
            context: &context,
            work: &mut work,
        }
        .aggregate(&rows(parts, &[]), op)
    };
    let union = ready(run(vec![sector.clone(), point.clone()], OverlayOp::Union).unwrap());
    assert!(read(&[union, backed], OverlayOp::SymmetricDifference).is_empty());
    let result = ready(run(vec![sector.clone(), point], intersection).unwrap());
    let authored = ready(run(vec![sector.clone(), pole], intersection).unwrap());
    for shape in [result, authored] {
        let Shape::Point(hit) = read(&[shape, parse("POINT(143 90)")], intersection) else {
            panic!("pole alias lost")
        };
        assert_eq!((hit.y, hit.z(), hit.m()), (90., Some(64.), None));
    }
    let exterior = parse("POINT ZM(30 89.75 92 21)");
    let collapsed = parse("POINT ZM(30 90 92 21)");
    let unit_sector =
        parse("POLYGON ZM((-10 70 10 30,20 70 10 30,20 90 50 70,-10 90 50 70,-10 70 10 30))");
    let Shape::Point(hit) = read(&[unit_sector.clone(), collapsed.clone()], intersection) else {
        panic!("mandatory joint pole lost")
    };
    assert_eq!((hit.y, hit.z(), hit.m()), (90., Some(64.), None));
    let original_union = read(&[sector.clone(), exterior.clone()], OverlayOp::Union);
    assert!(matches!(original_union, Shape::GeometryCollection(_)));
    let backed_union = read(&[unit_sector.clone(), collapsed], OverlayOp::Union);
    assert!(matches!(backed_union, Shape::Polygon(_)));
    assert!(
        read(
            &[backed_union, unit_sector.clone()],
            OverlayOp::SymmetricDifference
        )
        .is_empty()
    );
    let forced_union =
        ready(run(vec![sector.clone(), exterior.clone()], OverlayOp::Union).unwrap());
    assert!(matches!(forced_union, Shape::Polygon(_)));
    assert!(
        read(
            &[forced_union, unit_sector.clone()],
            OverlayOp::SymmetricDifference
        )
        .is_empty()
    );
    assert!(read(&[sector.clone(), exterior.clone()], intersection).is_empty());
    let forced = ready(run(vec![sector.clone(), exterior], intersection).unwrap());
    let Shape::Point(physical) = read(&[forced, parse("POINT(143 90)")], intersection) else {
        panic!("forced pole did not survive ordinary alias readback")
    };
    assert_eq!(
        (physical.y, physical.z(), physical.m()),
        (90., Some(64.), None)
    );
    // A separate point in the same operand must keep its exterior host.
    let marks = parse("MULTIPOINT ZM((30 89.75 92 21),(40 89.625 110 25),(50 89.25 77 6))");
    let reversed = parse("MULTIPOINT ZM((50 89.25 77 6),(40 89.625 110 25),(30 89.75 92 21))");
    let snapped = parse("MULTIPOINT ZM((30 90 92 21),(40 90 110 25),(50 89 77 6))");
    for (x, y) in [(30., 89.75), (40., 89.625), (50., 89.25)] {
        assert_eq!(
            native.locate_point(Point::new_raw_xy(x, y)).unwrap().area,
            Loc::Exterior
        );
    }
    assert!(read(&[sector.clone(), marks.clone()], intersection).is_empty());
    let original_union = read(&[sector.clone(), marks.clone()], OverlayOp::Union);
    for (pin, z) in [
        ("POINT(30 89.75)", 92.),
        ("POINT(40 89.625)", 110.),
        ("POINT(50 89.25)", 77.),
    ] {
        let Shape::Point(hit) = read(&[original_union.clone(), parse(pin)], intersection) else {
            panic!("an original exterior record disappeared")
        };
        assert_eq!(hit.z(), Some(z));
    }
    let pole_alias = parse("POINT(143 90)");
    let Shape::Point(hit) = read(&[unit_sector.clone(), snapped.clone()], intersection) else {
        panic!("two backed scalar records must give one physical pole")
    };
    // Two authored ring limits (50 each) and both stored scalar records.
    assert_eq!((hit.y, hit.z(), hit.m()), (90., Some(75.5), None));
    let expected_union = read(&[unit_sector, snapped], OverlayOp::Union);
    let check_union = |union: Shape| {
        assert!(matches!(union, Shape::GeometryCollection(_)));
        let Shape::Point(survivor) = read(
            &[union.clone(), parse("POINT ZM(50 89 77 6)")],
            intersection,
        ) else {
            panic!("the unrelated exterior scalar disappeared")
        };
        assert_eq!(
            (survivor.x, survivor.y, survivor.z(), survivor.m()),
            (50., 89., Some(77.), Some(6.))
        );
        assert!(
            read(
                &[union, expected_union.clone()],
                OverlayOp::SymmetricDifference
            )
            .is_empty()
        );
    };
    check_union(expected_union.clone());
    for parts in [vec![sector.clone(), marks], vec![reversed, sector.clone()]] {
        let actual = run(parts.clone(), intersection);
        let union = run(parts, OverlayOp::Union);
        assert!(
            matches!(
                (&actual, &union),
                (Ok(GridOutcome::Ready(_)), Ok(GridOutcome::Ready(_)))
            ),
            "I: {actual:?}; U: {union:?}"
        );
        let shape = ready(actual.unwrap());
        let Shape::Point(hit) = read(&[shape, pole_alias.clone()], intersection) else {
            panic!("grid result must read back at the pole alias")
        };
        assert_eq!((hit.y, hit.z(), hit.m()), (90., Some(75.5), None));
        check_union(ready(union.unwrap()));
    }
    // Nearby exterior site at y89 has no polar contact to fabricate.
    let avoidable = parse("POINT(30 89.25)");
    assert!(ready(run(vec![sector, avoidable], intersection).unwrap()).is_empty());
}

#[test]
fn chart_grid_wrapped_polar_terminal_has_an_ordinary_word() {
    use crate::geometry::relate::Loc;
    use crate::geometry::{Point, Strictness, TopologyDomain};
    let frame = crate::geographic::GeographicFrame::crs84();
    let domain = TopologyDomain::Chart(frame);
    let sphere = geographiclib_rs::Geodesic::new(6_371_000., 0.);
    let metric = crate::crs::EllipsoidMetric::for_geodesic_at_frame(&sphere, 0, frame);
    let access = || Ok(&metric);
    let context = SourceArcContext::new(domain, Some(&access));
    let original = parse(
        "POLYGON ZM((170 70.25 10 30,-160 70.25 10 30,-160 90 50 70,170 90 50 70,170 70.25 10 30))",
    );
    let backed =
        parse("POLYGON ZM((170 70 10 30,-160 70 10 30,-160 90 50 70,170 90 50 70,170 70 10 30))");
    let near = parse("LINESTRING ZM(175 87 91 20,175 89.75 92 21)");
    let pole = parse("LINESTRING ZM(175 87 91 20,175 90 92 21)");
    let read = |parts: &[Shape], op| {
        overlay_all_with_metric(parts, domain, op, Strictness::Lenient, &access).unwrap()
    };
    let locate = |shape: &Shape, p| {
        let view = crate::geographic::ScalarGeographicView::try_new(frame, shape).unwrap();
        topology::ExactGeographicTopology::from_views(frame, std::iter::once(view))
            .unwrap()
            .locate_point(p)
            .unwrap()
            .area
    };
    let intersection = OverlayOp::Intersection;
    assert_eq!(
        locate(&original, Point::new_raw_xy(175., 89.75)),
        Loc::Interior
    );
    assert_eq!(locate(&backed, Point::new_raw_xy(143., 90.)), Loc::Boundary);
    assert_eq!(read(&[original.clone(), near.clone()], intersection), near);
    let clipped = read(&[backed.clone(), pole.clone()], intersection);
    let Shape::LineString(line) = &clipped else {
        panic!("expected the backed meridian: {clipped:?}")
    };
    let mut ends = line.points().collect::<Vec<_>>();
    ends.sort_unstable_by(|a, b| a.y.total_cmp(&b.y));
    assert_eq!(ends.len(), 2);
    assert_eq!(
        (ends[0].x, ends[0].y, ends[0].z(), ends[0].m()),
        (175., 87., Some(91.), None)
    );
    assert_eq!((ends[1].x, ends[1].y, ends[1].m()), (175., 90., None));
    let union = read(&[backed.clone(), pole.clone()], OverlayOp::Union);
    assert!(matches!(union, Shape::Polygon(_)), "{union:?}");
    assert!(read(&[union, backed.clone()], OverlayOp::SymmetricDifference).is_empty());
    let run = |parts, op| {
        let mut work = GridWork::new("Chart mandatory polar wire endpoint", 500_000);
        GeographicGrid {
            size: (1., 1.),
            origin: (0., 0.),
            context: &context,
            work: &mut work,
        }
        .aggregate(&rows(parts, &[]), op)
    };
    for source in [pole, near] {
        let actual = ready(run(vec![original.clone(), source.clone()], intersection).unwrap());
        assert_eq!(actual, clipped);
        let Shape::Point(alias) = read(&[actual, parse("POINT(12 90)")], intersection) else {
            panic!("pole alias missing")
        };
        assert_eq!((alias.y, alias.z(), alias.m()), (90., Some(64.), None));
        let actual = ready(run(vec![original.clone(), source], OverlayOp::Union).unwrap());
        assert!(read(&[actual, backed.clone()], OverlayOp::SymmetricDifference).is_empty());
    }
    // The retained cut joins the shell across the seam but does not
    // move this separate incoming ray into its open occupied sector.
    let outside = parse("LINESTRING ZM(160 87 91 20,160 89.75 92 21)");
    let backed_outside = parse("LINESTRING ZM(160 87 91 20,160 90 92 21)");
    assert_eq!(
        locate(&original, Point::new_raw_xy(160., 89.75)),
        Loc::Exterior
    );
    assert_eq!(locate(&backed, Point::new_raw_xy(160., 89.)), Loc::Exterior);
    assert!(read(&[original.clone(), outside.clone()], intersection).is_empty());
    let expected = read(&[backed.clone(), backed_outside.clone()], intersection);
    let actual = ready(run(vec![original.clone(), outside.clone()], intersection).unwrap());
    for shape in [expected, actual] {
        assert!(
            matches!(shape, Shape::Point(_)),
            "the wrapped shell can gain only a point: {shape:?}"
        );
        let Shape::Point(hit) = read(&[shape, parse("POINT(12 90)")], intersection) else {
            panic!("wrapped exterior endpoint alias lost")
        };
        assert_eq!((hit.y, hit.z(), hit.m()), (90., Some(64.), None));
    }
    let expected = read(&[backed, backed_outside], OverlayOp::Union);
    let actual = ready(run(vec![original, outside], OverlayOp::Union).unwrap());
    assert!(
        matches!(actual, Shape::GeometryCollection(_)),
        "wrapped exterior wire must survive Union"
    );
    assert!(read(&[actual, expected], OverlayOp::SymmetricDifference).is_empty());
}

#[test]
fn chart_grid_reviews_authored_and_approached_mixed_pole_endpoints() {
    use crate::geometry::relate::Loc;
    use crate::geometry::{Point, Strictness, TopologyDomain};
    let frame = crate::geographic::GeographicFrame::crs84();
    let domain = TopologyDomain::Chart(frame);
    let sphere = geographiclib_rs::Geodesic::new(6_371_000., 0.);
    let metric = crate::crs::EllipsoidMetric::for_geodesic_at_frame(&sphere, 0, frame);
    let access = || Ok(&metric);
    let context = SourceArcContext::new(domain, Some(&access));
    let original = parse(
        "POLYGON ZM((-10 70.25 10 30,20 70.25 10 30,20 90 50 70,-10 90 50 70,-10 70.25 10 30))",
    );
    let backed =
        parse("POLYGON ZM((-10 70 10 30,20 70 10 30,20 90 50 70,-10 90 50 70,-10 70 10 30))");
    let near = parse("LINESTRING ZM(5 87 91 20,5 89.75 92 21)");
    let pole = parse("LINESTRING ZM(5 87 91 20,5 90 92 21)");
    let read = |parts: &[Shape], op| {
        overlay_all_with_metric(parts, domain, op, Strictness::Lenient, &access).unwrap()
    };
    let locate = |shape: &Shape, p| {
        let view = crate::geographic::ScalarGeographicView::try_new(frame, shape).unwrap();
        topology::ExactGeographicTopology::from_views(frame, std::iter::once(view))
            .unwrap()
            .locate_point(p)
            .unwrap()
            .area
    };
    let intersection = OverlayOp::Intersection;
    assert_eq!(
        locate(&original, Point::new_raw_xy(5., 89.75)),
        Loc::Interior
    );
    assert_eq!(locate(&backed, Point::new_raw_xy(143., 90.)), Loc::Boundary);
    assert_eq!(read(&[original.clone(), near.clone()], intersection), near);
    let clipped = read(&[backed.clone(), pole.clone()], intersection);
    let Shape::LineString(line) = &clipped else {
        panic!("expected the backed meridian: {clipped:?}")
    };
    let mut ends = line.points().collect::<Vec<_>>();
    ends.sort_unstable_by(|a, b| a.y.total_cmp(&b.y));
    assert_eq!(ends.len(), 2);
    assert_eq!(
        (ends[0].x, ends[0].y, ends[0].z(), ends[0].m()),
        (5., 87., Some(91.), None)
    );
    assert_eq!((ends[1].x, ends[1].y, ends[1].m()), (5., 90., None));
    let union = read(&[backed.clone(), pole.clone()], OverlayOp::Union);
    assert!(matches!(union, Shape::Polygon(_)), "{union:?}");
    assert!(read(&[union, backed.clone()], OverlayOp::SymmetricDifference).is_empty());
    let run = |parts, op, limit| {
        let mut work = GridWork::new("Chart mandatory polar wire endpoint", limit);
        GeographicGrid {
            size: (1., 1.),
            origin: (0., 0.),
            context: &context,
            work: &mut work,
        }
        .aggregate(&rows(parts, &[]), op)
    };
    for source in [pole, near] {
        let actual = ready(
            run(
                vec![original.clone(), source.clone()],
                intersection,
                500_000,
            )
            .unwrap(),
        );
        assert_eq!(actual, clipped);
        let Shape::Point(alias) = read(&[actual, parse("POINT(143 90)")], intersection) else {
            panic!("ordinary pole alias lost");
        };
        assert_eq!((alias.y, alias.z(), alias.m()), (90., Some(64.), None));
        let union = ready(run(vec![original.clone(), source], OverlayOp::Union, 500_000).unwrap());
        assert!(read(&[union, backed.clone()], OverlayOp::SymmetricDifference).is_empty());
    }
    let exterior = parse("LINESTRING ZM(30 87 91 20,30 89.75 92 21)");
    let backed_exterior = parse("LINESTRING ZM(30 87 91 20,30 90 92 21)");
    assert!(read(&[original.clone(), exterior.clone()], intersection).is_empty());
    assert_eq!(
        locate(&original, Point::new_raw_xy(30., 89.75)),
        Loc::Exterior
    );
    assert_eq!(locate(&backed, Point::new_raw_xy(30., 89.)), Loc::Exterior);
    let pole_hit = read(&[backed.clone(), backed_exterior.clone()], intersection);
    let Shape::Point(at) = &pole_hit else {
        panic!("only the backed endpoint can touch")
    };
    assert_eq!((at.y, at.z(), at.m()), (90., Some(64.), None));
    let ordinary_union = read(&[backed.clone(), backed_exterior], OverlayOp::Union);
    let actual = ready(
        run(
            vec![original.clone(), exterior.clone()],
            intersection,
            500_000,
        )
        .unwrap(),
    );
    assert!(
        matches!(actual, Shape::Point(_)),
        "only the terminal may intersect"
    );
    let alias = parse("POINT(143 90)");
    let Shape::Point(at) = read(&[actual, alias.clone()], intersection) else {
        panic!("ordinary alias must read back the endpoint-only intersection")
    };
    assert_eq!((at.y, at.z(), at.m()), (90., Some(64.), None));
    let union = ready(run(vec![original.clone(), exterior], OverlayOp::Union, 500_000).unwrap());
    let check_tail = |shape: &Shape| {
        let Shape::GeometryCollection(parts) = shape else {
            panic!("the exterior tail must survive union")
        };
        assert_eq!(parts.len(), 2);
        let wire = parts
            .iter()
            .find(|part| matches!(part, Shape::LineString(_)))
            .unwrap();
        let Shape::Point(below) = read(&[wire.clone(), parse("POINT(30 87)")], intersection) else {
            panic!("exterior collar disappeared")
        };
        assert_eq!((below.x, below.y, below.z()), (30., 87., Some(91.)));
        let Shape::Point(pole) = read(&[wire.clone(), alias.clone()], intersection) else {
            panic!("tail does not reach the authored pole alias")
        };
        (below.m(), pole.z(), pole.m())
    };
    assert_eq!(check_tail(&union), check_tail(&ordinary_union));
    assert!(read(&[union, ordinary_union], OverlayOp::SymmetricDifference).is_empty());
    // This neighboring terminal does not reach the pole. Snapping
    // cannot fabricate either a point or a shared meridian extent.
    let detached = parse("LINESTRING(30 87,30 89.25)");
    assert!(
        ready(run(vec![original.clone(), detached], intersection, 500_000).unwrap()).is_empty()
    );
    // Both complete affine approaches stay in the x=20 inverse
    // column. The physical pole's gauge cannot change either open ray.
    let moved_ray = parse("LINESTRING ZM(20.25 87 91 20,20.25 89.75 92 21)");
    let image = parse("LINESTRING ZM(20 87 91 20,20 90 92 21)");
    assert_eq!(
        locate(&original, Point::new_raw_xy(20.25, 88.)),
        Loc::Exterior
    );
    assert!(read(&[original.clone(), moved_ray.clone()], intersection).is_empty());
    assert!(read(&[image.clone(), backed.clone()], OverlayOp::Difference).is_empty());
    assert!(
        read(
            &[read(&[image.clone(), backed.clone()], intersection), image],
            OverlayOp::SymmetricDifference
        )
        .is_empty()
    );
    let Shape::Point(rim_sample) = read(&[original.clone(), parse("POINT(20 87)")], intersection)
    else {
        panic!("original rim sample")
    };
    for reverse in [false, true] {
        let wire = if reverse {
            moved_ray.reverse().unwrap()
        } else {
            moved_ray.clone()
        };
        let sector = if reverse {
            original.reverse().unwrap()
        } else {
            original.clone()
        };
        let pair = if reverse {
            vec![wire.clone(), sector.clone()]
        } else {
            vec![sector.clone(), wire.clone()]
        };
        let joined = ready(run(pair.clone(), OverlayOp::Union, 500_000).unwrap());
        assert!(matches!(joined, Shape::Polygon(_)), "{joined:?}");
        assert!(
            read(
                &[joined.clone(), backed.clone()],
                OverlayOp::SymmetricDifference
            )
            .is_empty()
        );
        let shared = ready(run(pair, intersection, 500_000).unwrap());
        assert!(
            read(
                &[shared.clone(), parse("LINESTRING(20 87,20 90)")],
                OverlayOp::SymmetricDifference
            )
            .is_empty()
        );
        for result in [shared, joined] {
            let Shape::Point(base) = read(&[result, parse("POINT(20 87)")], intersection) else {
                panic!("retained lower station")
            };
            assert!(
                (base.z().unwrap() - f64::midpoint(91., rim_sample.z().unwrap())).abs() < 1e-9,
                "{base:?}"
            );
            assert_eq!(base.m(), None);
        }
        assert!(ready(run(vec![wire, sector], OverlayOp::Difference, 500_000).unwrap()).is_empty());
    }
    // Independent stored mark plus the one already-proved exterior terminal.
    let wire = parse("LINESTRING ZM(30 87 91 20,30 89.75 92 21)");
    let mark = parse("POINT ZM(40 89.625 110 25)");
    let snapped_wire = parse("LINESTRING ZM(30 87 91 20,30 90 92 21)");
    let snapped_mark = parse("POINT ZM(40 90 110 25)");
    assert!(
        read(
            &[original.clone(), wire.clone(), mark.clone()],
            intersection
        )
        .is_empty()
    );
    assert_eq!(
        locate(&original, Point::new_raw_xy(40., 89.625)),
        Loc::Exterior
    );
    assert!(read(&[wire.clone(), mark.clone()], intersection).is_empty());
    let sector =
        parse("POLYGON ZM((-10 70 10 30,20 70 10 30,20 90 50 70,-10 90 50 70,-10 70 10 30))");
    let hit = read(
        &[sector.clone(), snapped_wire.clone(), snapped_mark.clone()],
        intersection,
    );
    let Shape::Point(hit) = hit else {
        panic!("simultaneous selected contact is only the physical pole")
    };
    assert_eq!((hit.y, hit.z(), hit.m()), (90., Some(75.5), None));
    let union = read(
        &[sector.clone(), snapped_wire.clone(), snapped_mark],
        OverlayOp::Union,
    );
    let wire_union = read(&[sector, snapped_wire], OverlayOp::Union);
    assert!(matches!(union, Shape::GeometryCollection(_)));
    assert!(read(&[union.clone(), wire_union], OverlayOp::SymmetricDifference).is_empty());
    let expected_tail_fields = check_tail(&union);
    let reversed = parse("LINESTRING ZM(30 89.75 92 21,30 87 91 20)");
    for inputs in [vec![original.clone(), wire.clone(), mark], vec![
        parse("POINT ZM(40 89.625 110 25)"),
        reversed,
        original.clone(),
    ]] {
        let actual = ready(run(inputs.clone(), intersection, 500_000).unwrap());
        assert!(
            matches!(actual, Shape::Point(_)),
            "the two transfers may gain only the pole"
        );
        let Shape::Point(hit) = read(&[actual, alias.clone()], intersection) else {
            panic!("mixed pole failed re-ingress")
        };
        assert_eq!((hit.y, hit.z(), hit.m()), (90., Some(75.5), None));
        let actual = ready(run(inputs, OverlayOp::Union, 500_000).unwrap());
        assert_eq!(check_tail(&actual), expected_tail_fields);
        assert!(read(&[actual, union.clone()], OverlayOp::SymmetricDifference).is_empty());
    }
    let near_mark = parse("POINT ZM(40 89.25 110 25)");
    let result = ready(
        run(
            vec![original.clone(), wire.clone(), near_mark.clone()],
            intersection,
            500_000,
        )
        .unwrap(),
    );
    assert!(
        result.is_empty(),
        "the off-pole mark did not meet the sector or the tail"
    );
    let union = ready(
        run(
            vec![original.clone(), wire, near_mark],
            OverlayOp::Union,
            500_000,
        )
        .unwrap(),
    );
    let Shape::Point(near) = read(&[union, parse("POINT ZM(40 89 110 25)")], intersection) else {
        panic!("off-pole mark disappeared")
    };
    assert_eq!(
        (near.x, near.y, near.z(), near.m()),
        (40., 89., Some(110.), Some(25.))
    );
    let refusal = run(
        vec![original, parse("LINESTRING(5 87,5 89.75)")],
        intersection,
        40,
    )
    .unwrap_err();
    assert!(matches!(
        refusal.kind(),
        crate::error::ErrorKind::Geometry(GeometryErrorKind::GeographicGridWorkLimit { .. })
    ));
}

#[test]
fn chart_grid_certifies_nonpolar_carriers_in_a_polar_operation() {
    let frame = crate::geographic::GeographicFrame::crs84();
    let sphere = geographiclib_rs::Geodesic::new(6_371_000., 0.);
    let metric = crate::crs::EllipsoidMetric::for_geodesic_at_frame(&sphere, 0, frame);
    let access = || Ok(&metric);
    let context =
        SourceArcContext::new(crate::geometry::TopologyDomain::Chart(frame), Some(&access));
    let run = |shapes, op, budget| {
        let mut work = GridWork::new("mixed polar Chart carriers", budget);
        GeographicGrid {
            size: (1., 1.),
            origin: (0., 0.),
            context: &context,
            work: &mut work,
        }
        .aggregate(&rows(shapes, &[]), op)
    };
    for (a, b, x) in [(-10, 20, 5), (170, -160, 175)] {
        let sector = parse(&format!(
            "POLYGON ZM(({a} 70.25 10 30,{b} 70.25 10 30,{b} 90 50 70,{a} 90 50 70,{a} 70.25 10 30))"
        ));
        let line = parse(&format!("LINESTRING ZM({x} 65 0 30,{x} 80 60 30)"));
        let parts = vec![sector.clone(), line];
        let selected = ready(run(parts.clone(), OverlayOp::Intersection, 500_000).unwrap());
        let Shape::LineString(clipped) = &selected else {
            panic!("expected a clipped meridian");
        };
        let mut points = clipped.points().collect::<Vec<_>>();
        points.sort_unstable_by(|a, b| a.y.total_cmp(&b.y));
        assert_eq!(points.len(), 2);
        // At the original y=70.25 crossing the length clock is
        // 5.25/15 on this spherical meridian, giving Z=21. The
        // original ring contributes Z=10 at the same contact.
        for (p, (y, z)) in points.iter().zip([(70., 15.5), (80., 60.)]) {
            assert_eq!((p.x, p.y, p.m()), (f64::from(x), y, Some(30.)));
            assert!((p.z().unwrap() - z).abs() < 1e-10);
        }
        let probe = parse(&format!("POINT({x} 75)"));
        let Shape::Point(p) =
            ready(run(vec![selected, probe], OverlayOp::Intersection, 500_000).unwrap())
        else {
            panic!("expected a re-ingressed clipped meridian")
        };
        assert_eq!((p.x, p.y, p.m()), (f64::from(x), 75., Some(30.)));
        assert!((p.z().unwrap() - 37.75).abs() < 1e-10);
        // The separate ordinary disk shares a longitude interval but
        // not a pole. There is nothing here for the polar pair rule.
        let disk = parse(&format!(
            "POLYGON(({} 55,{} 55,{} 60,{} 60,{} 55))",
            x - 2,
            x + 2,
            x + 2,
            x - 2,
            x - 2
        ));
        assert!(
            ready(run(vec![sector, disk], OverlayOp::Intersection, 500_000).unwrap()).is_empty()
        );
        assert!(matches!(
            run(parts, OverlayOp::Intersection, 40).unwrap_err().kind(),
            crate::error::ErrorKind::Geometry(GeometryErrorKind::GeographicGridWorkLimit { .. })
        ));
    }
}

#[test]
fn chart_grid_certifies_a_common_wrapped_polar_meridian_on_the_signed_lattice() {
    use crate::geographic::{AngularFactor, GeographicAxisOrientation, GeographicFrame};
    let grad = AngularFactor::try_new("grad", std::f64::consts::PI / 200.).unwrap();
    let frame = GeographicFrame::try_new_with_orientation(
        grad,
        grad,
        std::f64::consts::FRAC_PI_4,
        GeographicAxisOrientation::from_axis_directions(true, false),
    )
    .unwrap();
    let sphere = geographiclib_rs::Geodesic::new(6_371_000., 0.);
    let metric = crate::crs::EllipsoidMetric::for_geodesic_at_frame(&sphere, 0, frame);
    let access = || Ok(&metric);
    let context =
        SourceArcContext::new(crate::geometry::TopologyDomain::Chart(frame), Some(&access));
    let run = |shapes, op| {
        let mut work = GridWork::new("common lifted polar meridian", 750_000);
        GeographicGrid {
            size: (7., 1.),
            origin: (-200., 0.),
            context: &context,
            work: &mut work,
        }
        .aggregate(&rows(shapes, &[]), op)
        .unwrap()
    };
    let left =
        "POLYGON ZM((171 80 10 30,-186.25 80 10 30,-186.25 100 50 70,171 100 50 70,171 80 10 30))";
    let reverse =
        "POLYGON ZM((171 80 10 30,171 100 50 70,-186.25 100 50 70,-186.25 80 10 30,171 80 10 30))";
    let right = "POLYGON ZM((-185.875 80 10 30,-158 80 10 30,-158 100 50 70,-185.875 100 50 70,-185.875 80 10 30))";
    let slant = "POLYGON ZM((-185.875 80 10 30,-158 80 10 30,-158 100 50 70,-185.75 100 50 70,-185.875 80 10 30))";
    let a = parse(left);
    let b = parse(slant);
    let original = overlay_all_with_metric(
        &[a, b],
        crate::geometry::TopologyDomain::Chart(frame),
        OverlayOp::Intersection,
        crate::geometry::Strictness::Strict,
        &access,
    )
    .unwrap();
    assert!(matches!(original, Shape::Point(p) if p.y == 100.));
    // Both ends of the sloped approach lie inside the -186 cell
    // (walls -189.5 and -182.5), just like the exact meridian.
    for words in [[left, right], [right, reverse], [left, slant], [
        slant, reverse,
    ]] {
        let pair = words.into_iter().map(parse).collect::<Vec<_>>();
        let selected = ready(run(pair.clone(), OverlayOp::Intersection));
        let Shape::LineString(line) = &selected else {
            panic!("expected a common original meridian on the negative signed sheet")
        };
        let mut points = line
            .points()
            .map(|p| (p.x, p.y, p.z(), p.m()))
            .collect::<Vec<_>>();
        points.sort_unstable_by(|a, b| a.1.total_cmp(&b.1));
        assert_eq!(points, [
            (-186., 80., Some(10.), Some(30.)),
            (-186., 100., Some(50.), Some(70.))
        ]);
        assert_eq!(
            ready(run(
                vec![selected, parse("POINT(-186 90)")],
                OverlayOp::Intersection
            )),
            parse("POINT ZM(-186 90 30 50)")
        );
        let joined = ready(run(pair, OverlayOp::Union));
        let Shape::Polygon(polygon) = &joined else {
            panic!("expected the joined wrapped sector")
        };
        let mut gauges = polygon
            .shell()
            .unwrap()
            .coords()
            .points()
            .skip(1)
            .filter(|p| p.y == 100.)
            .map(|p| (p.x, p.z(), p.m()))
            .collect::<Vec<_>>();
        gauges.sort_unstable_by(|a, b| a.0.total_cmp(&b.0));
        assert_eq!(gauges, [
            (-158., Some(50.), Some(70.)),
            (171., Some(50.), Some(70.))
        ]);
        assert!(
            polygon
                .shell()
                .unwrap()
                .coords()
                .points()
                .all(|p| p.x.abs() != 200.)
        );
        assert_eq!(
            ready(run(
                vec![joined, parse("POINT(-186 90)")],
                OverlayOp::Intersection
            )),
            parse("POINT(-186 90)")
        );
    }
}

#[test]
fn chart_grid_reuses_a_native_pole_sector_across_the_signed_seam() {
    use crate::geographic::{AngularFactor, GeographicAxisOrientation, GeographicFrame};
    let unit = AngularFactor::try_new("grad", std::f64::consts::PI / 200.).unwrap();
    let frame = GeographicFrame::try_new_with_orientation(
        unit,
        unit,
        std::f64::consts::FRAC_PI_4,
        GeographicAxisOrientation::from_axis_directions(true, false),
    )
    .unwrap();
    let sphere = geographiclib_rs::Geodesic::new(6_371_000., 0.);
    let metric = crate::crs::EllipsoidMetric::for_geodesic_at_frame(&sphere, 0, frame);
    let access = || Ok(&metric);
    let context =
        SourceArcContext::new(crate::geometry::TopologyDomain::Chart(frame), Some(&access));
    let run = |shapes, op| {
        let mut work = GridWork::new("wrapped polar Chart grid", 750_000);
        GeographicGrid {
            size: (1., 1.),
            origin: (0., 0.),
            context: &context,
            work: &mut work,
        }
        .aggregate(&rows(shapes, &[]), op)
        .unwrap()
    };
    for reverse in [false, true] {
        let sector = parse(if reverse {
            "POLYGON ZM((184.25 80.25 10 30,184.25 100 50 70,-184.25 100 50 70,-184.25 80.25 30 30,184.25 80.25 10 30))"
        } else {
            "POLYGON ZM((184.25 80.25 10 30,-184.25 80.25 30 30,-184.25 100 50 70,184.25 100 50 70,184.25 80.25 10 30))"
        });
        let pole = parse("POINT(0 100)"); // The preferred cut is occupied only by a pole alias.
        let mut sources = vec![sector.clone(), pole];
        if reverse {
            sources.reverse();
        }
        let union = ready(run(sources, OverlayOp::Union));
        let Shape::Polygon(polygon) = &union else {
            panic!("the pole probe belongs to the wrapped sector")
        };
        let mut gauges = polygon
            .shell()
            .unwrap()
            .coords()
            .points()
            .skip(1)
            .filter(|p| p.y == 100.)
            .map(|p| (p.x, p.z(), p.m()))
            .collect::<Vec<_>>();
        gauges.sort_unstable_by(|a, b| a.0.total_cmp(&b.0));
        assert_eq!(gauges, [
            (-184., Some(50.), Some(70.)),
            (184., Some(50.), Some(70.))
        ]);
        assert_eq!(polygon.shell().unwrap().coords().points().count(), 5);
        // This alias lies inside the coordinate-only gauge bridge. It
        // selects the same pole and must not become a ring station.
        let alias = ready(run(
            vec![union.clone(), parse("POINT(195 100)")],
            OverlayOp::Intersection,
        ));
        let Shape::Point(p) = alias else {
            panic!("the written gauges re-ingress at one pole")
        };
        assert_eq!((p.y, p.z(), p.m()), (100., Some(50.), Some(70.)));
        assert!([-184., 184., 195.].contains(&p.x));
        assert!(
            ready(run(
                vec![union.clone(), parse("POINT(0 90)")],
                OverlayOp::Intersection
            ))
            .is_empty()
        );
        assert_eq!(
            ready(run(
                vec![union, parse("POINT(195 90)")],
                OverlayOp::Intersection
            )),
            parse("POINT(195 90)")
        );
        let seam = parse(if reverse {
            "POINT ZM(-200 80.25 80 30)"
        } else {
            "POINT ZM(200 80.25 80 30)"
        });
        assert_eq!(
            ready(run(vec![sector.clone(), seam], OverlayOp::Intersection)),
            parse("POINT ZM(-200 80 50 30)")
        );
        let ordinary = |parts: &[Shape], op| {
            overlay_all_with_metric(
                parts,
                crate::geometry::TopologyDomain::Chart(frame),
                op,
                crate::geometry::Strictness::Strict,
                &access,
            )
            .unwrap()
        };
        let i = OverlayOp::Intersection;
        let d = OverlayOp::Difference;
        let raw = parse("POINT ZM(195 99.75 150 70)");
        assert_eq!(ordinary(&[sector.clone(), raw.clone()], i), raw);
        assert!(ordinary(&[sector.clone(), parse("POINT(170 99.75)")], i).is_empty());
        // The two authored meridian endpoints are distinct stored
        // records at the physical pole; the scalar contributes once.
        let sources = if reverse {
            vec![raw.clone(), sector.clone()]
        } else {
            vec![sector.clone(), raw.clone()]
        };
        let point = ready(run(sources.clone(), i));
        let Shape::Point(p) = point else {
            panic!("forced pole")
        };
        assert_eq!(
            (p.y, p.z(), p.m()),
            (100., Some((50. + 50. + 150.) / 3.), Some(70.))
        );
        let union = ready(run(sources, OverlayOp::Union));
        let Shape::Polygon(region) = &union else {
            panic!("sector only")
        };
        assert!(
            !region
                .shell()
                .unwrap()
                .coords()
                .points()
                .any(|p| p.x == 195.)
        );
        for x in [-190, 0, 190] {
            let Shape::Point(p) = ordinary(&[union.clone(), parse(&format!("POINT({x} 100)"))], i)
            else {
                panic!("ordinary pole readback")
            };
            assert_eq!(
                (p.y, p.z(), p.m()),
                (100., Some((50. + 50. + 150.) / 3.), Some(70.))
            );
        }
        assert!(ready(run(vec![raw, sector.clone()], d)).is_empty());
        assert_eq!(
            ready(run(vec![sector, parse("POINT ZM(195 99.25 150 66)")], i)),
            parse("POINT ZM(195 99 150 66)")
        );
    }
}

#[test]
fn chart_grid_keeps_measured_meridians_at_a_native_south_positive_pole() {
    use crate::geographic::{AngularFactor, GeographicAxisOrientation, GeographicFrame};
    let grad = AngularFactor::try_new("grad", std::f64::consts::PI / 200.).unwrap();
    let frame = GeographicFrame::try_new_with_orientation(
        grad,
        grad,
        std::f64::consts::FRAC_PI_4,
        GeographicAxisOrientation::from_axis_directions(true, false),
    )
    .unwrap();
    assert_eq!(
        frame.native_latitude_pole(crate::geographic::GeodeticPole::South),
        100.
    );
    let sphere = geographiclib_rs::Geodesic::new(6_371_000., 0.);
    let metric = crate::crs::EllipsoidMetric::for_geodesic_at_frame(&sphere, 0, frame);
    let access = || Ok(&metric);
    let context =
        SourceArcContext::new(crate::geometry::TopologyDomain::Chart(frame), Some(&access));
    let run = |shapes, op| {
        let mut work = GridWork::new("native measured polar Chart grid", 500_000);
        GeographicGrid {
            size: (1., 1.),
            origin: (0., 0.),
            context: &context,
            work: &mut work,
        }
        .aggregate(&rows(shapes, &[]), op)
        .unwrap()
    };
    let left = "POLYGON ZM((-4 80 10 30,1.75 80 10 30,1.75 100 50 70,-4 100 50 70,-4 80 10 30))";
    let reversed =
        "POLYGON ZM((-4 80 10 30,-4 100 50 70,1.75 100 50 70,1.75 80 10 30,-4 80 10 30))";
    let right =
        "POLYGON ZM((2.125 80 10 30,8 80 10 30,8 100 50 70,2.125 100 50 70,2.125 80 10 30))";
    let false_meridian =
        "POLYGON ZM((2.125 80 10 30,8 80 10 30,8 100 50 70,2.25 100 50 70,2.125 80 10 30))";
    for words in [[left, right], [right, reversed]] {
        let pair = words.into_iter().map(parse).collect::<Vec<_>>();
        let line = ready(run(pair.clone(), OverlayOp::Intersection));
        let Shape::LineString(meridian) = &line else {
            panic!("expected the proved common meridian")
        };
        let mut points = meridian.points().collect::<Vec<_>>();
        points.sort_unstable_by(|a, b| a.y.total_cmp(&b.y));
        assert_eq!(
            points,
            ["POINT ZM(2 80 10 30)", "POINT ZM(2 100 50 70)"].map(|wkt| {
                let Shape::Point(p) = parse(wkt) else {
                    unreachable!()
                };
                p
            })
        );
        assert_eq!(
            ready(run(
                vec![line.clone(), parse("POINT(2 90)")],
                OverlayOp::Intersection
            )),
            parse("POINT ZM(2 90 30 50)")
        );
        assert!(
            ready(run(
                vec![line, parse("POINT(1 90)")],
                OverlayOp::Intersection
            ))
            .is_empty()
        );
        let union = ready(run(pair, OverlayOp::Union));
        let Shape::Polygon(polygon) = &union else {
            panic!("expected joined native polar sectors")
        };
        let mut gauges = polygon
            .shell()
            .unwrap()
            .coords()
            .points()
            .skip(1)
            .filter(|p| p.y == 100.)
            .map(|p| (p.x, p.z(), p.m()))
            .collect::<Vec<_>>();
        gauges.sort_unstable_by(|a, b| a.0.total_cmp(&b.0));
        assert_eq!(gauges, [
            (-4., Some(50.), Some(70.)),
            (8., Some(50.), Some(70.))
        ]);
        let alias = ready(run(
            vec![union, parse("POINT(143 100)")],
            OverlayOp::Intersection,
        ));
        let Shape::Point(p) = alias else {
            panic!("all longitude spellings hit the same physical pole")
        };
        assert_eq!((p.y, p.z(), p.m()), (100., Some(50.), Some(70.)));
        assert!([-4., 8., 143.].contains(&p.x));
    }
    let ordinary = |parts: &[Shape], op| {
        overlay_all_with_metric(
            parts,
            crate::geometry::TopologyDomain::Chart(frame),
            op,
            crate::geometry::Strictness::Strict,
            &access,
        )
        .unwrap()
    };
    let i = OverlayOp::Intersection;
    let u = OverlayOp::Union;
    let x = OverlayOp::SymmetricDifference;
    let a = parse(left);
    let b = parse(false_meridian);
    let Shape::Point(old) = ordinary(&[a.clone(), b.clone()], i) else {
        panic!("only the original physical pole is shared")
    };
    assert_eq!(old.y, 100.);
    let expected = parse("LINESTRING ZM(2 80 10 30,2 100 50 70)");
    for pair in [vec![a.clone(), b.clone()], vec![
        b.reverse().unwrap(),
        parse(reversed),
    ]] {
        let shared = ready(run(pair.clone(), i));
        assert!(ordinary(&[shared.clone(), expected.clone()], x).is_empty());
        assert_eq!(
            ordinary(&[shared, parse("POINT(2 80)")], i),
            parse("POINT ZM(2 80 10 30)")
        );
        let union = ready(run(pair, u));
        for point in ["POINT(0 90)", "POINT(5 90)", "POINT(143 100)"] {
            assert!(!ordinary(&[union.clone(), parse(point)], i).is_empty());
        }
    }
    let leaving =
        parse("POLYGON ZM((2.125 80 10 30,8 80 10 30,8 100 50 70,2.75 100 50 70,2.125 80 10 30))");
    assert!(!matches!(
        run(vec![a, leaving], i),
        GridOutcome::Ready(Shape::LineString(_))
    ));
}

#[test]
fn chart_grid_keeps_authored_pole_meridians_on_round_trip() {
    use crate::geometry::relate::Loc;
    let frame = crate::geographic::GeographicFrame::crs84();
    let metric = crate::crs::GeodesicMetric::from_model(
        &crate::crs::metric_model(Some("OGC:CRS84")).unwrap(),
    )
    .unwrap();
    let access = || Ok(&metric);
    let context =
        SourceArcContext::new(crate::geometry::TopologyDomain::Chart(frame), Some(&access));
    let shell = "POLYGON((-9.75 79.75,9.75 79.75,9.75 90,-9.75 90,-9.75 79.75))";
    let reverse = "POLYGON((-9.75 79.75,-9.75 90,9.75 90,9.75 79.75,-9.75 79.75))";
    let locate = |shape: &Shape, meridian: f64| {
        let view = crate::geographic::ScalarGeographicView::try_new(frame, shape).unwrap();
        let chart =
            topology::ExactGeographicTopology::from_views(frame, std::iter::once(view)).unwrap();
        [
            (-meridian, 85.0),
            (meridian, 85.0),
            (0.0, 85.0),
            (20.0, 85.0),
            (45.0, 90.0),
            (-120.0, 90.0),
        ]
        .map(|(x, y)| {
            chart
                .locate_point(crate::geometry::Point::new_raw_xy(x, y))
                .unwrap()
                .area
        })
    };
    let expected = [
        Loc::Boundary,
        Loc::Boundary,
        Loc::Interior,
        Loc::Exterior,
        Loc::Boundary,
        Loc::Boundary,
    ];
    let run = |parts: Vec<Shape>, op, size, budget| {
        let input = rows(parts, &[]);
        let mut work = GridWork::new("Chart authored pole boundary", budget);
        GeographicGrid {
            size,
            origin: (0.0, 0.0),
            context: &context,
            work: &mut work,
        }
        .aggregate(&input, op)
    };
    for (source, swapped) in [(shell, false), (reverse, true)] {
        let region = parse(source);
        assert_eq!(locate(&region, 9.75), expected);
        let pair = |area: &Shape, probe| {
            if swapped {
                vec![parse(probe), area.clone()]
            } else {
                vec![area.clone(), parse(probe)]
            }
        };
        let area = ready(
            run(
                pair(&region, "POINT(0 85)"),
                OverlayOp::Union,
                (1.0, 1.0),
                500_000,
            )
            .unwrap(),
        );
        let Shape::Polygon(polygon) = &area else {
            panic!("the occupied wedge absorbs the interior probe")
        };
        let mut gauges = polygon
            .shell()
            .unwrap()
            .coords()
            .points()
            .skip(1)
            .filter(|p| p.y == 90.0)
            .map(|p| p.x)
            .collect::<Vec<_>>();
        gauges.sort_unstable_by(f64::total_cmp);
        assert_eq!(gauges, [-10.0, 10.0]);
        assert_eq!(locate(&area, 10.0), expected);
        for (original, snapped) in [
            ("POINT(-9.75 85)", "POINT(-10 85)"),
            ("POINT(9.75 85)", "POINT(10 85)"),
            ("POINT(0 85)", "POINT(0 85)"),
        ] {
            assert_eq!(
                ready(
                    run(
                        pair(&region, original),
                        OverlayOp::Intersection,
                        (1.0, 1.0),
                        500_000
                    )
                    .unwrap()
                ),
                parse(snapped)
            );
            assert_eq!(
                ready(
                    run(
                        pair(&area, snapped),
                        OverlayOp::Intersection,
                        (1.0, 1.0),
                        500_000
                    )
                    .unwrap()
                ),
                parse(snapped)
            );
        }
        assert!(
            ready(
                run(
                    pair(&area, "POINT(20 85)"),
                    OverlayOp::Intersection,
                    (1.0, 1.0),
                    500_000
                )
                .unwrap()
            )
            .is_empty()
        );
    }
    assert!(matches!(
        run(
            vec![parse(shell), parse("POINT(0 85)")],
            OverlayOp::Union,
            (1.0, 7.0),
            500_000
        )
        .unwrap(),
        GridOutcome::Unresolved(_)
    ));
    assert!(matches!(
        run(
            vec![parse(shell), parse("POINT(0 85)")],
            OverlayOp::Union,
            (1.0, 1.0),
            40
        )
        .unwrap_err()
        .kind(),
        crate::error::ErrorKind::Geometry(
            crate::geometry::GeometryErrorKind::GeographicGridWorkLimit { .. }
        )
    ));
}

#[test]
fn chart_grid_reuses_explicit_bounded_shell_and_excluded_hole() {
    use crate::geometry::relate::Loc;
    use crate::geometry::types::SurfaceSide;
    let frame = crate::geographic::GeographicFrame::crs84();
    let metric = crate::crs::GeodesicMetric::from_model(
        &crate::crs::metric_model(Some("OGC:CRS84")).unwrap(),
    )
    .unwrap();
    let access = || Ok(&metric);
    let context =
        SourceArcContext::new(crate::geometry::TopologyDomain::Chart(frame), Some(&access));
    let source = "POLYGON((0.25 0.25,8.25 0.25,8.25 8.25,0.25 8.25,0.25 0.25),(2.25 2.25,6.25 2.25,6.25 6.25,2.25 6.25,2.25 2.25))";
    let reversed = "POLYGON((0.25 0.25,0.25 8.25,8.25 8.25,8.25 0.25,0.25 0.25),(2.25 2.25,2.25 6.25,6.25 6.25,6.25 2.25,2.25 2.25))";
    let sided = |wkt, sides| {
        let Shape::Polygon(polygon) = parse(wkt) else {
            panic!("polygon fixture")
        };
        Shape::Polygon(polygon.with_surface_sides(sides).unwrap())
    };
    let probes = [
        parse("POINT(1 1)"),
        parse("POINT(4 4)"),
        parse("POINT(9 4)"),
    ];
    let membership = |shape: &Shape| {
        let view = crate::geographic::ScalarGeographicView::try_new(frame, shape).unwrap();
        let topology =
            topology::ExactGeographicTopology::from_views(frame, std::iter::once(view)).unwrap();
        probes.each_ref().map(|probe| {
            let Shape::Point(point) = probe else {
                panic!("point fixture")
            };
            topology.locate_point(*point).unwrap().area
        })
    };
    let run = |parts: Vec<Shape>, op, budget| {
        let input = rows(parts, &[]);
        let mut work = GridWork::new("Chart explicit bounded shell and hole", budget);
        GeographicGrid {
            size: (1.0, 1.0),
            origin: (0.0, 0.0),
            context: &context,
            work: &mut work,
        }
        .aggregate(&input, op)
    };
    let expected = [Loc::Interior, Loc::Exterior, Loc::Exterior];
    for (word, sides, swap) in [
        (source, vec![SurfaceSide::Left, SurfaceSide::Right], false),
        (reversed, vec![SurfaceSide::Right, SurfaceSide::Left], true),
    ] {
        let input = sided(word, sides);
        assert_eq!(membership(&input), expected);
        let pair = |area: &Shape, probe: &Shape| {
            if swap {
                vec![probe.clone(), area.clone()]
            } else {
                vec![area.clone(), probe.clone()]
            }
        };
        let snapped = ready(run(pair(&input, &probes[0]), OverlayOp::Union, 500_000).unwrap());
        let Shape::Polygon(polygon) = &snapped else {
            panic!("selected disk absorbs the occupied probe")
        };
        assert_eq!(polygon.rings().len(), 2);
        assert!(polygon.rings().all(|ring| {
            ring.coords().len() == 5
                && ring
                    .coords()
                    .points()
                    .all(|p| p.x.fract() == 0.0 && p.y.fract() == 0.0)
        }));
        assert_eq!(membership(&snapped), expected);
        for (probe, location) in probes.iter().zip(expected) {
            for region in [&input, &snapped] {
                let hit =
                    ready(run(pair(region, probe), OverlayOp::Intersection, 500_000).unwrap());
                if location == Loc::Interior {
                    assert_eq!(&hit, probe);
                } else {
                    assert!(hit.is_empty());
                }
            }
            if location == Loc::Exterior {
                let Shape::GeometryCollection(detached) =
                    ready(run(pair(&input, probe), OverlayOp::Union, 500_000).unwrap())
                else {
                    panic!("unselected probe stays detached")
                };
                assert_eq!(detached.iter().count(), 2);
                assert!(detached.iter().any(|part| part == probe));
            }
        }
        assert!(matches!(
            run(pair(&input, &probes[0]), OverlayOp::Intersection, 40)
                .unwrap_err()
                .kind(),
            crate::error::ErrorKind::Geometry(
                crate::geometry::GeometryErrorKind::GeographicGridWorkLimit { .. }
            )
        ));
    }
    let outside = sided(
        "POLYGON((0 0,4 0,4 4,0 4,0 0),(6 0,8 0,8 2,6 2,6 0))",
        vec![SurfaceSide::Left, SurfaceSide::Right],
    );
    let mut many = vec![sided(source, vec![SurfaceSide::Left, SurfaceSide::Right])];
    many.extend(
        [
            "POINT(1 1)",
            "POINT(1 2)",
            "POINT(1 3)",
            "POINT(1 4)",
            "POINT(1 5)",
            "POINT(1 6)",
            "POINT(1 7)",
            "POINT(7 7)",
        ]
        .into_iter()
        .map(parse),
    );
    let many_union = ready(run(many, OverlayOp::Union, 500_000).unwrap());
    assert!(matches!(&many_union, Shape::Polygon(_)));
    assert_eq!(membership(&many_union), expected);
    let selected = ready(run(vec![outside, probes[0].clone()], OverlayOp::Union, 500_000).unwrap());
    assert_eq!(membership(&selected), [
        Loc::Interior,
        Loc::Boundary,
        Loc::Exterior
    ]);
}

#[test]
fn chart_grid_reuses_background_with_two_disjoint_voids() {
    use crate::geometry::relate::Loc;
    use crate::geometry::types::{SurfaceRing, SurfaceSide};
    let frame = crate::geographic::GeographicFrame::crs84();
    let metric = crate::crs::GeodesicMetric::from_model(
        &crate::crs::metric_model(Some("OGC:CRS84")).unwrap(),
    )
    .unwrap();
    let access = || Ok(&metric);
    let context =
        SourceArcContext::new(crate::geometry::TopologyDomain::Chart(frame), Some(&access));
    let full = Shape::Polygon(crate::geometry::Polygon::full());
    let cutter_a = parse("POLYGON((0.25 0.25,4.25 0.25,4.25 4.25,0.25 4.25,0.25 0.25))");
    let cutter_b = parse("POLYGON((8.25 0.25,12.25 0.25,12.25 4.25,8.25 4.25,8.25 0.25))");
    let boundary = |shape: &Shape| {
        let Shape::Polygon(polygon) = shape else {
            panic!("prepared cutter")
        };
        SurfaceRing::new(polygon.shell().unwrap().clone(), SurfaceSide::Right)
    };
    let oracle = Shape::Polygon(crate::geometry::Polygon::surface(
        boundary(&cutter_a),
        vec![boundary(&cutter_b)],
    ));
    let probes = [
        parse("POINT(2 2)"),
        parse("POINT(10 2)"),
        parse("POINT(6 2)"),
    ];
    let expected = [Loc::Exterior, Loc::Exterior, Loc::Interior];
    let memberships = |shape: &Shape| {
        let view = crate::geographic::ScalarGeographicView::try_new(frame, shape).unwrap();
        let chart =
            topology::ExactGeographicTopology::from_views(frame, std::iter::once(view)).unwrap();
        probes.each_ref().map(|probe| {
            let Shape::Point(p) = probe else {
                panic!("probe fixture")
            };
            chart.locate_point(*p).unwrap().area
        })
    };
    assert_eq!(memberships(&oracle), expected);
    let run = |parts: Vec<Shape>, op, budget| {
        let input = rows(parts, &[]);
        let mut work = GridWork::new("Chart common background and disjoint voids", budget);
        GeographicGrid {
            size: (1.0, 1.0),
            origin: (0.0, 0.0),
            context: &context,
            work: &mut work,
        }
        .aggregate(&input, op)
    };
    let tiny = parse(
        "POLYGON ZM((0.125 0.125 900 700,0.375 0.125 901 701,0.375 0.375 902 702,0.125 0.375 903 703,0.125 0.125 900 700))",
    );
    let two = Shape::Polygon(crate::geometry::Polygon::surface(boundary(&tiny), vec![
        boundary(&parse(
            "POLYGON ZM((8.25 0.25 11 101,12.25 0.25 22 102,12.25 4.25 33 103,8.25 4.25 44 104,8.25 0.25 11 101))",
        )),
    ]));
    let ordinary = |parts: &[Shape], op| {
        overlay_all_with_metric(
            parts,
            crate::geometry::TopologyDomain::Chart(frame),
            op,
            crate::geometry::Strictness::Strict,
            &access,
        )
        .unwrap()
    };
    let i = OverlayOp::Intersection;
    let marker = parse("POINT ZM(0.25 0.25 123 321)");
    assert!(ordinary(&[two.clone(), marker.clone()], i).is_empty());
    assert!(ordinary(&[two.clone(), probes[1].clone()], i).is_empty());
    assert_eq!(ordinary(&[two.clone(), probes[2].clone()], i), probes[2]);
    let surviving_background = Shape::Polygon(crate::geometry::Polygon::surface(
        boundary(&parse(
            "POLYGON ZM((8 0 11 101,12 0 22 102,12 4 33 103,8 4 44 104,8 0 11 101))",
        )),
        Vec::new(),
    ));
    let u = OverlayOp::Union;
    let d = OverlayOp::Difference;
    for area in [two.clone(), two.reverse().unwrap()] {
        let selected = ready(run(vec![area.clone(), marker.clone()], u, 500_000).unwrap());
        assert!(
            ordinary(
                &[selected.clone(), surviving_background.clone()],
                OverlayOp::SymmetricDifference
            )
            .is_empty()
        );
        for (probe, expected) in [
            ("POINT(8 0)", "POINT ZM(8 0 11 101)"),
            ("POINT(12 4)", "POINT ZM(12 4 33 103)"),
        ] {
            assert_eq!(
                ordinary(&[selected.clone(), parse(probe)], i),
                parse(expected)
            );
        }
        assert_eq!(
            ready(run(vec![marker.clone(), area.clone()], i, 500_000).unwrap()),
            parse("POINT ZM(0 0 123 321)")
        );
        assert!(ready(run(vec![marker.clone(), area.clone()], d, 500_000).unwrap()).is_empty());
        assert_eq!(
            ready(run(vec![probes[1].clone(), area], d, 500_000).unwrap()),
            probes[1]
        );
    }
    for cutters in [[&cutter_a, &cutter_b], [&cutter_b, &cutter_a]] {
        let remainder = ready(
            run(
                vec![full.clone(), cutters[0].clone(), cutters[1].clone()],
                OverlayOp::Difference,
                500_000,
            )
            .unwrap(),
        );
        let Shape::Polygon(polygon) = &remainder else {
            panic!("one connected background with two voids")
        };
        assert_eq!(polygon.rings().len(), 2);
        let mut rings = polygon
            .rings()
            .map(|ring| {
                let mut points = ring
                    .coords()
                    .points()
                    .skip(1)
                    .map(|p| (p.x, p.y))
                    .collect::<Vec<_>>();
                points.sort_unstable_by(|a, b| a.0.total_cmp(&b.0).then(a.1.total_cmp(&b.1)));
                points
            })
            .collect::<Vec<_>>();
        rings.sort_unstable_by(|a, b| a[0].0.total_cmp(&b[0].0));
        assert_eq!(rings, [[(0.0, 0.0), (0.0, 4.0), (4.0, 0.0), (4.0, 4.0)], [
            (8.0, 0.0),
            (8.0, 4.0),
            (12.0, 0.0),
            (12.0, 4.0)
        ],]);
        assert_eq!(memberships(&remainder), expected);
        for (probe, side) in probes.iter().zip(expected) {
            let hit = ready(
                run(
                    vec![probe.clone(), remainder.clone()],
                    OverlayOp::Intersection,
                    500_000,
                )
                .unwrap(),
            );
            if side == Loc::Interior {
                assert_eq!(&hit, probe);
            } else {
                assert!(hit.is_empty());
            }
        }
    }
    let off_grid_outer = parse(
        "POLYGON ZM((0.25 0.25 21 101,4.25 0.25 22 102,4.25 4.25 23 103,0.25 4.25 24 104,0.25 0.25 21 101))",
    );
    let measured_second = parse(
        "POLYGON ZM((8.25 0.25 41 401,12.25 0.25 42 402,12.25 4.25 43 403,8.25 4.25 44 404,8.25 0.25 41 401))",
    );
    let inactive =
        parse("POLYGON ZM((1 1 900 700,3 1 900 700,3 3 900 700,1 3 900 700,1 1 900 700))");
    let wire = parse("LINESTRING ZM(5.25 1.25 31 301,7.25 3.25 32 302)");
    let drawn_wire = parse("LINESTRING ZM(5 1 31 301,7 3 32 302)");
    // The second exclusion is active; the one strictly within the
    // primary void has no occupied side in the ordinary source set.
    for keep_second in [false, true] {
        let outer_only = Shape::Polygon(crate::geometry::Polygon::surface(
            boundary(&off_grid_outer),
            keep_second
                .then(|| boundary(&measured_second))
                .into_iter()
                .collect(),
        ));
        let mut exclusions = vec![boundary(&inactive)];
        exclusions.extend(keep_second.then(|| boundary(&measured_second)));
        let nested = Shape::Polygon(crate::geometry::Polygon::surface(
            boundary(&off_grid_outer),
            exclusions,
        ));
        assert!(
            ordinary(
                &[nested.clone(), outer_only.clone()],
                OverlayOp::SymmetricDifference
            )
            .is_empty()
        );
        let drawn = Shape::Polygon(crate::geometry::Polygon::surface(
            boundary(&parse("POLYGON((0 0,4 0,4 4,0 4,0 0))")),
            keep_second
                .then(|| boundary(&parse("POLYGON((8 0,12 0,12 4,8 4,8 0))")))
                .into_iter()
                .collect(),
        ));
        let feasible = ready(run(vec![outer_only, wire.clone()], u, 500_000).unwrap());
        assert!(ordinary(&[feasible, drawn.clone()], OverlayOp::SymmetricDifference).is_empty());
        for area in [nested.clone(), nested.reverse().unwrap()] {
            let selected = ready(run(vec![area.clone(), wire.clone()], u, 500_000).unwrap());
            assert!(
                ordinary(
                    &[selected.clone(), drawn.clone()],
                    OverlayOp::SymmetricDifference
                )
                .is_empty()
            );
            let Shape::Polygon(polygon) = &selected else {
                panic!("expected the reconstructed background: {selected:?}");
            };
            assert_eq!(polygon.rings().len(), if keep_second { 2 } else { 1 });
            let corner = |x, y| {
                polygon
                    .rings()
                    .flat_map(|ring| ring.coords().points())
                    .find(|point| point.x == x && point.y == y)
                    .unwrap()
            };
            let Shape::Point(expected_corner) = parse("POINT ZM(0 0 21 101)") else {
                unreachable!()
            };
            assert_eq!(
                corner(0., 0.),
                expected_corner,
                "second void: {keep_second}; result: {selected:?}"
            );
            if keep_second {
                let Shape::Point(expected_corner) = parse("POINT ZM(8 0 41 401)") else {
                    unreachable!()
                };
                assert_eq!(corner(8., 0.), expected_corner);
            }
            assert!(ordinary(&[selected, parse("POINT(1 1)")], i).is_empty());
            let hit = ready(run(vec![wire.clone(), area], i, 500_000).unwrap());
            assert_eq!(
                ordinary(&[hit.clone(), parse("POINT(5 1)")], i),
                parse("POINT ZM(5 1 31 301)")
            );
            assert!(
                ordinary(&[hit, drawn_wire.clone()], OverlayOp::SymmetricDifference).is_empty()
            );
        }
    }
    let outer = parse("POLYGON ZM((0 0 21 101,4 0 22 102,4 4 23 103,0 4 24 104,0 0 21 101))");
    let inner = parse("POLYGON ZM((1 1 900 700,3 1 900 700,3 3 900 700,1 3 900 700,1 1 900 700))");
    let background = Shape::Polygon(crate::geometry::Polygon::surface(boundary(&outer), vec![
        boundary(&inner),
    ]));
    let marker = parse("POINT ZM(6 2 123 321)");
    let expected = Shape::Polygon(crate::geometry::Polygon::surface(
        boundary(&outer),
        Vec::new(),
    ));
    for area in [background.clone(), background.reverse().unwrap()] {
        let selected = ready(run(vec![area, marker.clone()], OverlayOp::Union, 500_000).unwrap());
        assert!(
            ordinary(
                &[selected.clone(), expected.clone()],
                OverlayOp::SymmetricDifference
            )
            .is_empty()
        );
        assert_eq!(
            ordinary(&[selected.clone(), parse("POINT(0 0)")], i),
            parse("POINT ZM(0 0 21 101)")
        );
        assert!(ordinary(&[selected, parse("POINT(1 1)")], i).is_empty());
    }
    assert!(matches!(
        run(vec![full, cutter_a, cutter_b], OverlayOp::Difference, 40)
            .unwrap_err()
            .kind(),
        crate::error::ErrorKind::Geometry(
            crate::geometry::GeometryErrorKind::GeographicGridWorkLimit { .. }
        )
    ));
}

#[test]
fn chart_grid_full_is_original_face_support_not_an_empty_drawing() {
    use crate::geometry::relate::Loc;
    use crate::geometry::types::SurfaceSide;
    let frame = crate::geographic::GeographicFrame::crs84();
    let metric = crate::crs::GeodesicMetric::from_model(
        &crate::crs::metric_model(Some("OGC:CRS84")).unwrap(),
    )
    .unwrap();
    let access = || Ok(&metric);
    let context =
        SourceArcContext::new(crate::geometry::TopologyDomain::Chart(frame), Some(&access));
    let point = parse("POINT(2.25 2.25)");
    let box_area = parse("POLYGON((0.25 0.25,4.25 0.25,4.25 4.25,0.25 4.25,0.25 0.25))");
    let run = |parts: Vec<Shape>, op, budget| {
        let input = rows(parts, &[]);
        let mut work = GridWork::new("Chart Full row", budget);
        GeographicGrid {
            size: (1.0, 1.0),
            origin: (0.0, 0.0),
            context: &context,
            work: &mut work,
        }
        .aggregate(&input, op)
    };
    let funded = |parts, op| ready(run(parts, op, 500_000).unwrap());
    let Shape::Polygon(authored) = &box_area else {
        panic!("bounded source fixture")
    };
    let sided = |side| Shape::Polygon(authored.clone().with_surface_sides(vec![side]).unwrap());
    let full = funded(
        vec![sided(SurfaceSide::Left), sided(SurfaceSide::Right)],
        OverlayOp::Union,
    );
    assert!(matches!(&full, Shape::Polygon(p) if p.is_full()));
    assert_eq!(funded(vec![full.clone()], OverlayOp::Union), full);
    assert_eq!(
        funded(vec![full.clone(), full.clone()], OverlayOp::Intersection),
        full
    );
    for input in [vec![full.clone(), point.clone()], vec![
        point.clone(),
        full.clone(),
    ]] {
        assert_eq!(
            funded(input.clone(), OverlayOp::Intersection),
            parse("POINT(2 2)")
        );
        assert_eq!(funded(input, OverlayOp::Union), full);
    }
    let empty = parse("POLYGON EMPTY");
    for input in [vec![full.clone(), empty.clone()], vec![empty, full.clone()]] {
        assert!(funded(input.clone(), OverlayOp::Intersection).is_empty());
        assert_eq!(funded(input, OverlayOp::Union), full);
    }
    for input in [vec![full.clone(), box_area.clone()], vec![
        box_area.clone(),
        full.clone(),
    ]] {
        let Shape::Polygon(snapped) = funded(input, OverlayOp::Intersection) else {
            panic!("Full must retain only the reconstructed bounded operand")
        };
        let mut sites = snapped
            .shell()
            .unwrap()
            .coords()
            .points()
            .skip(1)
            .map(|p| (p.x, p.y))
            .collect::<Vec<_>>();
        sites.sort_unstable_by(|a, b| a.0.total_cmp(&b.0).then(a.1.total_cmp(&b.1)));
        assert_eq!(sites, [(0.0, 0.0), (0.0, 4.0), (4.0, 0.0), (4.0, 4.0)]);
    }
    let oracle = sided(SurfaceSide::Right);
    let complement = funded(vec![full.clone(), box_area], OverlayOp::Difference);
    let view = crate::geographic::ScalarGeographicView::try_new(frame, &complement).unwrap();
    let original = crate::geographic::ScalarGeographicView::try_new(frame, &oracle).unwrap();
    let original =
        topology::ExactGeographicTopology::from_views(frame, std::iter::once(original)).unwrap();
    let topology =
        topology::ExactGeographicTopology::from_views(frame, std::iter::once(view)).unwrap();
    for (x, y, expected) in [(2.0, 2.0, Loc::Exterior), (7.0, 2.0, Loc::Interior)] {
        let probe = crate::geometry::Point::new_raw_xy(x, y);
        assert_eq!(original.locate_point(probe).unwrap().area, expected);
        assert_eq!(topology.locate_point(probe).unwrap().area, expected);
    }
    assert!(matches!(
        run(vec![full, point], OverlayOp::Intersection, 2)
            .unwrap_err()
            .kind(),
        crate::error::ErrorKind::Geometry(
            crate::geometry::GeometryErrorKind::GeographicGridWorkLimit { .. }
        )
    ));
}

#[test]
fn chart_grid_preserves_declared_complement_on_the_same_literal_boundary() {
    use crate::geometry::relate::Loc;
    use crate::geometry::types::SurfaceSide;
    let frame = crate::geographic::GeographicFrame::crs84();
    let metric = crate::crs::GeodesicMetric::from_model(
        &crate::crs::metric_model(Some("OGC:CRS84")).unwrap(),
    )
    .unwrap();
    let access = || Ok(&metric);
    let context =
        SourceArcContext::new(crate::geometry::TopologyDomain::Chart(frame), Some(&access));
    let source = "POLYGON((0.25 0.25,4.25 0.25,4.25 4.25,0.25 4.25,0.25 0.25))";
    let reversed = "POLYGON((0.25 0.25,0.25 4.25,4.25 4.25,4.25 0.25,0.25 0.25))";
    let sided = |wkt, side| {
        let Shape::Polygon(polygon) = parse(wkt) else {
            panic!("polygon fixture")
        };
        Shape::Polygon(polygon.with_surface_sides(vec![side]).unwrap())
    };
    let points = [parse("POINT(2 2)"), parse("POINT(7 2)")];
    let [Shape::Point(inside), Shape::Point(outside)] = &points else {
        panic!("point fixtures")
    };
    let membership = |shape: &Shape| {
        let view = crate::geographic::ScalarGeographicView::try_new(frame, shape).unwrap();
        let chart =
            topology::ExactGeographicTopology::from_views(frame, std::iter::once(view)).unwrap();
        [inside, outside].map(|p| chart.locate_point(*p).unwrap().area)
    };
    let run = |pair: [Shape; 2], op, budget| {
        let input = rows(pair.into(), &[]);
        let mut work = GridWork::new("Chart declared selected background", budget);
        GeographicGrid {
            size: (1.0, 1.0),
            origin: (0.0, 0.0),
            context: &context,
            work: &mut work,
        }
        .aggregate(&input, op)
    };
    let bounded = sided(source, SurfaceSide::Left);
    let complement = sided(source, SurfaceSide::Right);
    let same_complement = sided(reversed, SurfaceSide::Left);
    for (area, first, swap) in [
        (&bounded, 0, false),
        (&complement, 1, false),
        (&same_complement, 1, true),
    ] {
        let mut expected = [Loc::Exterior; 2];
        expected[first] = Loc::Interior;
        assert_eq!(membership(area), expected);
        let pair = |i: usize| {
            if swap {
                [points[i].clone(), area.clone()]
            } else {
                [area.clone(), points[i].clone()]
            }
        };
        assert_eq!(
            ready(run(pair(first), OverlayOp::Intersection, 500_000).unwrap()),
            points[first]
        );
        assert!(ready(run(pair(1 - first), OverlayOp::Intersection, 500_000).unwrap()).is_empty());
        let selected = ready(run(pair(first), OverlayOp::Union, 500_000).unwrap());
        let Shape::Polygon(polygon) = &selected else {
            panic!("inside point is absorbed on the selected side")
        };
        let mut sites = polygon
            .shell()
            .unwrap()
            .coords()
            .points()
            .skip(1)
            .map(|p| (p.x, p.y))
            .collect::<Vec<_>>();
        sites.sort_unstable_by(|a, b| a.0.total_cmp(&b.0).then(a.1.total_cmp(&b.1)));
        assert_eq!(sites, [(0.0, 0.0), (0.0, 4.0), (4.0, 0.0), (4.0, 4.0)]);
        assert_eq!(membership(&selected), expected);
        let Shape::GeometryCollection(detached) =
            ready(run(pair(1 - first), OverlayOp::Union, 500_000).unwrap())
        else {
            panic!("point on the unselected side must remain detached")
        };
        assert!(detached.iter().any(|shape| shape == &points[1 - first]));
        assert!(
            detached
                .iter()
                .any(|shape| matches!(shape, Shape::Polygon(_)) && membership(shape) == expected)
        );
    }
    assert!(
        matches!(ready(run([bounded, complement.clone()], OverlayOp::Union, 500_000).unwrap()), Shape::Polygon(polygon) if polygon.is_full())
    );
    assert!(matches!(
        run([complement, points[1].clone()], OverlayOp::Union, 40)
            .unwrap_err()
            .kind(),
        crate::error::ErrorKind::Geometry(
            crate::geometry::GeometryErrorKind::GeographicGridWorkLimit { .. }
        )
    ));
    let collapse = sided(
        "POLYGON((0.125 0.125,0.375 0.125,0.375 0.375,0.125 0.375,0.125 0.125))",
        SurfaceSide::Right,
    );
    let ordinary = |parts: &[Shape], op| {
        overlay_all_with_metric(
            parts,
            crate::geometry::TopologyDomain::Chart(frame),
            op,
            crate::geometry::Strictness::Strict,
            &access,
        )
        .unwrap()
    };
    let inside = parse("POINT(0.25 0.25)");
    let outside = points[1].clone();
    assert!(ordinary(&[collapse.clone(), inside], OverlayOp::Intersection).is_empty());
    assert_eq!(
        ordinary(
            &[collapse.clone(), outside.clone()],
            OverlayOp::Intersection
        ),
        outside
    );
    let i = OverlayOp::Intersection;
    let u = OverlayOp::Union;
    let d = OverlayOp::Difference;
    let tiny = "POLYGON((0.125 0.125,0.375 0.125,0.375 0.375,0.125 0.375,0.125 0.125))";
    let tiny_reverse = "POLYGON((0.125 0.125,0.125 0.375,0.375 0.375,0.375 0.125,0.125 0.125))";
    for area in [collapse, sided(tiny_reverse, SurfaceSide::Left)] {
        for (mark, expected) in [
            (
                parse("POINT ZM(0.25 0.25 123 321)"),
                parse("POINT ZM(0 0 123 321)"),
            ),
            (outside.clone(), outside.clone()),
        ] {
            let full = ready(run([area.clone(), mark.clone()], u, 500_000).unwrap());
            assert!(matches!(&full,Shape::Polygon(p) if p.is_full()));
            assert_eq!(ordinary(&[full, expected.clone()], i), expected);
            assert_eq!(
                ready(run([mark.clone(), area.clone()], i, 500_000).unwrap()),
                expected
            );
            assert!(ready(run([mark, area.clone()], d, 500_000).unwrap()).is_empty());
        }
        // A separate member must still take part in selection.
        let live = sided("POLYGON((2 2,6 2,6 6,2 6,2 2))", SurfaceSide::Left);
        let kept = ready(run([area, live.clone()], i, 500_000).unwrap());
        assert!(ordinary(&[kept, live], OverlayOp::SymmetricDifference).is_empty());
    }
    let compact = sided(tiny, SurfaceSide::Left);
    let marker = parse("POINT ZM(0.25 0.25 123 321)");
    let expected = parse("POINT ZM(0 0 123 321)");
    assert!(ready(run([compact.clone(), marker.clone()], i, 500_000).unwrap()).is_empty());
    assert_eq!(
        ready(run([compact.clone(), marker.clone()], u, 500_000).unwrap()),
        expected
    );
    assert_eq!(
        ready(run([marker, compact.clone()], d, 500_000).unwrap()),
        expected
    );
    // Both cycles of this explicitly bounded annulus fit wholly in the
    // same cell; ordinary readback must see occupied area between them.
    let Shape::Polygon(shell) = compact.clone() else {
        unreachable!()
    };
    let Shape::Polygon(hole) =
        parse("POLYGON((0.1875 0.1875,0.3125 0.1875,0.3125 0.3125,0.1875 0.3125,0.1875 0.1875))")
    else {
        unreachable!()
    };
    let ring =
        |p: &crate::geometry::Polygon, side| SurfaceRing::new(p.shell().unwrap().clone(), side);
    let annulus = Shape::Polygon(crate::geometry::Polygon::surface(
        ring(&shell, SurfaceSide::Left),
        vec![ring(&hole, SurfaceSide::Right)],
    ));
    let occupied = parse("POINT ZM(0.15625 0.25 123 321)");
    assert_eq!(ordinary(&[annulus.clone(), occupied.clone()], i), occupied);
    assert!(ordinary(&[annulus.clone(), parse("POINT(0.25 0.25)")], i).is_empty());
    let snapped = parse("POINT ZM(0 0 123 321)");
    for member in [annulus.clone(), annulus.reverse().unwrap()] {
        let kept = ready(run([member.clone(), occupied.clone()], u, 500_000).unwrap());
        assert_eq!(kept, snapped);
        assert_eq!(ordinary(&[kept, parse("POINT(0 0)")], i), snapped);
        assert!(ready(run([member.clone(), occupied.clone()], i, 500_000).unwrap()).is_empty());
        assert_eq!(
            ready(run([occupied.clone(), member], d, 500_000).unwrap()),
            snapped
        );
    }
    // Removing member zero rebases the live ring and edge owners,
    // but must not rebase the original row or field catalog records.
    let live = parse("POLYGON ZM((2 2 21 101,6 2 22 102,6 6 23 103,2 6 24 104,2 2 21 101))");
    let kept = ready(run([compact.clone(), live.clone()], u, 500_000).unwrap());
    assert!(
        ordinary(
            &[kept.clone(), live.clone()],
            OverlayOp::SymmetricDifference
        )
        .is_empty()
    );
    for (probe, expected) in [
        ("POINT(2 2)", "POINT ZM(2 2 21 101)"),
        ("POINT(6 6)", "POINT ZM(6 6 23 103)"),
    ] {
        assert_eq!(ordinary(&[kept.clone(), parse(probe)], i), parse(expected));
    }
    assert!(ready(run([compact.clone(), live.clone()], i, 500_000).unwrap()).is_empty());
    assert!(ready(run([compact, live], d, 500_000).unwrap()).is_empty());
}

#[test]
fn chart_grid_repairs_wrapped_polygon_line_chord_on_signed_sheets() {
    use crate::geometry::relate::Loc;
    let frame = crate::geographic::GeographicFrame::crs84();
    let model = crate::crs::metric_model(Some("OGC:CRS84")).unwrap();
    let metric = crate::crs::GeodesicMetric::from_model(&model).unwrap();
    let access = || Ok(&metric);
    let context =
        SourceArcContext::new(crate::geometry::TopologyDomain::Chart(frame), Some(&access));
    let polygon = "POLYGON((176.75 0.25,-179.25 4.25,176.75 4.25,176.75 0.25))";
    let shell_reversed = "POLYGON((176.75 0.25,176.75 4.25,-179.25 4.25,176.75 0.25))";
    let line = "LINESTRING(178.25 0.75,-177.75 4.75)";
    let line_reversed = "LINESTRING(-177.75 4.75,178.25 0.75)";
    // In the authored lift the line is y=x−177.5, strictly below the
    // incident shell boundary y=x−176.5. The compulsory grid contacts
    // are the two authored endpoint sites whose cells meet the other
    // carrier. Their interior shared chord is not source-supported.
    let run = |pair: [&str; 2], op, budget| {
        let input = rows(pair.into_iter().map(parse).collect(), &[]);
        let mut work = GridWork::new("Chart signed-sheet joint repair", budget);
        GeographicGrid {
            size: (1.0, 1.0),
            origin: (0.0, 0.0),
            context: &context,
            work: &mut work,
        }
        .aggregate(&input, op)
    };
    for pair in [[polygon, line], [line_reversed, shell_reversed]] {
        let Shape::MultiPoint(contacts) =
            ready(run(pair, OverlayOp::Intersection, 500_000).unwrap())
        else {
            panic!("only the two compulsory point contacts should survive")
        };
        let mut sites = contacts.iter().map(|p| (p.x, p.y)).collect::<Vec<_>>();
        sites.sort_unstable_by(|a, b| a.0.total_cmp(&b.0));
        assert_eq!(sites, [(-179.0, 4.0), (178.0, 1.0)]);
        let Shape::GeometryCollection(union) = ready(run(pair, OverlayOp::Union, 500_000).unwrap())
        else {
            panic!("the occupied side and the disjoint line interior must survive")
        };
        assert_eq!(union.iter().count(), 2);
        for part in &union {
            match part {
                Shape::Polygon(area) => {
                    assert_eq!(area.rings().len(), 1);
                    assert!(
                        area.shell()
                            .unwrap()
                            .coords()
                            .points()
                            .all(|p| p.x.abs() != 180.0)
                    );
                    let view =
                        crate::geographic::ScalarGeographicView::try_new(frame, part).unwrap();
                    let native =
                        topology::ExactGeographicTopology::from_views(frame, std::iter::once(view))
                            .unwrap();
                    for (x, y, loc) in [(177.25, 3.25, Loc::Interior), (179.0, 0.0, Loc::Exterior)]
                    {
                        assert_eq!(
                            native
                                .locate_point(crate::geometry::Point::new_raw_xy(x, y))
                                .unwrap()
                                .area,
                            loc
                        );
                    }
                },
                Shape::LineString(path) => {
                    assert!(path.points().all(|p| p.x.abs() != 180.0));
                    assert!(path.points().any(|p| (p.x, p.y) == (-178.0, 5.0)));
                    assert!(path.points().any(|p| (p.x, p.y) == (178.0, 1.0)));
                },
                other @ (Shape::Point(_)
                | Shape::MultiPoint(_)
                | Shape::MultiLineString(_)
                | Shape::MultiPolygon(_)
                | Shape::GeometryCollection(_)
                | Shape::Empty(..)) => panic!("unexpected mixed union part: {other:?}"),
                Shape::Extended(_) => unreachable!("test fixtures hold simple features only"),
            }
        }
    }
    assert!(matches!(
        run([polygon, line], OverlayOp::Union, 40)
            .unwrap_err()
            .kind(),
        crate::error::ErrorKind::Geometry(
            crate::geometry::GeometryErrorKind::GeographicGridWorkLimit { .. }
        )
    ));
}

#[test]
fn chart_grid_reuses_original_winding_line_without_artificial_cut_vertices() {
    let frame = crate::geographic::GeographicFrame::crs84();
    let sphere = geographiclib_rs::Geodesic::new(6_371_000., 0.);
    let metric = crate::crs::EllipsoidMetric::for_geodesic_at_frame(&sphere, 0, frame);
    let access = || Ok(&metric);
    let context =
        SourceArcContext::new(crate::geometry::TopologyDomain::Chart(frame), Some(&access));
    let run = |shapes, op, limit| {
        let mut work = GridWork::new("aligned winding line and bounded Chart area", limit);
        GeographicGrid {
            size: (1., 1.),
            origin: (0., 0.),
            context: &context,
            work: &mut work,
        }
        .aggregate(&rows(shapes, &[]), op)
    };
    let ring = parse("POLYGON((170 -10,-170 -10,-170 10,170 10,170 -10))");
    for line in [
        "LINESTRING ZM(0 20 0 100,120 20 120 100,-120 20 240 100,0 20 0 100)",
        "LINESTRING ZM(0 20 0 100,-120 20 240 100,120 20 120 100,0 20 0 100)",
    ] {
        let inputs = vec![ring.clone(), parse(line), parse("POINT(0 1)")];
        let result = ready(run(inputs.clone(), OverlayOp::Union, 500_000).unwrap());
        let Shape::GeometryCollection(parts) = result else {
            panic!("expected a ring, winding line and point")
        };
        assert_eq!(parts.iter().count(), 3);
        let path = parts
            .iter()
            .find(|part| matches!(part, Shape::LineString(_)))
            .unwrap();
        let Shape::LineString(path_line) = path else {
            unreachable!()
        };
        let mut points = path_line.points().collect::<Vec<_>>();
        assert_eq!(points.first(), points.last());
        points.pop();
        points.sort_unstable_by(|a, b| a.x.total_cmp(&b.x));
        assert_eq!(
            points
                .iter()
                .map(|p| (p.x, p.y, p.z(), p.m()))
                .collect::<Vec<_>>(),
            [
                (-120., 20., Some(240.), Some(100.)),
                (0., 20., Some(0.), Some(100.)),
                (120., 20., Some(120.), Some(100.))
            ]
        );
        for (x, z) in [(175, 175.), (180, 180.)] {
            let probe = parse(&format!("POINT({x} 20)"));
            let Shape::Point(hit) =
                ready(run(vec![path.clone(), probe], OverlayOp::Intersection, 500_000).unwrap())
            else {
                panic!("expected winding-line incidence")
            };
            assert_eq!(
                (hit.x, hit.y, hit.m()),
                (if x == 180 { -180. } else { f64::from(x) }, 20., Some(100.))
            );
            assert!((hit.z().unwrap() - z).abs() < 1e-10);
        }
        let area = parts
            .iter()
            .find(|part| matches!(part, Shape::Polygon(_)))
            .unwrap();
        assert_eq!(
            ready(
                run(
                    vec![area.clone(), parse("POINT(175 0)")],
                    OverlayOp::Intersection,
                    500_000
                )
                .unwrap()
            ),
            parse("POINT(175 0)")
        );
        assert!(matches!(
            run(inputs, OverlayOp::Union, 40).unwrap_err().kind(),
            crate::error::ErrorKind::Geometry(GeometryErrorKind::GeographicGridWorkLimit { .. })
        ));
    }
}

#[test]
fn chart_grid_selects_wrapped_area_and_greenwich_in_one_free_cut() {
    use crate::geometry::relate::Loc;
    let frame = crate::geographic::GeographicFrame::crs84();
    let model = crate::crs::metric_model(Some("OGC:CRS84")).unwrap();
    let metric = crate::crs::GeodesicMetric::from_model(&model).unwrap();
    let access = || Ok(&metric);
    let context =
        SourceArcContext::new(crate::geometry::TopologyDomain::Chart(frame), Some(&access));
    let shell = "POLYGON((169.75 -9.75,-169.75 -9.75,-169.75 9.75,169.75 9.75,169.75 -9.75))";
    let reverse = "POLYGON((169.75 -9.75,169.75 9.75,-169.75 9.75,-169.75 -9.75,169.75 -9.75))";
    let point = "POINT(0 1)";
    let run = |words: &[&str], size, origin, op, budget| {
        let input = rows(words.iter().copied().map(parse).collect(), &[]);
        let mut work = GridWork::new("Chart common free cut", budget);
        GeographicGrid {
            size,
            origin,
            context: &context,
            work: &mut work,
        }
        .aggregate(&input, op)
    };
    for (size, origin, probe_x, west) in [
        ((1.0, 1.0), (0.0, 0.0), 0.0, -170.0),
        ((7.0, 1.0), (-180.0, 0.0), 2.0, -173.0),
    ] {
        for pair in [[shell, point], [point, reverse]] {
            assert!(
                ready(run(&pair, size, origin, OverlayOp::Intersection, 500_000).unwrap())
                    .is_empty()
            );
            let Shape::GeometryCollection(union) =
                ready(run(&pair, size, origin, OverlayOp::Union, 500_000).unwrap())
            else {
                panic!("the wrapped region and detached Greenwich point both survive")
            };
            assert_eq!(union.iter().count(), 2);
            for part in &union {
                match part {
                    Shape::Point(p) => assert_eq!((p.x, p.y), (probe_x, 1.0)),
                    Shape::Polygon(polygon) => {
                        let mut xs = polygon
                            .shell()
                            .unwrap()
                            .coords()
                            .points()
                            .skip(1)
                            .map(|p| p.x)
                            .collect::<Vec<_>>();
                        xs.sort_unstable_by(f64::total_cmp);
                        // The negative side is quantized on the signed lattice:
                        // snapping its lifted longitude would publish -169, not -173.
                        assert_eq!(xs, [west, west, 170.0, 170.0]);
                        let view =
                            crate::geographic::ScalarGeographicView::try_new(frame, part).unwrap();
                        let chart = topology::ExactGeographicTopology::from_views(
                            frame,
                            std::iter::once(view),
                        )
                        .unwrap();
                        for (x, area) in [
                            (0.0, Loc::Exterior),
                            (180.0, Loc::Interior),
                            (-180.0, Loc::Interior),
                        ] {
                            assert_eq!(
                                chart
                                    .locate_point(crate::geometry::Point::new_raw_xy(x, 1.0))
                                    .unwrap()
                                    .area,
                                area
                            );
                        }
                    },
                    other @ (Shape::MultiPoint(_)
                    | Shape::LineString(_)
                    | Shape::MultiLineString(_)
                    | Shape::MultiPolygon(_)
                    | Shape::GeometryCollection(_)
                    | Shape::Empty(..)) => {
                        panic!("unexpected common-cut union part: {other:?}")
                    },
                    Shape::Extended(_) => unreachable!("test fixtures hold simple features only"),
                }
            }
        }
    }
    let size = (1.0, 1.0);
    let origin = (0.0, 0.0);
    assert!(matches!(
        run(&[shell, point], size, origin, OverlayOp::Union, 40)
            .unwrap_err()
            .kind(),
        crate::error::ErrorKind::Geometry(
            crate::geometry::GeometryErrorKind::GeographicGridWorkLimit { .. }
        )
    ));
    let winding = "LINESTRING ZM(0 20 0 100,120 20 120 100,-120 20 240 100,0 20 0 100)";
    let words = [shell, point, winding];
    let selected = |words: &[&str], op| ready(run(words, size, origin, op, 500_000).unwrap());
    let union = selected(&words, OverlayOp::Union);
    let Shape::GeometryCollection(parts) = union else {
        panic!("expected three selected disjoint members");
    };
    assert_eq!(parts.iter().count(), 3);
    assert!(parts.iter().any(|p| p == &parse(point)));
    assert!(parts.iter().any(|p| matches!(p, Shape::Polygon(poly) if poly.shell().unwrap().coords().points().all(|p| p.x.abs() == 170. && p.y.abs() == 10.))));
    let line = parts
        .iter()
        .find(|p| matches!(p, Shape::LineString(_)))
        .unwrap();
    let keep = selected(&[winding, shell, point], OverlayOp::Difference);
    assert_eq!(&keep, line);
    assert!(matches!(
        selected(&words, OverlayOp::Difference),
        Shape::Polygon(_)
    ));
    assert!(selected(&words, OverlayOp::Intersection).is_empty());
}

#[test]
fn chart_grid_distinguishes_forced_and_original_wrapped_shared_runs() {
    let frame = crate::geographic::GeographicFrame::crs84();
    let sphere = geographiclib_rs::Geodesic::new(6_371_000., 0.);
    let metric = crate::crs::EllipsoidMetric::for_geodesic_at_frame(&sphere, 0, frame);
    let access = || Ok(&metric);
    let context =
        SourceArcContext::new(crate::geometry::TopologyDomain::Chart(frame), Some(&access));
    let run = |shapes, op| {
        let mut work = GridWork::new("wrapped shared station authority", 750_000);
        GeographicGrid {
            size: (1., 1.),
            origin: (0., 0.),
            context: &context,
            work: &mut work,
        }
        .aggregate(&rows(shapes, &[]), op)
        .unwrap()
    };
    let sector =
        parse("POLYGON((169.75 -9.75,-169.75 -9.75,-169.75 9.75,169.75 9.75,169.75 -9.75))");
    for reverse in [false, true] {
        for (y, z) in [(9.75, 169.75), (10.25, 170.)] {
            let positive = format!("120 {y} 120 100");
            let negative = format!("-120 {y} 240 100");
            let (a, b) = if reverse {
                (&negative, &positive)
            } else {
                (&positive, &negative)
            };
            let line = parse(&format!("LINESTRING ZM(0 {y} 0 100,{a},{b},0 {y} 0 100)"));
            let pair = if reverse {
                vec![line, sector.clone()]
            } else {
                vec![sector.clone(), line]
            };
            let selection = ready(run(pair, OverlayOp::Intersection));
            let Shape::LineString(line) = &selection else {
                panic!("expected selected common interval for y={y}")
            };
            let mut points = line.points().collect::<Vec<_>>();
            points.sort_unstable_by(|a, b| a.x.total_cmp(&b.x));
            assert_eq!(points.len(), 2);
            for (p, (x, z)) in points.into_iter().zip([(-170., 360. - z), (170., z)]) {
                assert_eq!((p.x, p.y, p.m()), (x, 10., Some(100.)));
                assert!((p.z().unwrap() - z).abs() < 1e-8, "{p:?}");
            }
            let Shape::Point(at_seam) = ready(run(
                vec![selection, parse("POINT(-180 10)")],
                OverlayOp::Intersection,
            )) else {
                panic!("expected re-ingressed seam")
            };
            assert_eq!(
                (at_seam.x, at_seam.y, at_seam.m()),
                (-180., 10., Some(100.))
            );
            assert!((at_seam.z().unwrap() - 180.).abs() < 1e-8);
        }
    }
    // A diagonal candidate shares the drawn chord, but the original
    // line can visit (175,10) and (-175,11) above it in its inverse
    // cells. Neither participant is confined to the shared chord.
    let slanted =
        parse("POLYGON((169.75 -9.75,-169.75 -9.75,-169.75 10.75,169.75 8.75,169.75 -9.75))");
    for reverse in [false, true] {
        let winding = parse(if reverse {
            "LINESTRING ZM(0 0 0 100,-120 16 240 100,120 4 120 100,0 0 0 100)"
        } else {
            "LINESTRING ZM(0 0 0 100,120 4 120 100,-120 16 240 100,0 0 0 100)"
        });
        let rows = if reverse {
            vec![winding, slanted.clone()]
        } else {
            vec![slanted.clone(), winding]
        };
        assert!(ready(run(rows.clone(), OverlayOp::Intersection)).is_empty());
        let Shape::GeometryCollection(parts) = ready(run(rows, OverlayOp::Union)) else {
            panic!("expected separate routed ring and line")
        };
        assert_eq!(parts.iter().count(), 2);
        let line = parts
            .iter()
            .find(|part| matches!(part, Shape::LineString(_)))
            .unwrap();
        assert_eq!(
            ready(run(
                vec![line.clone(), parse("POINT(120 4)")],
                OverlayOp::Intersection
            )),
            parse("POINT ZM(120 4 120 100)")
        );
        assert!(
            ready(run(
                parts.iter().cloned().collect(),
                OverlayOp::Intersection
            ))
            .is_empty()
        );
    }
}

#[test]
fn chart_grid_repairs_two_hosts_on_one_original_signed_link() {
    use crate::geometry::relate::Loc;
    let frame = crate::geographic::GeographicFrame::crs84();
    let sphere = geographiclib_rs::Geodesic::new(6_371_000., 0.);
    let metric = crate::crs::EllipsoidMetric::for_geodesic_at_frame(&sphere, 0, frame);
    let access = || Ok(&metric);
    let context =
        SourceArcContext::new(crate::geometry::TopologyDomain::Chart(frame), Some(&access));
    let run = |shapes, op| {
        let mut work = GridWork::new("two host repairs on one original signed link", 3_000_000);
        ready(
            GeographicGrid {
                size: (1., 1.),
                origin: (0., 0.),
                context: &context,
                work: &mut work,
            }
            .aggregate(&rows(shapes, &[]), op)
            .unwrap(),
        )
    };
    let locate = |shape: &Shape, x, y| {
        let view = crate::geographic::ScalarGeographicView::try_new(frame, shape).unwrap();
        topology::ExactGeographicTopology::from_views(frame, std::iter::once(view))
            .unwrap()
            .locate_point(crate::geometry::Point::new_raw_xy(x, y))
            .unwrap()
            .area
    };
    let winding = parse("LINESTRING(0 0,120 -20,-120 -20,0 0)");
    let roots = parse("MULTIPOINT ZM((-164.6 12.75 88 100),(164.6 5.1 77 100))");
    for reverse in [false, true] {
        let shell = parse(if reverse {
            "POLYGON((159.75 -9.75,159.75 3.75,-159.75 14.25,-159.75 -9.75,159.75 -9.75))"
        } else {
            "POLYGON((159.75 -9.75,-159.75 -9.75,-159.75 14.25,159.75 3.75,159.75 -9.75))"
        });
        assert_eq!(locate(&shell, 164.6, 5.1), Loc::Exterior);
        assert_eq!(locate(&shell, -164.6, 12.75), Loc::Interior);
        let Shape::GeometryCollection(unedited) =
            run(vec![shell.clone(), winding.clone()], OverlayOp::Union)
        else {
            panic!("expected the unedited area and winding line")
        };
        let unedited = unedited
            .iter()
            .find(|part| matches!(part, Shape::Polygon(_)))
            .unwrap();
        assert_eq!(locate(unedited, 165., 5.), Loc::Interior);
        assert_eq!(locate(unedited, -165., 13.), Loc::Exterior);
        // In a continuous lift, (166,5) and (194,13) are on the
        // original carrier's inverse grid path. The snapped chord
        // must dip below one root and rise above the other; a one-knot
        // deviation has one sign over the whole link.
        let mut operands = vec![shell, winding.clone(), roots.clone()];
        if reverse {
            operands.reverse();
        }
        let Shape::GeometryCollection(selected) = run(operands, OverlayOp::Union) else {
            panic!("expected the repaired area and detached root")
        };
        let repaired = selected
            .iter()
            .find(|part| matches!(part, Shape::Polygon(_)))
            .unwrap();
        assert_eq!(locate(repaired, 165., 5.), Loc::Exterior);
        assert_eq!(locate(repaired, -165., 13.), Loc::Interior);
        assert!(
            selected
                .iter()
                .any(|part| part == &parse("POINT ZM(165 5 77 100)"))
        );
    }
}

#[test]
fn chart_grid_composes_two_original_inverse_edits_before_selection() {
    let frame = crate::geographic::GeographicFrame::crs84();
    let sphere = geographiclib_rs::Geodesic::new(6_371_000., 0.);
    let metric = crate::crs::EllipsoidMetric::for_geodesic_at_frame(&sphere, 0, frame);
    let access = || Ok(&metric);
    let context =
        SourceArcContext::new(crate::geometry::TopologyDomain::Chart(frame), Some(&access));
    let run = |shapes, op, limit| {
        let mut work = GridWork::new("two independent original Chart interval repairs", limit);
        GeographicGrid {
            size: (1., 1.),
            origin: (0., 0.),
            context: &context,
            work: &mut work,
        }
        .aggregate(&rows(shapes, &[]), op)
    };
    // The rounded cap chords coincide with different winding-line
    // edges, at [30,90] and [170,190] in a continuous lift. Both
    // original line intervals lie strictly above the original caps.
    // A visit on either pair cannot change the other pair's words.
    let seam =
        parse("POLYGON((169.75 -9.75,-169.75 -9.75,-169.75 18.75,169.75 16.75,169.75 -9.75))");
    let mid = parse("POLYGON((29.75 -9.75,90.25 -9.75,90.25 8.75,29.75 2.75,29.75 -9.75))");
    for reverse in [false, true] {
        let winding = parse(if reverse {
            "LINESTRING ZM(0 0 0 100,-120 24 240 100,120 12 120 100,0 0 0 100)"
        } else {
            "LINESTRING ZM(0 0 0 100,120 12 120 100,-120 24 240 100,0 0 0 100)"
        });
        let areas = Shape::geometry_collection(if reverse {
            vec![mid.clone(), seam.clone()]
        } else {
            vec![seam.clone(), mid.clone()]
        })
        .unwrap();
        let operands = if reverse {
            vec![winding, areas]
        } else {
            vec![areas, winding]
        };
        let union = ready(run(operands.clone(), OverlayOp::Union, 2_000_000).unwrap());
        let Shape::GeometryCollection(parts) = union else {
            panic!("expected the winding line and both bounded areas")
        };
        let line = parts
            .iter()
            .find(|part| matches!(part, Shape::LineString(_)))
            .unwrap();
        let areas = parts
            .iter()
            .filter(|part| matches!(part, Shape::Polygon(_)))
            .cloned()
            .collect::<Vec<_>>();
        assert_eq!(areas.len(), 2);
        let areas = Shape::geometry_collection(areas).unwrap();
        assert!(
            ready(
                run(
                    vec![areas, line.clone()],
                    OverlayOp::Intersection,
                    2_000_000
                )
                .unwrap()
            )
            .is_empty()
        );
        assert!(
            ready(run(operands.clone(), OverlayOp::Intersection, 2_000_000).unwrap()).is_empty()
        );
        assert_eq!(
            ready(
                run(
                    vec![line.clone(), parse("POINT(120 12)")],
                    OverlayOp::Intersection,
                    2_000_000
                )
                .unwrap()
            ),
            parse("POINT ZM(120 12 120 100)")
        );
        assert!(matches!(
            run(operands, OverlayOp::Union, 40).unwrap_err().kind(),
            crate::error::ErrorKind::Geometry(GeometryErrorKind::GeographicGridWorkLimit { .. })
        ));
    }
}

#[test]
fn chart_grid_routes_bounded_areal_rows_without_one_free_cut() {
    let frame = crate::geographic::GeographicFrame::crs84();
    let sphere = geographiclib_rs::Geodesic::new(6_371_000., 0.);
    let metric = crate::crs::EllipsoidMetric::for_geodesic_at_frame(&sphere, 0, frame);
    let access = || Ok(&metric);
    let context =
        SourceArcContext::new(crate::geometry::TopologyDomain::Chart(frame), Some(&access));
    let run = |shapes, op, limit| {
        let mut work = GridWork::new("bounded areal rows across all Chart longitudes", limit);
        GeographicGrid {
            size: (1., 1.),
            origin: (0., 0.),
            context: &context,
            work: &mut work,
        }
        .aggregate(&rows(shapes, &[]), op)
    };
    let locate = |shape: &Shape, x, y| {
        let view = crate::geographic::ScalarGeographicView::try_new(frame, shape).unwrap();
        topology::ExactGeographicTopology::from_views(frame, std::iter::once(view))
            .unwrap()
            .locate_point(crate::geometry::Point::new_raw_xy(x, y))
            .unwrap()
            .area
    };
    let east = parse(
        "POLYGON ZM((-139.75 5.25 30 100,0.25 5.25 30 100,0.25 14.75 30 100,-139.75 14.75 30 100,-139.75 5.25 30 100))",
    );
    let west = parse(
        "POLYGON ZM((-9.75 -14.75 50 100,139.75 -14.75 50 100,139.75 -5.25 50 100,-9.75 -5.25 50 100,-9.75 -14.75 50 100))",
    );
    for reversed in [false, true] {
        let shell = parse(if reversed {
            "POLYGON ZM((130.25 -9.75 10 100,130.25 9.75 10 100,-130.25 9.75 10 100,-130.25 -9.75 10 100,130.25 -9.75 10 100),(170.25 -2.25 70 100,170.25 2.25 70 100,-170.25 2.25 70 100,-170.25 -2.25 70 100,170.25 -2.25 70 100))"
        } else {
            "POLYGON ZM((130.25 -9.75 10 100,-130.25 -9.75 10 100,-130.25 9.75 10 100,130.25 9.75 10 100,130.25 -9.75 10 100),(170.25 -2.25 70 100,-170.25 -2.25 70 100,-170.25 2.25 70 100,170.25 2.25 70 100,170.25 -2.25 70 100))"
        });
        let operands = if reversed {
            vec![west.clone(), east.clone(), shell]
        } else {
            vec![shell, east.clone(), west.clone()]
        };
        let chosen = ready(run(operands.clone(), OverlayOp::Union, 750_000).unwrap());
        let Shape::Polygon(region) = &chosen else {
            panic!("expected one joined region with its authored hole")
        };
        assert_eq!(region.holes().len(), 1);
        let hole = region.holes().next().unwrap();
        assert!(hole.coords().points().all(|p| p.x.abs() == 170.
            && p.y.abs() == 2.
            && p.z() == Some(70.)
            && p.m() == Some(100.)));
        for (x, y, loc) in [
            (180., 0., relate::Loc::Exterior),
            (180., 4., relate::Loc::Interior),
            (-135., 10., relate::Loc::Interior),
            (135., -10., relate::Loc::Interior),
            (40., 0., relate::Loc::Exterior),
        ] {
            assert_eq!(locate(&chosen, x, y), loc);
        }
        assert!(ready(run(operands.clone(), OverlayOp::Intersection, 750_000).unwrap()).is_empty());
        assert!(matches!(
            run(operands, OverlayOp::Union, 40).unwrap_err().kind(),
            crate::error::ErrorKind::Geometry(GeometryErrorKind::GeographicGridWorkLimit { .. })
        ));
    }
}

#[test]
fn chart_grid_retries_mixed_signed_hosts_before_classifying_the_operation() {
    let frame = crate::geographic::GeographicFrame::crs84();
    let sphere = geographiclib_rs::Geodesic::new(6_371_000., 0.);
    let metric = crate::crs::EllipsoidMetric::for_geodesic_at_frame(&sphere, 0, frame);
    let access = || Ok(&metric);
    let context =
        SourceArcContext::new(crate::geometry::TopologyDomain::Chart(frame), Some(&access));
    let run = |shapes, op, size, origin, limit| {
        let mut work = GridWork::new("mixed signed Chart point host", limit);
        GeographicGrid {
            size,
            origin,
            context: &context,
            work: &mut work,
        }
        .aggregate(&rows(shapes, &[]), op)
    };
    // Inspect the published support without asking another positive
    // grid operation to admit this probe as a new inverse-cell visit.
    let locate = |shape: &Shape, x, y| {
        let view = crate::geographic::ScalarGeographicView::try_new(frame, shape).unwrap();
        topology::ExactGeographicTopology::from_views(frame, std::iter::once(view))
            .unwrap()
            .locate_point(crate::geometry::Point::new_raw_xy(x, y))
            .unwrap()
            .area
    };
    let shell =
        parse("POLYGON((169.75 -9.75,-169.75 -9.75,-169.75 9.75,169.75 4.75,169.75 -9.75))");
    let line = parse("LINESTRING(0 0,120 -20,-120 -20,0 0)");
    let root = parse("POINT ZM(174.75 6 77 100)");
    let unit = (1., 1.);
    let zero = (0., 0.);
    let Shape::GeometryCollection(without) = ready(
        run(
            vec![shell.clone(), line.clone()],
            OverlayOp::Union,
            unit,
            zero,
            750_000,
        )
        .unwrap(),
    ) else {
        panic!("expected shell and winding line");
    };
    let region = without
        .iter()
        .find(|p| matches!(p, Shape::Polygon(_)))
        .unwrap();
    assert_eq!(locate(&shell, 174.75, 6.), relate::Loc::Exterior);
    assert_eq!(locate(region, 175., 6.), relate::Loc::Interior);
    let rows = vec![shell, line, root];
    let Shape::GeometryCollection(selected) =
        ready(run(rows.clone(), OverlayOp::Union, unit, zero, 750_000).unwrap())
    else {
        panic!("expected the detached original root");
    };
    assert!(
        selected
            .iter()
            .any(|p| p == &parse("POINT ZM(175 6 77 100)"))
    );
    let region = selected
        .iter()
        .find(|p| matches!(p, Shape::Polygon(_)))
        .unwrap();
    assert_eq!(
        locate(region, 175., 6.),
        relate::Loc::Exterior,
        "{region:?}"
    );
    assert!(matches!(
        run(rows, OverlayOp::Union, unit, zero, 40)
            .unwrap_err()
            .kind(),
        crate::error::ErrorKind::Geometry(GeometryErrorKind::GeographicGridWorkLimit { .. })
    ));
    // An original scalar point is valid, but its unique literal latitude
    // is 94 on this lattice and is outside the admitted Chart frame.
    assert!(matches!(
        run(
            vec![parse("POINT(0 89.75)")],
            OverlayOp::Union,
            (1., 10.),
            (0., 4.),
            750_000
        )
        .unwrap(),
        GridOutcome::Incompatible(_)
    ));
}

#[test]
fn chart_grid_moves_interacting_winding_line_and_shell_by_original_stations() {
    let frame = crate::geographic::GeographicFrame::crs84();
    let sphere = geographiclib_rs::Geodesic::new(6_371_000., 0.);
    let metric = crate::crs::EllipsoidMetric::for_geodesic_at_frame(&sphere, 0, frame);
    let access = || Ok(&metric);
    let context =
        SourceArcContext::new(crate::geometry::TopologyDomain::Chart(frame), Some(&access));
    let run = |shapes, op| {
        let mut work = GridWork::new("moved interacting signed Chart stations", 500_000);
        ready(
            GeographicGrid {
                size: (1., 1.),
                origin: (0., 0.),
                context: &context,
                work: &mut work,
            }
            .aggregate(&rows(shapes, &[]), op)
            .unwrap(),
        )
    };
    let shell =
        parse("POLYGON((169.75 -9.75,-169.75 -9.75,-169.75 9.75,169.75 9.75,169.75 -9.75))");
    for reverse in [false, true] {
        let line = parse(if reverse {
            "LINESTRING ZM(0 9 0 100,-120 9 240 100,120 9 120 100,0 9 0 100)"
        } else {
            "LINESTRING ZM(0 9 0 100,120 9 120 100,-120 9 240 100,0 9 0 100)"
        });
        let pair = if reverse {
            vec![line, shell.clone()]
        } else {
            vec![shell.clone(), line]
        };
        let clipped = run(pair, OverlayOp::Intersection);
        let Shape::LineString(line) = &clipped else {
            panic!("expected a single signed-seam crossing")
        };
        let mut points = line.points().collect::<Vec<_>>();
        points.sort_unstable_by(|a, b| a.x.total_cmp(&b.x));
        assert_eq!(points.len(), 2);
        for (p, (x, z)) in points.into_iter().zip([(-170., 190.25), (170., 169.75)]) {
            assert_eq!((p.x, p.y, p.m()), (x, 9., Some(100.)));
            assert!((p.z().unwrap() - z).abs() < 1e-8);
        }
        let Shape::Point(mark) = run(
            vec![clipped, parse("POINT(180 9)")],
            OverlayOp::Intersection,
        ) else {
            panic!("the selected crossing must re-ingress")
        };
        assert_eq!((mark.x, mark.y, mark.m()), (-180., 9., Some(100.)));
        assert!((mark.z().unwrap() - 180.).abs() < 1e-8);
    }
}

#[test]
fn chart_grid_selects_measured_wrapped_shell_and_hole_in_one_free_cut() {
    let frame = crate::geographic::GeographicFrame::crs84();
    let model = crate::crs::metric_model(Some("OGC:CRS84")).unwrap();
    let metric = crate::crs::GeodesicMetric::from_model(&model).unwrap();
    let access = || Ok(&metric);
    let context =
        SourceArcContext::new(crate::geometry::TopologyDomain::Chart(frame), Some(&access));
    let run = |shapes, op, budget| {
        let input = rows(shapes, &[]);
        let mut work = GridWork::new("measured Chart common cut", budget);
        GeographicGrid {
            size: (1.0, 1.0),
            origin: (0.0, 0.0),
            context: &context,
            work: &mut work,
        }
        .aggregate(&input, op)
    };
    let greenwich = parse("POINT ZM(0 1 77 333)");
    for (reverse, m) in [(false, 100), (true, 100), (false, 200), (true, 200)] {
        let [shell, hole] = if reverse {
            ["(163.75 -9.75 10 100,163.75 9.75 10 100,-163.75 9.75 50 100,-163.75 -9.75 50 100,163.75 -9.75 10 100)".to_owned(),
                 format!("(175.75 -2.75 20 {m},175.75 2.75 20 {m},-175.75 2.75 60 {m},-175.75 -2.75 60 {m},175.75 -2.75 20 {m})")]
        } else {
            ["(163.75 -9.75 10 100,-163.75 -9.75 50 100,-163.75 9.75 50 100,163.75 9.75 10 100,163.75 -9.75 10 100)".to_owned(),
                 format!("(175.75 -2.75 20 {m},-175.75 -2.75 60 {m},-175.75 2.75 60 {m},175.75 2.75 20 {m},175.75 -2.75 20 {m})")]
        };
        let area = parse(&format!("POLYGON ZM({shell},{hole})"));
        let line = parse(if reverse {
            "LINESTRING ZM(-156.875 0.375 370 100,156.875 0.375 0 100)"
        } else {
            "LINESTRING ZM(156.875 0.375 0 100,-156.875 0.375 370 100)"
        });
        let seam = parse(if reverse {
            "POINT ZM(-180 9.75 90 100)"
        } else {
            "POINT ZM(180 9.75 90 100)"
        });
        let mut pair = vec![area.clone(), line];
        if reverse {
            pair.reverse();
        }
        let Shape::MultiLineString(hit) =
            ready(run(pair.clone(), OverlayOp::Intersection, 500_000).unwrap())
        else {
            panic!("the line crosses two occupied pieces and the excluded hole");
        };
        // In the original signed lift, the line field is 8*(x-156.875)
        // on 156.875 <= x <= 203.125. Crossing clocks differ from those
        // on the snapped chord, even though it shares the same latitude.
        let expected = [
            (-176.0, 139.5),
            (-164.0, 182.5),
            (164.0, 32.5),
            (176.0, 85.5),
        ];
        let mut ports = hit
            .iter()
            .flat_map(|line| line.points())
            .collect::<Vec<_>>();
        ports.sort_unstable_by(|a, b| a.x.total_cmp(&b.x));
        assert_eq!(ports.len(), expected.len());
        for (p, (x, z)) in ports.into_iter().zip(expected) {
            assert_eq!((p.x, p.y), (x, 0.0));
            assert!((p.z().unwrap() - z).abs() < 1e-10, "{p:?}");
            assert_eq!(p.m(), (m == 100).then_some(100.0));
        }
        pair.extend([seam, greenwich.clone()]);
        if reverse {
            pair.rotate_right(2);
        }
        let Shape::GeometryCollection(union) =
            ready(run(pair.clone(), OverlayOp::Union, 500_000).unwrap())
        else {
            panic!("the common cut must publish the detached Greenwich point and measured region");
        };
        let mut polygon = None;
        let mut residual = 0;
        let mut detached = 0;
        for member in &union {
            match member {
                Shape::Polygon(p) => assert!(polygon.replace(p.clone()).is_none()),
                Shape::LineString(_) => residual += 1,
                Shape::Point(p) => {
                    assert_eq!(Shape::Point(*p), greenwich);
                    detached += 1;
                },
                other @ (Shape::MultiPoint(_)
                | Shape::MultiLineString(_)
                | Shape::MultiPolygon(_)
                | Shape::GeometryCollection(_)
                | Shape::Empty(..)) => {
                    panic!("unexpected measured common-cut member {other:?}")
                },
                Shape::Extended(_) => unreachable!("test fixtures hold simple features only"),
            }
        }
        assert_eq!((residual, detached), (3, 1));
        let polygon = polygon.unwrap();
        let shell = polygon.shell().unwrap();
        let mut signed = shell
            .coords()
            .points()
            .skip(1)
            .filter(|p| p.x.abs() == 180.0);
        let seam_port = signed
            .next()
            .expect("the original point requires one seam port");
        assert!(signed.next().is_none());
        assert_eq!(
            (seam_port.x, seam_port.y, seam_port.z()),
            (-180.0, 10.0, Some(60.0))
        );
        assert_eq!(polygon.rings().len(), 2);
        let mut ports = polygon
            .rings()
            .flat_map(|ring| ring.coords().points().skip(1))
            .filter(|p| p.y == 0.0)
            .collect::<Vec<_>>();
        ports.sort_unstable_by(|a, b| a.x.total_cmp(&b.x));
        assert_eq!(ports.len(), expected.len());
        for (p, (x, z)) in ports.into_iter().zip(expected) {
            assert_eq!((p.x, p.y), (x, 0.0));
            assert!((p.z().unwrap() - z).abs() < 1e-10, "{p:?}");
            assert_eq!(p.m(), (m == 100).then_some(100.0));
        }
        let inside = ready(
            run(
                vec![
                    Shape::Polygon(polygon),
                    parse("MULTIPOINT((179 6),(179 0),(0 1))"),
                ],
                OverlayOp::Intersection,
                500_000,
            )
            .unwrap(),
        );
        assert_eq!(inside, parse("POINT(179 6)"));
        assert_eq!(
            ready(
                run(
                    vec![area, greenwich.clone()],
                    OverlayOp::Intersection,
                    500_000
                )
                .unwrap()
            ),
            parse("POINT ZM EMPTY")
        );
        assert!(matches!(
            run(pair, OverlayOp::Union, 200).unwrap_err().kind(),
            crate::error::ErrorKind::Geometry(GeometryErrorKind::GeographicGridWorkLimit { .. })
        ));
    }
}

#[test]
fn chart_grid_keeps_signed_measured_vertices_without_inventing_an_asymmetric_seam() {
    let frame = crate::geographic::GeographicFrame::crs84();
    let domain = crate::geometry::TopologyDomain::Chart(frame);
    let model = crate::crs::metric_model(Some("OGC:CRS84")).unwrap();
    let metric = crate::crs::GeodesicMetric::from_model(&model).unwrap();
    let access = || Ok(&metric);
    let context = SourceArcContext::new(domain, Some(&access));
    let area = parse(
        "POLYGON ZM((169.75 -9.75 10 100,-169.75 -9.75 20 100,-169.75 9.75 30 100,169.75 9.75 40 100,169.75 -9.75 10 100))",
    );
    let probe = parse("POINT ZM(0 1 77 333)");
    let run = |shapes, op| {
        let input = rows(shapes, &[]);
        let mut work = GridWork::new("measured Chart asymmetric signed grid", 500_000);
        GeographicGrid {
            size: (7.0, 1.0),
            origin: (-180.0, 0.0),
            context: &context,
            work: &mut work,
        }
        .aggregate(&input, op)
        .unwrap()
    };
    let Shape::GeometryCollection(union) =
        ready(run(vec![area.clone(), probe.clone()], OverlayOp::Union))
    else {
        panic!("an unmarked wrapped edge needs no seam literal");
    };
    let Some(polygon) = union.iter().find_map(as_polygon) else {
        panic!("expected the original ring's selected face");
    };
    let mut ports = polygon
        .shell()
        .unwrap()
        .coords()
        .points()
        .skip(1)
        .map(|p| (p.x, p.y, p.z(), p.m()))
        .collect::<Vec<_>>();
    ports.sort_unstable_by(|a, b| a.0.total_cmp(&b.0).then(a.1.total_cmp(&b.1)));
    assert_eq!(ports, [
        (-173.0, -10.0, Some(20.0), Some(100.0)),
        (-173.0, 10.0, Some(30.0), Some(100.0)),
        (170.0, -10.0, Some(10.0), Some(100.0)),
        (170.0, 10.0, Some(40.0), Some(100.0))
    ]);
    // The top edge really meets the stored root at its original seam
    // midpoint. The bottom seam is just a codec split and remains absent.
    let i = OverlayOp::Intersection;
    let u = OverlayOp::Union;
    let root = parse("POINT ZM(-180 9.75 90 100)");
    let mark = parse("POINT ZM(-180 10 90 100)");
    let backed = parse(
        "POLYGON ZM((170 -10 10 100,-173 -10 20 100,-173 10 30 100,-180 10 35 100,170 10 40 100,170 -10 10 100))",
    );
    let ordinary = |parts: &[Shape], op| {
        overlay_all_with_metric(
            parts,
            domain,
            op,
            crate::geometry::Strictness::Lenient,
            &access,
        )
        .unwrap()
    };
    assert_eq!(
        ordinary(&[area.clone(), root.clone()], i),
        parse("POINT ZM(-180 9.75 62.5 100)")
    );
    let expected_i = ordinary(&[backed.clone(), mark.clone()], i);
    assert_eq!(expected_i, parse("POINT ZM(-180 10 62.5 100)"));
    let expected_u = ordinary(&[backed, mark, parse("POINT ZM(2 1 77 333)")], u);
    let reversed = parse(
        "POLYGON ZM((169.75 -9.75 10 100,169.75 9.75 40 100,-169.75 9.75 30 100,-169.75 -9.75 20 100,169.75 -9.75 10 100))",
    );
    for (pair, with_probe) in [
        ([area.clone(), root.clone()], vec![
            area,
            root.clone(),
            probe.clone(),
        ]),
        ([root.clone(), reversed.clone()], vec![
            probe, root, reversed,
        ]),
    ] {
        assert_eq!(ready(run(pair.into(), i)), expected_i);
        let union = ready(run(with_probe, u));
        let difference = ordinary(
            &[union.clone(), expected_u.clone()],
            OverlayOp::SymmetricDifference,
        );
        assert!(
            difference.is_empty(),
            "unexpected support: {difference:?}; selected {union:?}"
        );
        assert_eq!(
            ordinary(&[union.clone(), parse("POINT(180 10)")], i),
            expected_i
        );
        let Shape::GeometryCollection(parts) = union else {
            panic!("expected region and exterior point")
        };
        let polygon = parts.iter().find_map(as_polygon).unwrap();
        let seam_vertices = polygon
            .shell()
            .unwrap()
            .coords()
            .points()
            .skip(1)
            .filter(|p| p.x.abs() == 180.)
            .collect::<Vec<_>>();
        assert_eq!(seam_vertices.len(), 1);
        let seam = seam_vertices[0];
        assert_eq!(
            (seam.x, seam.y, seam.z(), seam.m()),
            (-180., 10., Some(62.5), Some(100.))
        );
    }
}

#[test]
fn chart_grid_selects_a_wrapped_rectangle_without_a_seam_waypoint() {
    use crate::geometry::Point;
    use crate::geometry::relate::Loc;
    use crate::geometry::topology::ExactGeographicTopology;
    let frame = crate::geographic::GeographicFrame::crs84();
    let model = crate::crs::metric_model(Some("OGC:CRS84")).unwrap();
    let metric = crate::crs::GeodesicMetric::from_model(&model).unwrap();
    let access = || Ok(&metric);
    let context =
        SourceArcContext::new(crate::geometry::TopologyDomain::Chart(frame), Some(&access));
    let shell = "POLYGON((169.75 -9.75,-169.75 -9.75,-169.75 9.75,169.75 9.75,169.75 -9.75))";
    let reverse = "POLYGON((169.75 -9.75,169.75 9.75,-169.75 9.75,-169.75 -9.75,169.75 -9.75))";
    let line = "LINESTRING(164.75 0.25,-164.75 0.25)";
    let reversed_line = "LINESTRING(-164.75 0.25,164.75 0.25)";
    let check_side = |shape: &Shape| {
        let view = crate::geographic::ScalarGeographicView::try_new(frame, shape).unwrap();
        let chart = ExactGeographicTopology::from_views(frame, std::iter::once(view)).unwrap();
        for x in [-180.0, -175.0, 175.0, 180.0] {
            assert_eq!(
                chart.locate_point(Point::new_raw_xy(x, 1.0)).unwrap().area,
                Loc::Interior
            );
        }
        for x in [-160.0, 0.0, 160.0] {
            assert_eq!(
                chart.locate_point(Point::new_raw_xy(x, 1.0)).unwrap().area,
                Loc::Exterior
            );
        }
    };
    check_side(&parse(shell));
    check_side(&parse(reverse));
    let run = |pair: [&str; 2], op, budget| {
        let input = rows(pair.into_iter().map(parse).collect(), &[]);
        let mut work = GridWork::new("wrapped Chart rectangle", budget);
        GeographicGrid {
            size: (1.0, 1.0),
            origin: (0.0, 0.0),
            context: &context,
            work: &mut work,
        }
        .aggregate(&input, op)
    };
    for pair in [[shell, line], [reversed_line, reverse]] {
        let Shape::LineString(hit) = ready(run(pair, OverlayOp::Intersection, 500_000).unwrap())
        else {
            panic!("the occupied interval is one wrapped line");
        };
        let mut endpoints = hit.points().map(|p| (p.x, p.y)).collect::<Vec<_>>();
        endpoints.sort_unstable_by(|a, b| a.0.total_cmp(&b.0));
        assert_eq!(endpoints, [(-170.0, 0.0), (170.0, 0.0)]);
        let Shape::GeometryCollection(union) = ready(run(pair, OverlayOp::Union, 500_000).unwrap())
        else {
            panic!("expected the rectangle and two exterior line tails");
        };
        let mut tails = Vec::new();
        let mut areas = 0;
        for part in &union {
            match part {
                Shape::Polygon(polygon) => {
                    areas += 1;
                    assert_eq!(polygon.rings().len(), 1);
                    assert!(
                        polygon
                            .shell()
                            .unwrap()
                            .coords()
                            .points()
                            .all(|p| p.x.abs() == 170.0)
                    );
                    check_side(part);
                },
                Shape::LineString(path) => {
                    let mut xs = path
                        .points()
                        .map(|p| {
                            assert_eq!(p.y, 0.0);
                            p.x
                        })
                        .collect::<Vec<_>>();
                    xs.sort_unstable_by(f64::total_cmp);
                    tails.push(xs);
                },
                other @ (Shape::Point(_)
                | Shape::MultiPoint(_)
                | Shape::MultiLineString(_)
                | Shape::MultiPolygon(_)
                | Shape::GeometryCollection(_)
                | Shape::Empty(..)) => panic!("unexpected wrapped union piece: {other:?}"),
                Shape::Extended(_) => unreachable!("test fixtures hold simple features only"),
            }
        }
        assert_eq!(areas, 1);
        tails.sort_unstable_by(|a, b| a[0].total_cmp(&b[0]));
        assert_eq!(tails, [vec![-170.0, -165.0], vec![165.0, 170.0]]);
    }
    // Only an authored boundary contact creates a seam station. Both
    // aliases refer to the same one and publish canonical longitude.
    for pair in [[shell, "POINT(180 9.75)"], ["POINT(-180 9.75)", reverse]] {
        let Shape::Point(hit) = ready(run(pair, OverlayOp::Intersection, 500_000).unwrap()) else {
            panic!("authored seam boundary contact");
        };
        assert_eq!((hit.x, hit.y), (-180.0, 10.0));
        let Shape::Polygon(combined) = ready(run(pair, OverlayOp::Union, 500_000).unwrap()) else {
            panic!("authored seam contact belongs to the rectangle boundary");
        };
        assert_eq!(
            combined
                .shell()
                .unwrap()
                .coords()
                .points()
                .skip(1)
                .filter(|p| p.x.abs() == 180.0)
                .count(),
            1
        );
    }
    assert!(matches!(
        run([shell, line], OverlayOp::Intersection, 40)
            .unwrap_err()
            .kind(),
        crate::error::ErrorKind::Geometry(
            crate::geometry::GeometryErrorKind::GeographicGridWorkLimit { .. }
        )
    ));
}

#[test]
fn chart_grid_wraps_line_and_keeps_only_authored_stations() {
    let domain =
        crate::geometry::TopologyDomain::Chart(crate::geographic::GeographicFrame::crs84());
    let model = crate::crs::metric_model(Some("OGC:CRS84")).unwrap();
    let metric = crate::crs::GeodesicMetric::from_model(&model).unwrap();
    let access = || Ok(&metric);
    let context = SourceArcContext::new(domain, Some(&access));
    for (words, longitude, z) in [
        (
            ["LINESTRING Z(170 20 0,-170 20 40)", "POINT Z(-175 20 60)"],
            -175.0,
            45.0,
        ),
        (
            ["POINT Z(-175 20 60)", "LINESTRING Z(-170 20 40,170 20 0)"],
            -175.0,
            45.0,
        ),
        (
            [
                "LINESTRING Z(170 20 0,-170 20 40)",
                "POINT Z(-175.25 20.375 60)",
            ],
            -175.0,
            45.0,
        ),
        (
            [
                "POINT Z(-175.25 20.375 60)",
                "LINESTRING Z(-170 20 40,170 20 0)",
            ],
            -175.0,
            45.0,
        ),
        (
            ["LINESTRING Z(170 20 0,-170 20 40)", "POINT Z(180 20 60)"],
            -180.0,
            40.0,
        ),
        (
            ["POINT Z(-180 20 60)", "LINESTRING Z(-170 20 40,170 20 0)"],
            -180.0,
            40.0,
        ),
    ] {
        let input = rows(words.into_iter().map(parse).collect(), &[]);
        let mut work = GridWork::new("Chart alternate strip", 100_000);
        let mut grid = GeographicGrid {
            size: (1.0, 1.0),
            origin: (0.0, 0.0),
            context: &context,
            work: &mut work,
        };
        let Shape::Point(hit) = ready(grid.aggregate(&input, OverlayOp::Intersection).unwrap())
        else {
            panic!("expected the authored point on the wrapped line");
        };
        assert_eq!((hit.x, hit.y), (longitude, 20.0));
        assert!((hit.z().unwrap() - z).abs() < 1e-11);
        let Shape::LineString(line) = ready(grid.aggregate(&input, OverlayOp::Union).unwrap())
        else {
            panic!("expected one wrapped line, not seam fragments");
        };
        let mut longitudes = line.points().map(|p| p.x).collect::<Vec<_>>();
        longitudes.sort_unstable_by(f64::total_cmp);
        assert_eq!(longitudes, [longitude, -170.0, 170.0]);
    }
    let input = rows(
        vec![
            parse("LINESTRING Z(170 20 0,-170 20 40)"),
            parse("POINT Z(-180 20 60)"),
        ],
        &[],
    );
    let mut work = GridWork::new("Chart alternate strip without both seam literals", 100_000);
    let mut grid = GeographicGrid {
        size: (7.0, 1.0),
        origin: (-180.0, 0.0),
        context: &context,
        work: &mut work,
    };
    assert!(matches!(
        grid.aggregate(&input, OverlayOp::Intersection).unwrap(),
        GridOutcome::Unresolved(_)
    ));
}

#[test]
fn chart_grid_discards_whole_vanished_line_but_not_a_genuine_point() {
    let domain =
        crate::geometry::TopologyDomain::Chart(crate::geographic::GeographicFrame::crs84());
    let model = crate::crs::metric_model(Some("OGC:CRS84")).unwrap();
    let metric = crate::crs::GeodesicMetric::from_model(&model).unwrap();
    let access = || Ok(&metric);
    let context = SourceArcContext::new(domain, Some(&access));
    let run = |words: [&str; 2], op| {
        let input = rows(words.into_iter().map(parse).collect(), &[]);
        let mut work = GridWork::new("Chart member cleanup", 100_000);
        GeographicGrid {
            size: (1.0, 1.0),
            origin: (0.0, 0.0),
            context: &context,
            work: &mut work,
        }
        .aggregate(&input, op)
        .unwrap()
    };
    let point = "POINT Z(0 0 100)";
    for words in [
        [
            "LINESTRING Z(-0.25 0.125 10,0.25 0.125 30,-0.125 0.125 50)",
            point,
        ],
        [
            point,
            "LINESTRING Z(-0.125 0.125 50,0.25 0.125 30,-0.25 0.125 10)",
        ],
    ] {
        assert!(ready(run(words, OverlayOp::Intersection)).is_empty());
        let Shape::Point(p) = ready(run(words, OverlayOp::Union)) else {
            panic!("only the genuine point survives");
        };
        assert_eq!((p.x, p.y, p.z()), (0.0, 0.0, Some(100.0)));
    }
    assert!(matches!(
        ready(run(
            ["LINESTRING(0.25 0.25,2.25 0.25,0.25 0.25)", "POINT(0 0)"],
            OverlayOp::Union
        )),
        Shape::LineString(_)
    ));
    for mark in [point, "MULTIPOINT Z((0 0 100),(8 0 200))"] {
        let Shape::Point(p) = ready(run(
            [
                "MULTILINESTRING Z((-2 0 0,2 0 40),(-0.25 0.125 750,0.25 0.125 850))",
                mark,
            ],
            OverlayOp::Intersection,
        )) else {
            panic!("the live multipart member intersects only one genuine point");
        };
        assert_eq!((p.x, p.y, p.z()), (0.0, 0.0, Some(60.0)));
    }
}

#[test]
fn chart_grid_distinguishes_local_edge_and_member_collapse_in_native_grads() {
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
    let context =
        SourceArcContext::new(crate::geometry::TopologyDomain::Chart(frame), Some(&access));
    let run = |parts, op| {
        let mut work = GridWork::new("native Chart measured member collapse", 200_000);
        ready(
            GeographicGrid {
                size: (1., 1.),
                origin: (0., 0.),
                context: &context,
                work: &mut work,
            }
            .aggregate(&rows(parts, &[]), op)
            .unwrap(),
        )
    };
    let mark = parse("POINT ZM(0 96 100 100)");
    let measured = parse("POINT ZM(0 96 60 100)");
    for reverse in [false, true] {
        let lines = parse(if reverse {
            "MULTILINESTRING ZM((0.375 96.125 850 900,-0.375 96.125 750 900),(2 96.125 80 100,0.25 96.125 50 100,-0.25 96.125 30 100,-2 96.125 0 100))"
        } else {
            "MULTILINESTRING ZM((-2 96.125 0 100,-0.25 96.125 30 100,0.25 96.125 50 100,2 96.125 80 100),(-0.375 96.125 750 900,0.375 96.125 850 900))"
        });
        let pair = if reverse {
            vec![mark.clone(), lines]
        } else {
            vec![lines, mark.clone()]
        };
        assert_eq!(run(pair.clone(), OverlayOp::Intersection), measured);
        let union = run(pair, OverlayOp::Union);
        let Shape::LineString(line) = &union else {
            panic!("only the surviving line may donate endpoints")
        };
        assert_eq!(line.points().count(), 3);
        assert_eq!(
            run(vec![union, parse("POINT(0 96)")], OverlayOp::Intersection),
            measured
        );
    }
    // Same endpoint literal is not enough to withdraw a whole member:
    // the intervening coordinate has a different mandatory site.
    let out_and_back = parse("LINESTRING(0.25 96.25,2.25 96.25,0.25 96.25)");
    let Shape::LineString(line) = run(vec![out_and_back], OverlayOp::Union) else {
        panic!("the out-and-back has nonempty support")
    };
    assert!(line.points().any(|p| p.x == 2. && p.y == 96.));
}

#[test]
fn chart_grid_keeps_stored_vertices_of_collapsed_edge_in_surviving_line() {
    let domain =
        crate::geometry::TopologyDomain::Chart(crate::geographic::GeographicFrame::crs84());
    let model = crate::crs::metric_model(Some("OGC:CRS84")).unwrap();
    let metric = crate::crs::GeodesicMetric::from_model(&model).unwrap();
    let access = || Ok(&metric);
    let context = SourceArcContext::new(domain, Some(&access));
    for sources in [
        [
            "LINESTRING Z(-2 0.125 0,-0.25 0.125 30,0.25 0.125 50,2 0.125 80)",
            "POINT Z(0 0 100)",
        ],
        [
            "POINT Z(0 0 100)",
            "LINESTRING Z(2 0.125 80,0.25 0.125 50,-0.25 0.125 30,-2 0.125 0)",
        ],
    ] {
        let input = rows(sources.into_iter().map(parse).collect(), &[]);
        let mut work = GridWork::new("Chart collapsed edge in a live line", 100_000);
        let mut grid = GeographicGrid {
            size: (1.0, 1.0),
            origin: (0.0, 0.0),
            context: &context,
            work: &mut work,
        };
        let Shape::Point(point) = ready(grid.aggregate(&input, OverlayOp::Intersection).unwrap())
        else {
            panic!("the genuine point intersects the surviving member");
        };
        assert_eq!((point.x, point.y, point.z()), (0.0, 0.0, Some(60.0)));
        let Shape::LineString(line) = ready(grid.aggregate(&input, OverlayOp::Union).unwrap())
        else {
            panic!("a collapsed interior edge cannot leave a point component");
        };
        let mut coords = line.points().map(|p| (p.x, p.y, p.z())).collect::<Vec<_>>();
        coords.sort_unstable_by(|a, b| a.0.total_cmp(&b.0));
        assert_eq!(coords, [
            (-2.0, 0.0, Some(0.0)),
            (0.0, 0.0, Some(60.0)),
            (2.0, 0.0, Some(80.0))
        ]);
    }
}

#[test]
fn chart_grid_aggregate_keeps_puntal_rows_and_their_occurrences_past_a_word() {
    let context = SourceArcContext::<crate::crs::GeodesicMetric>::new(
        crate::geometry::TopologyDomain::Chart(crate::geographic::GeographicFrame::crs84()),
        None,
    );
    let mut words = vec!["POINT ZM(12.125 4.125 10 20)"; 65];
    // The last operand contributes two distinct authored records at
    // one snapped site, but only one vote for intersection.
    words.push("MULTIPOINT ZM((12.25 4.25 44 20),(12.375 4.375 43 20),(13 4 99 99))");
    let input = rows(words.iter().copied().map(parse).collect(), &[]);
    let reversed = input.select((0..words.len()).rev()).unwrap();
    for input in [&input, &reversed] {
        let mut work = GridWork::new("many Chart point roots", 500_000);
        let mut grid = GeographicGrid {
            size: (1.0, 1.0),
            origin: (0.0, 0.0),
            context: &context,
            work: &mut work,
        };
        assert_eq!(
            ready(grid.aggregate(input, OverlayOp::Intersection).unwrap()),
            parse("POINT ZM(12 4 11 20)")
        );
        // The common site has even support by row, despite its odd
        // number of authored records. The last row still owns (13,4).
        assert_eq!(
            ready(
                grid.aggregate(input, OverlayOp::SymmetricDifference)
                    .unwrap()
            ),
            parse("POINT ZM(13 4 99 99)")
        );
    }
    // M requires agreement among retained original values, unlike Z.
    words.push("POINT ZM(12.25 4.25 11 21)");
    let conflicting = rows(words.into_iter().map(parse).collect(), &[]);
    let mut work = GridWork::new("many Chart point roots with conflicting M", 500_000);
    let result = GeographicGrid {
        size: (1.0, 1.0),
        origin: (0.0, 0.0),
        context: &context,
        work: &mut work,
    }
    .aggregate(&conflicting, OverlayOp::Intersection)
    .unwrap();
    assert_eq!(ready(result), parse("POINT Z(12 4 11)"));
}

#[test]
fn chart_grid_aggregate_keeps_many_shared_line_owners_and_logical_empties() {
    let domain =
        crate::geometry::TopologyDomain::Chart(crate::geographic::GeographicFrame::crs84());
    let model = crate::crs::metric_model(Some("OGC:CRS84")).unwrap();
    let metric = crate::crs::GeodesicMetric::from_model(&model).unwrap();
    let access = || Ok(&metric);
    let context = SourceArcContext::new(domain, Some(&access));
    let input = rows(
        [
            "LINESTRING ZM(0 0 0 10,4 0 40 50)",
            "MULTILINESTRING ZM((4 0 50 50,0 0 50 10),(6 0 99 99,7 0 99 99))",
            "LINESTRING ZM(0 0 50 10,4 0 50 50)",
            "LINESTRING ZM(0 0 50 10,4 0 50 50)",
            "LINESTRING ZM(0 0 50 10,4 0 50 50)",
            "LINESTRING ZM(0 0 50 10,4 0 50 50)",
            "LINESTRING ZM(0 0 50 10,4 0 50 50)",
            "LINESTRING ZM(0 0 50 10,4 0 50 50)",
            "LINESTRING ZM(2 0 63 30,3 0 71 40)",
            "LINESTRING ZM EMPTY",
            "LINESTRING ZM EMPTY",
        ]
        .into_iter()
        .map(parse)
        .collect(),
        &[9],
    );
    for order in [[0, 1, 2, 3, 4, 5, 6, 7, 9, 8, 10], [
        8, 4, 7, 2, 9, 6, 3, 0, 5, 1, 10,
    ]] {
        let present = input.select(order[..10].iter().copied()).unwrap();
        let mut work = GridWork::new("many Chart interval owners", 500_000);
        let mut grid = GeographicGrid {
            size: (1.0, 1.0),
            origin: (0.0, 0.0),
            context: &context,
            work: &mut work,
        };
        let Shape::LineString(line) =
            ready(grid.aggregate(&present, OverlayOp::Intersection).unwrap())
        else {
            panic!("the ninth present row limits the intersection to [2, 3]");
        };
        let mut points = line.points().collect::<Vec<_>>();
        points.sort_unstable_by(|a, b| a.x.total_cmp(&b.x));
        assert_eq!(points, [
            crate::geometry::Point::new_raw_axes(
                2.0,
                0.0,
                crate::geometry::ZOrdinate(Some(433.0 / 9.0)),
                crate::geometry::MOrdinate(Some(30.0))
            ),
            crate::geometry::Point::new_raw_axes(
                3.0,
                0.0,
                crate::geometry::ZOrdinate(Some(451.0 / 9.0)),
                crate::geometry::MOrdinate(Some(40.0))
            ),
        ]);
        let with_empty = input.select(order.into_iter()).unwrap();
        assert_eq!(
            ready(
                grid.aggregate(&with_empty, OverlayOp::Intersection)
                    .unwrap()
            ),
            parse("LINESTRING ZM EMPTY")
        );
    }
    let present = input.select(0..10).unwrap();
    let mut work = GridWork::new("many Chart interval owners", 200);
    let error = GeographicGrid {
        size: (1.0, 1.0),
        origin: (0.0, 0.0),
        context: &context,
        work: &mut work,
    }
    .aggregate(&present, OverlayOp::Intersection)
    .unwrap_err();
    assert!(matches!(
        error.kind(),
        crate::error::ErrorKind::Geometry(GeometryErrorKind::GeographicGridWorkLimit { .. })
    ));
}

#[test]
fn chart_grid_aggregate_owns_many_marks_in_one_line_word() {
    let domain =
        crate::geometry::TopologyDomain::Chart(crate::geographic::GeographicFrame::crs84());
    let model = crate::crs::metric_model(Some("OGC:CRS84")).unwrap();
    let metric = crate::crs::GeodesicMetric::from_model(&model).unwrap();
    let access = || Ok(&metric);
    let context = SourceArcContext::new(domain, Some(&access));
    let input = rows(
        [
            "LINESTRING ZM(0 0 0 100,12 0 120 220)",
            "POINT ZM(1 0 12 110)",
            "POINT ZM(2 0 22 120)",
            "POINT ZM(3 0 32 130)",
            "POINT ZM(4 0 42 140)",
            "POINT ZM(5 0 52 150)",
            "POINT ZM(6 0 62 160)",
            "POINT ZM(7 0 72 170)",
            "POINT ZM(8 0 82 180)",
            "MULTIPOINT ZM((9 0 92 190),(10 0 102 200))",
        ]
        .into_iter()
        .map(parse)
        .collect(),
        &[],
    );
    let mut work = GridWork::new("many Chart line marks", 100_000);
    let mut grid = GeographicGrid {
        size: (1.0, 1.0),
        origin: (0.0, 0.0),
        context: &context,
        work: &mut work,
    };
    let Shape::LineString(line) = ready(grid.aggregate(&input, OverlayOp::Union).unwrap()) else {
        panic!("all ten marks are owned by the same line word");
    };
    let mut points = line.points().collect::<Vec<_>>();
    points.sort_unstable_by(|a, b| a.x.total_cmp(&b.x));
    assert_eq!(points.len(), 12);
    for (point, x) in points[1..=10].iter().zip(1..=10) {
        let x = f64::from(x);
        assert_eq!((point.x, point.y), (x, 0.0));
        assert!((point.z().unwrap() - (10.0 * x + 1.0)).abs() < 1e-11);
        assert!((point.m().unwrap() - (10.0 * x + 100.0)).abs() < 1e-11);
    }
}

#[test]
fn chart_grid_aggregate_keeps_signed_seam_and_greenwich_rows_in_one_cut() {
    let domain =
        crate::geometry::TopologyDomain::Chart(crate::geographic::GeographicFrame::crs84());
    let model = crate::crs::metric_model(Some("OGC:CRS84")).unwrap();
    let metric = crate::crs::GeodesicMetric::from_model(&model).unwrap();
    let access = || Ok(&metric);
    let context = SourceArcContext::new(domain, Some(&access));
    let input = rows(
        [
            "LINESTRING Z(170 20 0,-170 20 40)",
            "LINESTRING Z(175 15 70,-175 25 70)",
            "POINT Z(180 20 90)",
            "POINT Z(-180 20 90)",
            "POINT Z(180 20 90)",
            "POINT Z(-180 20 90)",
            "POINT Z(180 20 90)",
            "POINT Z(-180 20 90)",
            "POINT Z(180 20 90)",
            "LINESTRING Z(-2 -10 11,2 -10 11)",
        ]
        .into_iter()
        .map(parse)
        .collect(),
        &[],
    );
    let seam_only = input.select((0..9).rev()).unwrap();
    let run = |operands, size, op| {
        let mut work = GridWork::new("many Chart signed-sheet sources", 500_000);
        GeographicGrid {
            size,
            origin: (0.0, 0.0),
            context: &context,
            work: &mut work,
        }
        .aggregate(operands, op)
        .unwrap()
    };
    assert_eq!(
        ready(run(&seam_only, (1.0, 1.0), OverlayOp::Intersection)),
        parse("POINT Z(-180 20 80)")
    );
    for op in [
        OverlayOp::Union,
        OverlayOp::Intersection,
        OverlayOp::Difference,
    ] {
        assert!(matches!(
            run(&seam_only, (7.0, 1.0), op),
            GridOutcome::Incompatible(0)
        ));
    }
    let lone_inputs = [2, 3].map(|index| input.select(std::iter::once(index)).unwrap());
    for lone in &lone_inputs {
        assert!(matches!(
            run(lone, (7.0, 1.0), OverlayOp::Union),
            GridOutcome::Incompatible(0)
        ));
    }
    assert_eq!(
        ready(run(&input, (1.0, 1.0), OverlayOp::Intersection)),
        parse("POINT Z EMPTY")
    );
    let Shape::MultiLineString(lines) = ready(run(&input, (1.0, 1.0), OverlayOp::Union)) else {
        panic!("seam carriers and the Greenwich line must all survive selection");
    };
    assert_eq!(lines.iter().count(), 5);
    let mut seam_count = 0;
    let mut greenwich_count = 0;
    for line in lines.iter() {
        let points = line.points().collect::<Vec<_>>();
        if points.iter().all(|p| p.y == -10.0) {
            assert_eq!(points.len(), 2);
            assert!(
                points
                    .iter()
                    .all(|p| p.x.abs() == 2.0 && p.z() == Some(11.0))
            );
            greenwich_count += 1;
        } else {
            let seam = points.iter().find(|p| p.x == -180.0).unwrap();
            assert_eq!((seam.y, seam.z()), (20.0, Some(80.0)));
            seam_count += 1;
        }
    }
    assert_eq!((seam_count, greenwich_count), (4, 1));
}

#[test]
fn chart_grid_aggregate_counts_an_authored_polyline_vertex_once() {
    let domain =
        crate::geometry::TopologyDomain::Chart(crate::geographic::GeographicFrame::crs84());
    let model = crate::crs::metric_model(Some("OGC:CRS84")).unwrap();
    let metric = crate::crs::GeodesicMetric::from_model(&model).unwrap();
    let access = || Ok(&metric);
    let context = SourceArcContext::new(domain, Some(&access));
    for sources in [
        [
            "LINESTRING Z(-2 0.25 0,0.25 0.25 30,2 1.25 90)",
            "LINESTRING Z(0.25 -2 90,0.25 2 90)",
        ],
        [
            "LINESTRING Z(0.25 2 90,0.25 -2 90)",
            "LINESTRING Z(2 1.25 90,0.25 0.25 30,-2 0.25 0)",
        ],
    ] {
        let input = rows(sources.into_iter().map(parse).collect(), &[]);
        let mut work = GridWork::new("Chart original polyline vertex", 100_000);
        let mut grid = GeographicGrid {
            size: (1.0, 1.0),
            origin: (0.0, 0.0),
            context: &context,
            work: &mut work,
        };
        let Shape::Point(point) = ready(grid.aggregate(&input, OverlayOp::Intersection).unwrap())
        else {
            panic!("the original line members intersect only at the routed vertex");
        };
        // Both incident edges refer to the same stored vertex. Treating
        // it as two donors would give 50 instead of 60.
        assert_eq!((point.x, point.y, point.z()), (0.0, 0.0, Some(60.0)));
    }
}

#[test]
fn chart_grid_joins_independent_point_to_mandatory_signed_line_crossing() {
    use crate::geometry::{Strictness, TopologyDomain};
    let domain = TopologyDomain::Chart(crate::geographic::GeographicFrame::crs84());
    let model = crate::crs::metric_model(Some("OGC:CRS84")).unwrap();
    let metric = crate::crs::GeodesicMetric::from_model(&model).unwrap();
    let access = || Ok(&metric);
    let context = SourceArcContext::new(domain, Some(&access));
    let a = parse("LINESTRING ZM(178 0.25 0 100,-178 0.25 40 100)");
    let b = parse("LINESTRING ZM(180 -1.75 30 100,180 2.25 70 100)");
    let p = parse("POINT ZM(-179.75 0.375 110 100)");
    let ordinary = |parts: &[Shape], op| {
        overlay_all_with_metric(parts, domain, op, Strictness::Strict, &access).unwrap()
    };
    let i = OverlayOp::Intersection;
    let u = OverlayOp::Union;
    let Shape::Point(original) = ordinary(&[a.clone(), b.clone()], i) else {
        panic!("the original line pair must have one true crossing");
    };
    assert_eq!((original.x.abs(), original.y), (180.0, 0.25));
    assert!(ordinary(&[a.clone(), b.clone(), p.clone()], i).is_empty());
    let expected_z = (2.0 * original.z().unwrap() + 110.0) / 3.0;
    let run = |shapes, op| {
        let mut work = GridWork::new("Chart distinct signed crossing and stored point", 100_000);
        ready(
            GeographicGrid {
                size: (1., 1.),
                origin: (0., 0.),
                context: &context,
                work: &mut work,
            }
            .aggregate(&rows(shapes, &[]), op)
            .unwrap(),
        )
    };
    for pair in [vec![a.clone(), b.clone(), p], vec![
        parse("POINT ZM(-179.75 0.375 110 100)"),
        parse("LINESTRING ZM(-180 2.25 70 100,-180 -1.75 30 100)"),
        parse("LINESTRING ZM(-178 0.25 40 100,178 0.25 0 100)"),
    ]] {
        let Shape::Point(hit) = run(pair.clone(), i) else {
            panic!("mandatory joint literal")
        };
        assert_eq!((hit.x, hit.y, hit.m()), (-180.0, 0.0, Some(100.0)));
        assert!((hit.z().unwrap() - expected_z).abs() < 1e-10);
        let union = run(pair, u);
        let Shape::MultiLineString(lines) = &union else {
            panic!("four line tails, no independent output point")
        };
        assert_eq!(lines.iter().count(), 4);
        for line in lines.iter() {
            let station = line
                .points()
                .find(|p| p.x.abs() == 180.0 && p.y == 0.0)
                .unwrap();
            assert_eq!(station.m(), hit.m());
            assert!((station.z().unwrap() - expected_z).abs() < 1e-10);
        }
        for x in [-180, 180] {
            let Shape::Point(reopened) =
                ordinary(&[union.clone(), parse(&format!("POINT({x} 0)"))], i)
            else {
                panic!("both aliases must re-enter at the joint station")
            };
            assert!((reopened.z().unwrap() - expected_z).abs() < 1e-10);
            assert_eq!(reopened.m(), Some(100.0));
        }
    }
    // Nearby but outside both complete fixed-axis visit domains. Its
    // independently writable slot must not inherit the crossing proof.
    let detached = parse("POINT ZM(-179.25 1.25 111 200)");
    let slot = parse("POINT ZM(-179 1 111 200)");
    let lines = run(vec![a.clone(), b.clone()], u);
    assert!(ordinary(&[lines, slot.clone()], i).is_empty());
    let inputs = vec![a, b, detached];
    assert!(run(inputs.clone(), i).is_empty());
    let Shape::GeometryCollection(parts) = run(inputs, u) else {
        panic!("the strict point must remain independent")
    };
    assert!(parts.iter().any(|part| part == &slot));
}

#[test]
fn chart_grid_aggregate_keeps_coalesced_point_roots_with_two_line_clocks() {
    let domain =
        crate::geometry::TopologyDomain::Chart(crate::geographic::GeographicFrame::crs84());
    let model = crate::crs::metric_model(Some("OGC:CRS84")).unwrap();
    let metric = crate::crs::GeodesicMetric::from_model(&model).unwrap();
    let access = || Ok(&metric);
    let context = SourceArcContext::new(domain, Some(&access));
    for sources in [
        [
            "LINESTRING Z(-2 0.25 0,2 0.25 0)",
            "LINESTRING Z(0.25 -2 30,0.25 2 30)",
            "POINT Z(0.25 0.25 60)",
            "POINT Z(0.375 0.375 110)",
        ],
        [
            "POINT Z(0.375 0.375 110)",
            "LINESTRING Z(0.25 2 30,0.25 -2 30)",
            "POINT Z(0.25 0.25 60)",
            "LINESTRING Z(2 0.25 0,-2 0.25 0)",
        ],
    ] {
        let input = rows(sources.into_iter().map(parse).collect(), &[]);
        let mut work = GridWork::new("Chart mixed coalesced roots", 100_000);
        let mut grid = GeographicGrid {
            size: (1.0, 1.0),
            origin: (0.0, 0.0),
            context: &context,
            work: &mut work,
        };
        let Shape::Point(point) = ready(grid.aggregate(&input, OverlayOp::Intersection).unwrap())
        else {
            panic!("all four sources must meet at one reconstructed site");
        };
        // Both point roots contribute independently. The off-line root
        // supplies no replacement clock for either original line.
        assert_eq!((point.x, point.y, point.z()), (0.0, 0.0, Some(50.0)));
    }
    // These endpoint roots are distinct in the original Chart, but
    // each line has just one eligible authored clock at the new site.
    let input = rows(
        [
            "LINESTRING Z(-2 0.25 0,-0.25 0.25 10)",
            "POINT Z(0 0 80)",
            "LINESTRING Z(0.25 -0.25 30,2 -0.25 50)",
        ]
        .into_iter()
        .map(parse)
        .collect(),
        &[],
    );
    let mut work = GridWork::new("Chart unique coalesced clocks", 100_000);
    let mut grid = GeographicGrid {
        size: (1.0, 1.0),
        origin: (0.0, 0.0),
        context: &context,
        work: &mut work,
    };
    let Shape::Point(point) = ready(grid.aggregate(&input, OverlayOp::Intersection).unwrap())
    else {
        panic!("three original roots coalesce, each with a unique clock");
    };
    assert_eq!((point.x, point.y, point.z()), (0.0, 0.0, Some(40.0)));
}

#[test]
fn chart_grid_aggregate_requires_one_original_three_line_junction() {
    let domain =
        crate::geometry::TopologyDomain::Chart(crate::geographic::GeographicFrame::crs84());
    let model = crate::crs::metric_model(Some("OGC:CRS84")).unwrap();
    let metric = crate::crs::GeodesicMetric::from_model(&model).unwrap();
    let access = || Ok(&metric);
    let context = SourceArcContext::new(domain, Some(&access));
    let run = |words: [&str; 3]| {
        let input = rows(words.into_iter().map(parse).collect(), &[]);
        let mut work = GridWork::new("Chart junction", 100_000);
        GeographicGrid {
            size: (1.0, 1.0),
            origin: (0.0, 0.0),
            context: &context,
            work: &mut work,
        }
        .aggregate(&input, OverlayOp::Intersection)
        .unwrap()
    };
    let horizontal = "LINESTRING ZM(-1.75 0.25 0 0,2.25 0.25 20 20)";
    let vertical = "LINESTRING ZM(0.25 -1.75 40 10,0.25 2.25 40 10)";
    for words in [
        [
            horizontal,
            vertical,
            "LINESTRING ZM(-2 -2 100 10,2 2 100 10)",
        ],
        [
            "LINESTRING ZM(2 2 100 10,-2 -2 100 10)",
            "LINESTRING ZM(0.25 2.25 40 10,0.25 -1.75 40 10)",
            "LINESTRING ZM(2.25 0.25 20 20,-1.75 0.25 0 0)",
        ],
    ] {
        let Shape::Point(p) = ready(run(words)) else {
            panic!("expected one jointly selected Chart junction");
        };
        assert_eq!((p.x, p.y), (0.0, 0.0));
        // The constant-latitude source crosses halfway. All three
        // occurrence donors enter once, even after order and reversal.
        assert!((p.z().unwrap() - 50.0).abs() < 1e-11);
        assert!((p.m().unwrap() - 10.0).abs() < 1e-11);
    }
    let Shape::Point(conflict) = ready(run([
        horizontal,
        vertical,
        "LINESTRING ZM(-2 -2 100 100,2 2 100 100)",
    ])) else {
        panic!("a measure conflict does not remove the junction");
    };
    assert!((conflict.z().unwrap() - 50.0).abs() < 1e-11);
    assert_eq!(conflict.m(), None);

    let Shape::Point(point) = ready(run([
        "LINESTRING(-1.75 0.25,2.25 0.25)",
        "LINESTRING(0.25 -1.75,0.25 2.25)",
        "LINESTRING(-2 -1.875,2 2.125)",
    ])) else {
        panic!("distinct authored crossings coalesce in the XY drawing");
    };
    assert_eq!(
        (point.x, point.y, point.z(), point.m()),
        (0.0, 0.0, None, None)
    );
}

#[test]
fn grid_aggregate_chooses_one_closest_original_crossing_per_edge() {
    let domain =
        crate::geometry::TopologyDomain::Chart(crate::geographic::GeographicFrame::crs84());
    let model = crate::crs::metric_model(Some("OGC:CRS84")).unwrap();
    let metric = crate::crs::GeodesicMetric::from_model(&model).unwrap();
    let access = || Ok(&metric);
    let context = SourceArcContext::new(domain, Some(&access));
    let run = |words: &[&str], z: f64, m: f64| {
        let shapes = words.iter().copied().map(parse).collect::<Vec<_>>();
        let reversed = shapes
            .iter()
            .rev()
            .map(|shape| {
                let Shape::LineString(line) = shape else {
                    return shape.clone();
                };
                let points = line.points().rev().collect::<Vec<_>>();
                Shape::LineString(
                    crate::geometry::LineSeq::try_new(
                        crate::geometry::CoordSeq::try_from_points(&points).unwrap(),
                    )
                    .unwrap(),
                )
            })
            .collect();
        for shapes in [shapes, reversed] {
            let input = rows(shapes, &[]);
            let mut work = GridWork::new("Chart coalesced original crossings", 100_000);
            let mut geographic = GeographicGrid {
                size: (1.0, 1.0),
                origin: (0.0, 0.0),
                context: &context,
                work: &mut work,
            };
            let results = [
                geographic
                    .aggregate(&input, OverlayOp::Intersection)
                    .unwrap(),
                aggregate(
                    &input,
                    PlanarGrid::new((1.0, 1.0), (0.0, 0.0)),
                    OverlayOp::Intersection,
                )
                .unwrap(),
            ];
            for (domain, result) in ["Chart", "Cartesian"].into_iter().zip(results) {
                let GridOutcome::Ready(Shape::Point(p)) = result else {
                    panic!("{domain}: expected one grid point for {words:?}");
                };
                assert_eq!((p.x, p.y), (0.0, 0.0));
                assert!(
                    (p.z().unwrap() - z).abs() < 1e-11,
                    "{domain}: {words:?}: {p:?}"
                );
                assert!(
                    (p.m().unwrap() - m).abs() < 1e-11,
                    "{domain}: {words:?}: {p:?}"
                );
            }
        }
    };
    // The horizontal crossings at 1/8 and 1/4 carry 18.75 and 20.
    // The closer first position contributes once, with 40 and 100.
    let vertical = "LINESTRING ZM(0.25 -1.75 40 18.75,0.25 2.25 40 18.75)";
    let diagonal = "LINESTRING ZM(-2 -1.875 100 18.75,2 2.125 100 18.75)";
    run(
        &[
            "LINESTRING ZM(-1.75 0.25 0 0,2.25 0.25 40 40)",
            vertical,
            diagonal,
        ],
        52.916_666_666_666_664,
        18.75,
    );
    // Move the farther crossing from 1/4 to 5/16; the vote does not change.
    run(
        &[
            "LINESTRING ZM(-1.75 0.25 0 0,2.25 0.25 40 40)",
            "LINESTRING ZM(0.3125 -1.75 40 18.75,0.3125 2.25 40 18.75)",
            diagonal,
        ],
        52.916_666_666_666_664,
        18.75,
    );
    // Equal distances at x = ±1/4 on y = 1/8. The smaller original X wins.
    run(
        &[
            "LINESTRING ZM(-1.75 0.125 0 0,2.25 0.125 40 40)",
            "LINESTRING ZM(0.25 -1.75 40 15,0.25 2.25 40 15)",
            "LINESTRING ZM(-2 -0.75 100 15,2 1.25 100 15)",
        ],
        51.666_666_666_666_664,
        15.0,
    );
    // This farther original endpoint supplies the literal record instead
    // of either generated crossing on the same edge.
    run(
        &[
            "LINESTRING ZM(-0.375 0.25 70 18.75,2.25 0.25 200 200)",
            vertical,
            diagonal,
        ],
        70.0,
        18.75,
    );
    // A third retained contact lies strictly between two collapsed line
    // crossings. It is the closest, although no surviving horizontal
    // link uses that contact as an endpoint. The point root also votes.
    run(
        &[
            "LINESTRING ZM(-1.75 0.125 0 0,2.25 0.125 40 40)",
            "LINESTRING ZM(0.25 -1.75 40 17.5,0.25 2.25 40 17.5)",
            "LINESTRING ZM(-2 -0.75 100 17.5,2 1.25 100 17.5)",
            "POINT ZM(0 0.125 100 17.5)",
        ],
        64.375,
        17.5,
    );
}

#[test]
fn chart_grid_closest_crossing_uses_original_longitude_lift() {
    let domain =
        crate::geometry::TopologyDomain::Chart(crate::geographic::GeographicFrame::crs84());
    let model = crate::crs::metric_model(Some("OGC:CRS84")).unwrap();
    let metric = crate::crs::GeodesicMetric::from_model(&model).unwrap();
    let access = || Ok(&metric);
    let context = SourceArcContext::new(domain, Some(&access));
    let input = rows(
        [
            "LINESTRING Z(-177.25 0.25 0,178.75 0.25 40)",
            "LINESTRING Z(-179.25 -1.75 40,-179.25 2.25 40)",
            "LINESTRING Z(-177 -1.875 100,179 2.125 100)",
        ]
        .map(parse)
        .into_iter()
        .collect(),
        &[],
    );
    let mut work = GridWork::new("Chart coalesced crossings on lifted sheet", 100_000);
    let mut grid = GeographicGrid {
        size: (1.0, 1.0),
        origin: (0.0, 0.0),
        context: &context,
        work: &mut work,
    };
    let Shape::Point(point) = ready(grid.aggregate(&input, OverlayOp::Intersection).unwrap())
    else {
        panic!("the wrapped sources meet at one literal on the negative sheet");
    };
    assert_eq!((point.x, point.y), (-179.0, 0.0));
    assert!((point.z().unwrap() - 52.916_666_666_666_664).abs() < 1e-11);
}

#[test]
fn chart_grid_aggregate_certifies_axis_forced_run_across_three_sources() {
    let domain =
        crate::geometry::TopologyDomain::Chart(crate::geographic::GeographicFrame::crs84());
    let model = crate::crs::metric_model(Some("OGC:CRS84")).unwrap();
    let metric = crate::crs::GeodesicMetric::from_model(&model).unwrap();
    let access = || Ok(&metric);
    let context = SourceArcContext::new(domain, Some(&access));
    for words in [
        [
            "LINESTRING Z(0.25 -0.125 0,4.25 -0.125 40)",
            "LINESTRING Z(1.25 0.125 30,5.25 0.125 70)",
            "LINESTRING Z(2.25 0.25 90,3.25 0.25 100)",
        ],
        [
            "LINESTRING Z(3.25 0.25 100,2.25 0.25 90)",
            "LINESTRING Z(5.25 0.125 70,1.25 0.125 30)",
            "LINESTRING Z(4.25 -0.125 40,0.25 -0.125 0)",
        ],
    ] {
        let input = rows(words.into_iter().map(parse).collect(), &[]);
        let mut work = GridWork::new("Chart forced shared run", 100_000);
        let mut grid = GeographicGrid {
            size: (1.0, 1.0),
            origin: (0.0, 0.0),
            context: &context,
            work: &mut work,
        };
        let Shape::LineString(common) =
            ready(grid.aggregate(&input, OverlayOp::Intersection).unwrap())
        else {
            panic!("every legal drawing shares the central interval");
        };
        let mut points = common.points().collect::<Vec<_>>();
        points.sort_unstable_by(|a, b| a.x.total_cmp(&b.x));
        assert_eq!(points.len(), 2);
        // The two longer lines contribute at the inverse midpoints;
        // the shorter line contributes its original endpoint fields.
        for (p, x, z) in [(points[0], 2.0, 145.0 / 3.0), (points[1], 3.0, 175.0 / 3.0)] {
            assert_eq!((p.x, p.y), (x, 0.0));
            assert!((p.z().unwrap() - z).abs() < 1e-11);
        }
    }
}

#[test]
fn chart_grid_aggregate_selects_authored_run_with_changing_owners() {
    let domain =
        crate::geometry::TopologyDomain::Chart(crate::geographic::GeographicFrame::crs84());
    let model = crate::crs::metric_model(Some("OGC:CRS84")).unwrap();
    let metric = crate::crs::GeodesicMetric::from_model(&model).unwrap();
    let access = || Ok(&metric);
    let context = SourceArcContext::new(domain, Some(&access));
    for words in [
        [
            "LINESTRING Z(0.25 0.25 0,4.25 0.25 40)",
            "LINESTRING Z(1.25 0.25 30,5.25 0.25 70)",
            "LINESTRING Z(2.25 0.25 90,3.25 0.25 100)",
        ],
        [
            "LINESTRING Z(3.25 0.25 100,2.25 0.25 90)",
            "LINESTRING Z(5.25 0.25 70,1.25 0.25 30)",
            "LINESTRING Z(4.25 0.25 40,0.25 0.25 0)",
        ],
    ] {
        let input = rows(words.into_iter().map(parse).collect(), &[]);
        let mut work = GridWork::new("Chart authored shared run", 100_000);
        let mut grid = GeographicGrid {
            size: (1.0, 1.0),
            origin: (0.0, 0.0),
            context: &context,
            work: &mut work,
        };
        let Shape::LineString(common) =
            ready(grid.aggregate(&input, OverlayOp::Intersection).unwrap())
        else {
            panic!("the three originals share exactly one interval");
        };
        let mut points = common.points().collect::<Vec<_>>();
        points.sort_unstable_by(|a, b| a.x.total_cmp(&b.x));
        assert_eq!(points.len(), 2);
        for (p, x, z) in [(points[0], 2.0, 50.0), (points[1], 3.0, 60.0)] {
            assert_eq!((p.x, p.y), (x, 0.0));
            assert!((p.z().unwrap() - z).abs() < 1e-11);
        }
    }
}

#[test]
fn chart_grid_aggregate_keeps_two_directed_events_on_one_source() {
    let domain =
        crate::geometry::TopologyDomain::Chart(crate::geographic::GeographicFrame::crs84());
    let model = crate::crs::metric_model(Some("OGC:CRS84")).unwrap();
    let metric = crate::crs::GeodesicMetric::from_model(&model).unwrap();
    let access = || Ok(&metric);
    let context = SourceArcContext::new(domain, Some(&access));
    let test = |words: [&str; 3], left_z: f64| {
        let input = rows(words.into_iter().map(parse).collect(), &[]);
        let mut work = GridWork::new("Chart multiple authored events", 100_000);
        let mut grid = GeographicGrid {
            size: (1.0, 1.0),
            origin: (0.0, 0.0),
            context: &context,
            work: &mut work,
        };
        assert!(ready(grid.aggregate(&input, OverlayOp::Intersection).unwrap()).is_empty());
        let Shape::MultiLineString(lines) =
            ready(grid.aggregate(&input, OverlayOp::Union).unwrap())
        else {
            panic!("expected jointly selected linework");
        };
        let mut got = [false; 2];
        for p in lines.iter().flat_map(|line| line.points()) {
            if (p.x, p.y) == (-1.0, 0.0) {
                got[0] = true;
                assert!((p.z().unwrap() - left_z).abs() < 1e-11);
            } else if (p.x, p.y) == (1.0, 0.0) {
                got[1] = true;
                assert!((p.z().unwrap() - 120.0).abs() < 1e-11);
            }
        }
        assert_eq!(got, [true, true]);
    };
    let a = "LINESTRING Z(-2.75 0.25 0,3.25 0.25 60)";
    let c = "LINESTRING Z(1.25 -2 200,1.25 2 200)";
    test([a, "LINESTRING Z(-1.25 -2 100,-1.25 2 100)", c], 57.5);
    test(
        [
            "LINESTRING Z(1.25 2 200,1.25 -2 200)",
            "LINESTRING Z(3.25 0.25 60,-2.75 0.25 0)",
            "LINESTRING Z(-1.25 2 100,-1.25 -2 100)",
        ],
        57.5,
    );
    // The left T exists only after reconstruction: the tip snaps to -1,
    // and the midpoint of the horizontal source's inverse has x=-1.
    test([a, "LINESTRING Z(-1.25 0.375 100,-1.25 2 100)", c], 58.75);
    test(
        [
            "LINESTRING Z(-1.25 2 100,-1.25 0.375 100)",
            "LINESTRING Z(1.25 2 200,1.25 -2 200)",
            "LINESTRING Z(3.25 0.25 60,-2.75 0.25 0)",
        ],
        58.75,
    );
}

#[test]
fn chart_grid_joint_search_must_edit_two_occurrences_to_save_both_pieces() {
    let frame = crate::geographic::GeographicFrame::crs84();
    let model = crate::crs::metric_model(Some("OGC:CRS84")).unwrap();
    let metric = crate::crs::GeodesicMetric::from_model(&model).unwrap();
    let access = || Ok(&metric);
    let context =
        SourceArcContext::new(crate::geometry::TopologyDomain::Chart(frame), Some(&access));
    // In each band all mandatory boundary stations lie on a single
    // retraced chord. The bands have disjoint inverse footprints, so
    // ANY single-occurrence edit leaves the other original piece dead.
    let lower = "POLYGON((0 0,0.25 0.125,1 0.625,0.375 0,0 0))";
    let upper = "POLYGON((0 10,0.25 10.125,1 10.625,0.375 10,0 10))";
    let upper_reversed = "POLYGON((0 10,0.375 10,1 10.625,0.25 10.125,0 10))";
    let run = |pair: [&str; 2], budget| {
        let input = rows(pair.into_iter().map(parse).collect(), &[]);
        let mut work = GridWork::new("Chart joint two-piece recovery", budget);
        GeographicGrid {
            size: (1.0, 1.0),
            origin: (0.0, 0.0),
            context: &context,
            work: &mut work,
        }
        .aggregate(&input, OverlayOp::Union)
    };
    assert!(matches!(
        run([lower, upper], 2_000).unwrap_err().kind(),
        crate::error::ErrorKind::Geometry(
            crate::geometry::GeometryErrorKind::GeographicGridWorkLimit { .. }
        )
    ));
    for pair in [[lower, upper], [upper_reversed, lower]] {
        let Shape::MultiPolygon(result) = ready(run(pair, 500_000).unwrap()) else {
            panic!("both original pieces must survive the same joint reconstruction");
        };
        let mut components = result
            .iter()
            .map(|polygon| {
                assert_eq!(polygon.rings().len(), 1);
                let mut vertices = polygon
                    .shell()
                    .unwrap()
                    .coords()
                    .points()
                    .skip(1)
                    .map(|p| (p.x, p.y))
                    .collect::<Vec<_>>();
                vertices.sort_unstable_by(|a, b| a.0.total_cmp(&b.0).then(a.1.total_cmp(&b.1)));
                vertices
            })
            .collect::<Vec<_>>();
        components.sort_unstable_by(|a, b| a[0].1.total_cmp(&b[0].1));
        assert_eq!(components, [[(0.0, 0.0), (1.0, 0.0), (1.0, 1.0)], [
            (0.0, 10.0),
            (1.0, 10.0),
            (1.0, 11.0)
        ]]);
    }
}

const SPANNING_CHART_HOLE: &str = "POLYGON((0 0,8 0,8 8,0 8,0 0),(3 0,5 0,5 8,3 8,3 0))";

const SPANNING_CHART_HOLE_REVERSED: &str = "POLYGON((0 0,0 8,8 8,8 0,0 0),(3 0,3 8,5 8,5 0,3 0))";

#[test]
fn chart_grid_spanning_hole_original_chart_occupies_two_strips() {
    use crate::geometry::relate::Loc;
    let frame = crate::geographic::GeographicFrame::crs84();
    for polygon in [SPANNING_CHART_HOLE, SPANNING_CHART_HOLE_REVERSED] {
        let shape = parse(polygon);
        let view = crate::geographic::ScalarGeographicView::try_new(frame, &shape).unwrap();
        let original =
            topology::ExactGeographicTopology::from_views(frame, std::iter::once(view)).unwrap();
        for (x, y, area) in [
            (1.0, 4.0, Loc::Interior),
            (4.0, 4.0, Loc::Exterior),
            (7.0, 4.0, Loc::Interior),
            (4.0, 0.0, Loc::Exterior),
            (4.0, 8.0, Loc::Exterior),
        ] {
            assert_eq!(
                original
                    .locate_point(crate::geometry::Point::new_raw_xy(x, y))
                    .unwrap()
                    .area,
                area,
                "({x}, {y})"
            );
        }
    }
}

#[test]
fn chart_grid_spanning_hole_preserves_two_components_of_one_operand() {
    let frame = crate::geographic::GeographicFrame::crs84();
    let model = crate::crs::metric_model(Some("OGC:CRS84")).unwrap();
    let metric = crate::crs::GeodesicMetric::from_model(&model).unwrap();
    let access = || Ok(&metric);
    let context =
        SourceArcContext::new(crate::geometry::TopologyDomain::Chart(frame), Some(&access));
    let run = |pair: [&str; 2], op, budget| {
        let input = rows(pair.into_iter().map(parse).collect(), &[]);
        let mut work = GridWork::new("Chart spanning hole", budget);
        GeographicGrid {
            size: (1.0, 1.0),
            origin: (0.0, 0.0),
            context: &context,
            work: &mut work,
        }
        .aggregate(&input, op)
    };
    for (pair, gap_probe) in [
        ([SPANNING_CHART_HOLE, "POINT(4 0)"], "POINT(4 0)"),
        (["POINT(4 8)", SPANNING_CHART_HOLE_REVERSED], "POINT(4 8)"),
    ] {
        assert!(ready(run(pair, OverlayOp::Intersection, 500_000).unwrap()).is_empty());
        let Shape::GeometryCollection(union) = ready(run(pair, OverlayOp::Union, 500_000).unwrap())
        else {
            panic!("two occupied components and a detached probe must survive");
        };
        assert_eq!(union.iter().count(), 3);
        assert!(union.iter().any(|part| part == &parse(gap_probe)));
        let mut bounds = Vec::new();
        for part in &union {
            let Shape::Polygon(polygon) = part else {
                continue;
            };
            assert_eq!(polygon.rings().len(), 1);
            let points = polygon
                .shell()
                .unwrap()
                .coords()
                .points()
                .collect::<Vec<_>>();
            assert_eq!(
                points
                    .array_windows()
                    .map(|[a, b]| a.x * b.y - a.y * b.x)
                    .sum::<f64>()
                    .abs(),
                48.0
            );
            bounds.push(
                points
                    .iter()
                    .fold([f64::INFINITY, f64::NEG_INFINITY], |[lo, hi], p| {
                        [lo.min(p.x), hi.max(p.x)]
                    }),
            );
        }
        bounds.sort_unstable_by(|a, b| a[0].total_cmp(&b[0]));
        assert_eq!(bounds, [[0.0, 3.0], [5.0, 8.0]]);
    }
    let line = "LINESTRING(-1 4,9 4)";
    for pair in [[SPANNING_CHART_HOLE, line], [
        "LINESTRING(9 4,-1 4)",
        SPANNING_CHART_HOLE_REVERSED,
    ]] {
        let Shape::MultiLineString(inside) =
            ready(run(pair, OverlayOp::Intersection, 500_000).unwrap())
        else {
            panic!("the same operand occupies both sides of the gap");
        };
        let mut intervals = inside
            .iter()
            .map(|line| {
                let mut xs = line
                    .points()
                    .map(|p| {
                        assert_eq!(p.y, 4.0);
                        p.x
                    })
                    .collect::<Vec<_>>();
                xs.sort_unstable_by(f64::total_cmp);
                xs
            })
            .collect::<Vec<_>>();
        intervals.sort_unstable_by(|a, b| a[0].total_cmp(&b[0]));
        assert_eq!(intervals, [vec![0.0, 3.0], vec![5.0, 8.0]]);
    }
    assert!(matches!(
        run([SPANNING_CHART_HOLE, line], OverlayOp::Intersection, 40)
            .unwrap_err()
            .kind(),
        crate::error::ErrorKind::Geometry(
            crate::geometry::GeometryErrorKind::GeographicGridWorkLimit { .. }
        )
    ));
}

#[test]
fn chart_grid_binds_measured_returns_only_at_original_incidence() {
    let frame = crate::geographic::GeographicFrame::crs84();
    let model = crate::crs::metric_model(Some("OGC:CRS84")).unwrap();
    let metric = crate::crs::GeodesicMetric::from_model(&model).unwrap();
    let access = || Ok(&metric);
    let context =
        SourceArcContext::new(crate::geometry::TopologyDomain::Chart(frame), Some(&access));
    let run = |mut shapes: Vec<Shape>, op, reverse| {
        if reverse {
            shapes.reverse();
        }
        let mut work = GridWork::new("Chart measured return incidence", 500_000);
        ready(
            GeographicGrid {
                size: (1.0, 1.0),
                origin: (0.0, 0.0),
                context: &context,
                work: &mut work,
            }
            .aggregate(&rows(shapes, &[]), op)
            .unwrap(),
        )
    };
    let joined = parse("POINT ZM(3 0 110 100)");
    for (reverse, m) in [(false, 100), (true, 100), (false, 200), (true, 200)] {
        let shell = if reverse {
            "(0 0 0 100,0 8 0 100,8 8 80 100,8 0 80 100,0 0 0 100)"
        } else {
            "(0 0 0 100,8 0 80 100,8 8 80 100,0 8 0 100,0 0 0 100)"
        };
        let hole = if reverse {
            format!("(3 0 100 {m},3 8 100 {m},5 8 200 {m},5 0 200 {m},3 0 100 {m})")
        } else {
            format!("(3 0 100 {m},5 0 200 {m},5 8 200 {m},3 8 100 {m},3 0 100 {m})")
        };
        let area = parse(&format!("POLYGON ZM({shell},{hole})"));
        let boundary_m = (m == 100).then_some(100.0);
        for (point, z, want_m) in [
            ("POINT Z(4 0 350)", 180.0, boundary_m),
            ("POINT ZM(4 0.25 350 77)", 350.0, Some(77.0)),
        ] {
            let probe = parse(point);
            assert!(
                run(
                    vec![area.clone(), probe.clone()],
                    OverlayOp::Intersection,
                    reverse
                )
                .is_empty()
            );
            let Shape::GeometryCollection(union) = run(
                vec![area.clone(), probe, joined.clone()],
                OverlayOp::Union,
                reverse,
            ) else {
                panic!("two occupied strips and a detached point must survive");
            };
            let mut strips = Vec::new();
            let mut detached = 0;
            for member in &union {
                match member {
                    Shape::Point(p) => {
                        detached += 1;
                        assert_eq!((p.x, p.y, p.z(), p.m()), (4.0, 0.0, Some(z), want_m));
                    },
                    Shape::Polygon(polygon) => {
                        assert_eq!(polygon.rings().len(), 1);
                        let shell = polygon.shell().unwrap();
                        let points = shell.coords().points().skip(1).collect::<Vec<_>>();
                        assert_eq!(points.len(), 4);
                        let min = points.iter().map(|p| p.x).min_by(f64::total_cmp).unwrap();
                        let max = points.iter().map(|p| p.x).max_by(f64::total_cmp).unwrap();
                        strips.push((min, max));
                        if min == 0.0 {
                            let corner = points.iter().find(|p| (p.x, p.y) == (3.0, 0.0)).unwrap();
                            // One clipped shell clock (30), one authored hole
                            // vertex (100), and one independent point (110).
                            assert_eq!((corner.z(), corner.m()), (Some(80.0), boundary_m));
                            let reused = run(
                                vec![member.clone(), parse("POINT(3 0)")],
                                OverlayOp::Intersection,
                                reverse,
                            );
                            let Shape::Point(p) = reused else {
                                panic!("reused strip must own its joined boundary");
                            };
                            assert_eq!(p, *corner);
                            assert!(
                                run(
                                    vec![member.clone(), parse("POINT(4 0)")],
                                    OverlayOp::Intersection,
                                    reverse
                                )
                                .is_empty()
                            );
                        }
                    },
                    Shape::MultiPoint(_)
                    | Shape::LineString(_)
                    | Shape::MultiLineString(_)
                    | Shape::MultiPolygon(_)
                    | Shape::GeometryCollection(_)
                    | Shape::Empty(..) => {
                        panic!("unexpected selected return member {member:?}")
                    },
                    Shape::Extended(_) => unreachable!("test fixtures hold simple features only"),
                }
            }
            strips.sort_unstable_by(|a, b| a.0.total_cmp(&b.0));
            assert_eq!(strips, [(0.0, 3.0), (5.0, 8.0)]);
            assert_eq!(detached, 1);
        }
        let line = parse(if reverse {
            "LINESTRING Z(9 4 300,-1 4 300)"
        } else {
            "LINESTRING Z(-1 4 300,9 4 300)"
        });
        let Shape::MultiLineString(selected) =
            run(vec![area, line], OverlayOp::Intersection, reverse)
        else {
            panic!("the crossing line must retain only both originally occupied strips");
        };
        let mut ports = selected
            .iter()
            .flat_map(|line| line.points())
            .map(|p| (p.x, p.y, p.z(), p.m()))
            .collect::<Vec<_>>();
        ports.sort_unstable_by(|a, b| a.0.total_cmp(&b.0));
        assert_eq!(ports, [
            (0.0, 4.0, Some(150.0), Some(100.0)),
            (3.0, 4.0, Some(200.0), Some(f64::from(m))),
            (5.0, 4.0, Some(250.0), Some(f64::from(m))),
            (8.0, 4.0, Some(190.0), Some(100.0))
        ]);
    }
}

#[test]
fn chart_grid_keeps_both_fragments_of_the_notched_shell_edge() {
    let frame = crate::geographic::GeographicFrame::crs84();
    let model = crate::crs::metric_model(Some("OGC:CRS84")).unwrap();
    let metric = crate::crs::GeodesicMetric::from_model(&model).unwrap();
    let access = || Ok(&metric);
    let context =
        SourceArcContext::new(crate::geometry::TopologyDomain::Chart(frame), Some(&access));
    let polygon = "POLYGON((0 0,8 0,8 8,0 8,0 0),(2 0,6 0,4 3,2 0))";
    let reversed = "POLYGON((0 0,0 8,8 8,8 0,0 0),(2 0,6 0,4 3,2 0))";
    let line = "LINESTRING(3 0,5 0)";
    for pair in [[polygon, line], [line, reversed]] {
        let input = rows(pair.into_iter().map(parse).collect(), &[]);
        let run = |op| {
            let mut work = GridWork::new("Chart two live intervals one original root", 500_000);
            ready(
                GeographicGrid {
                    size: (1.0, 1.0),
                    origin: (0.0, 0.0),
                    context: &context,
                    work: &mut work,
                }
                .aggregate(&input, op)
                .unwrap(),
            )
        };
        assert!(run(OverlayOp::Intersection).is_empty());
        let Shape::GeometryCollection(union) = run(OverlayOp::Union) else {
            panic!("return does not occupy the boundary of the notch");
        };
        assert_eq!(union.iter().count(), 2);
        let path = union.iter().find_map(as_line_string).unwrap();
        let mut original_line = path.points().map(|p| (p.x, p.y)).collect::<Vec<_>>();
        original_line.sort_unstable_by(|a, b| a.0.total_cmp(&b.0));
        assert_eq!(original_line, [(3.0, 0.0), (5.0, 0.0)]);
        let area = union.iter().find_map(as_polygon).unwrap();
        assert_eq!(area.rings().len(), 1);
        let points = area.shell().unwrap().coords().points().collect::<Vec<_>>();
        let mut bottom = points
            .array_windows()
            .filter_map(|[a, b]| (a.y == 0.0 && b.y == 0.0).then_some([a.x.min(b.x), a.x.max(b.x)]))
            .collect::<Vec<_>>();
        bottom.sort_unstable_by(|a, b| a[0].total_cmp(&b[0]));
        assert_eq!(bottom, [[0.0, 2.0], [6.0, 8.0]]);
        assert_eq!(
            points
                .array_windows()
                .map(|[a, b]| a.x * b.y - a.y * b.x)
                .sum::<f64>()
                .abs(),
            116.0
        );
    }
}

#[test]
fn chart_grid_uses_actual_shared_return_piece_without_publishing_its_return() {
    let frame = crate::geographic::GeographicFrame::crs84();
    let model = crate::crs::metric_model(Some("OGC:CRS84")).unwrap();
    let metric = crate::crs::GeodesicMetric::from_model(&model).unwrap();
    let access = || Ok(&metric);
    let context =
        SourceArcContext::new(crate::geometry::TopologyDomain::Chart(frame), Some(&access));
    let original = "POLYGON((0 0,0.25 0.125,1 0.625,2 -1,0 0),(0 0,0.375 0,1 0.625,2 -1,0 0))";
    let reversed = "POLYGON((0 0,2 -1,1 0.625,0.25 0.125,0 0),(0 0,0.375 0,1 0.625,2 -1,0 0))";
    let segmented = "POLYGON((0 0,0.25 0.125,1 0.625,2 -1,0 0),(0 0,0.375 0,1 0.625,1.5 -0.1875,2 -1,1 -0.5,0 0))";
    // The hole departs the return at t=1/2 of the shell's B->C
    // edge. B->D is live at its original clock interval [0,1/2].
    let partial = "POLYGON((0 0,0.25 0.125,1 0.625,2 -1,0 0),(0 0,0.375 0,1.5 -0.1875,2 -1,0 0))";
    let wrong_side = "POLYGON((0 0,0.25 0.125,1 0.625,2 -1,0 0),(0 0,0.25 0.25,1 0.625,2 -1,0 0))";
    let line = "LINESTRING(0 -1,4 -1)";
    let run = |pair: [&str; 2], op| {
        let input = rows(pair.into_iter().map(parse).collect(), &[]);
        let mut work = GridWork::new("Chart occupied piece with common original return", 500_000);
        GeographicGrid {
            size: (1.0, 1.0),
            origin: (0.0, 0.0),
            context: &context,
            work: &mut work,
        }
        .aggregate(&input, op)
        .unwrap()
    };
    let original_sites = [(0.0, 0.0), (1.0, 0.0), (1.0, 1.0)];
    let partial_sites = [(0.0, 0.0), (1.0, 1.0), (2.0, 0.0)];
    for (pair, expected) in [
        ([original, line], original_sites),
        ([line, reversed], original_sites),
        ([segmented, line], original_sites),
        ([partial, line], partial_sites),
    ] {
        let Shape::GeometryCollection(result) = ready(run(pair, OverlayOp::Union)) else {
            panic!("one occupied piece and a detached line must survive");
        };
        assert_eq!(result.iter().count(), 2);
        for part in &result {
            match part {
                Shape::Polygon(polygon) => {
                    assert_eq!(polygon.rings().len(), 1);
                    let mut sites = polygon
                        .shell()
                        .unwrap()
                        .coords()
                        .points()
                        .skip(1)
                        .map(|p| (p.x, p.y))
                        .collect::<Vec<_>>();
                    sites.sort_unstable_by(|a, b| a.0.total_cmp(&b.0).then(a.1.total_cmp(&b.1)));
                    assert_eq!(sites, expected);
                },
                Shape::LineString(line) => {
                    let mut sites = line.points().map(|p| (p.x, p.y)).collect::<Vec<_>>();
                    sites.sort_unstable_by(|a, b| a.0.total_cmp(&b.0));
                    assert_eq!(sites, [(0.0, -1.0), (4.0, -1.0)]);
                },
                other @ (Shape::Point(_)
                | Shape::MultiPoint(_)
                | Shape::MultiLineString(_)
                | Shape::MultiPolygon(_)
                | Shape::GeometryCollection(_)
                | Shape::Empty(..)) => panic!("unexpected selected part: {other:?}"),
                Shape::Extended(_) => unreachable!("test fixtures hold simple features only"),
            }
        }
        assert!(ready(run(pair, OverlayOp::Intersection)).is_empty());
    }
    assert!(matches!(
        run([wrong_side, line], OverlayOp::Union),
        GridOutcome::Unresolved(_)
    ));
}

#[test]
fn chart_grid_recovers_the_original_thin_occupied_piece_before_selection() {
    let frame = crate::geographic::GeographicFrame::crs84();
    let model = crate::crs::metric_model(Some("OGC:CRS84")).unwrap();
    let metric = crate::crs::GeodesicMetric::from_model(&model).unwrap();
    let access = || Ok(&metric);
    let context =
        SourceArcContext::new(crate::geometry::TopologyDomain::Chart(frame), Some(&access));
    // Cancel the coincident return of the planar shell/hole fixture in
    // its authored boundary, not in the planner: the original piece
    // still has exact chart-coordinate area 13/128.
    let thin = "POLYGON((0 0,0.25 0.125,1 0.625,0.375 0,0 0))";
    let reversed = "POLYGON((0 0,0.375 0,1 0.625,0.25 0.125,0 0))";
    let cannot_survive = "POLYGON((0 0,0.25 0.125,1 0.25,0.375 0,0 0))";
    let select = |pair: [Shape; 2], op, budget| {
        let input = rows(pair.into(), &[]);
        let mut work = GridWork::new("Chart original occupied piece recourse", budget);
        GeographicGrid {
            size: (1.0, 1.0),
            origin: (0.0, 0.0),
            context: &context,
            work: &mut work,
        }
        .aggregate(&input, op)
    };
    let run = |pair: [&str; 2], op, budget| select(pair.map(parse), op, budget);
    assert!(matches!(
        run([thin, "POINT(0 0)"], OverlayOp::Union, 40)
            .unwrap_err()
            .kind(),
        crate::error::ErrorKind::Geometry(
            crate::geometry::GeometryErrorKind::GeographicGridWorkLimit { .. }
        )
    ));
    for pair in [[thin, "POINT(0 0)"], ["POINT(0 0)", reversed]] {
        let Shape::Polygon(output) = ready(run(pair, OverlayOp::Union, 200_000).unwrap()) else {
            panic!("the original piece has an authorized positive-area word");
        };
        assert_eq!(output.rings().len(), 1);
        let mut sites = output
            .shell()
            .unwrap()
            .coords()
            .points()
            .skip(1)
            .map(|p| (p.x, p.y))
            .collect::<Vec<_>>();
        sites.sort_unstable_by(|a, b| a.0.total_cmp(&b.0).then(a.1.total_cmp(&b.1)));
        assert_eq!(sites, [(0.0, 0.0), (1.0, 0.0), (1.0, 1.0)]);
        assert_eq!(
            ready(
                select(
                    [Shape::Polygon(output), parse("MULTIPOINT((1 1),(0 1))")],
                    OverlayOp::Intersection,
                    200_000,
                )
                .unwrap()
            ),
            parse("POINT(1 1)"),
        );
    }
    assert!(ready(run(["POINT(7 3)", thin], OverlayOp::Intersection, 200_000).unwrap()).is_empty());
    // Its source shell is positive, but every original span is
    // confined to the same literal latitude. It leaves no boundary.
    let cannot_survive_reversed = "POLYGON((0 0,0.375 0,1 0.25,0.25 0.125,0 0))";
    for pair in [[cannot_survive, "POINT(0 0)"], [
        "POINT(0 0)",
        cannot_survive_reversed,
    ]] {
        let selected = ready(run(pair, OverlayOp::Union, 200_000).unwrap());
        assert_eq!(selected, parse("POINT(0 0)"));
        assert_eq!(
            ready(
                select(
                    [selected, parse("MULTIPOINT((0 0),(1 0))")],
                    OverlayOp::Intersection,
                    200_000,
                )
                .unwrap()
            ),
            parse("POINT(0 0)"),
        );
        assert_eq!(
            ready(run(pair, OverlayOp::Intersection, 200_000).unwrap()),
            parse("POINT EMPTY")
        );
    }
    assert_eq!(
        ready(run([cannot_survive, "POLYGON EMPTY"], OverlayOp::Union, 200_000).unwrap()),
        parse("POLYGON EMPTY")
    );
}

#[test]
fn chart_grid_withdraws_only_confined_native_polygon_members_and_their_donors() {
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
    let context =
        SourceArcContext::new(crate::geometry::TopologyDomain::Chart(frame), Some(&access));
    let run = |parts, op| {
        let mut work = GridWork::new("Chart native confined polygon member", 300_000);
        ready(
            GeographicGrid {
                size: (1., 1.),
                origin: (0., 0.),
                context: &context,
                work: &mut work,
            }
            .aggregate(&rows(parts, &[]), op)
            .unwrap(),
        )
    };
    let point = parse("POINT ZM(0 96 80 100)");
    let line = parse("LINESTRING ZM(0 95 20 100,0 97 60 100)");
    let selector = parse("MULTIPOINT ZM((0 96 80 100),(12 96 80 100))");
    let survivor = parse("POINT ZM(12 96 80 100)");
    let dead = "((0 96 750 900,2 96 750 900,2 96.375 750 900,-2 96.375 750 900,-2 96 750 900,0 96 750 900),(-1 96.125 850 900,1 96.125 850 900,0 96.25 850 900,-1 96.125 850 900))";
    let dead_reversed = "((0 96 750 900,-2 96 750 900,-2 96.375 750 900,2 96.375 750 900,2 96 750 900,0 96 750 900),(-1 96.125 850 900,0 96.25 850 900,1 96.125 850 900,-1 96.125 850 900))";
    let live = "((10 94 80 100,14 94 80 100,14 98 80 100,10 98 80 100,10 94 80 100))";
    for (members, swap) in [
        (format!("{dead},{live}"), false),
        (format!("{live},{dead_reversed}"), true),
    ] {
        let area = parse(&format!("MULTIPOLYGON ZM({members})"));
        let pair = |other: Shape| {
            if swap {
                vec![other, area.clone()]
            } else {
                vec![area.clone(), other]
            }
        };
        assert_eq!(
            run(pair(selector.clone()), OverlayOp::Intersection),
            survivor
        );
        let mut inputs = pair(line.clone());
        inputs.push(point.clone());
        let union = run(inputs, OverlayOp::Union);
        let Shape::GeometryCollection(parts) = &union else {
            panic!("only the line and the intact area should survive")
        };
        assert_eq!(parts.iter().count(), 2);
        assert!(
            parts
                .iter()
                .any(|part| matches!(part,Shape::Polygon(polygon) if polygon.rings().len()==1))
        );
        assert!(
            parts
                .iter()
                .any(|part| matches!(part,Shape::LineString(path) if path.points().count()==3))
        );
        assert_eq!(
            run(vec![union, parse("POINT(0 96)")], OverlayOp::Intersection),
            parse("POINT ZM(0 96 60 100)")
        );
    }
}

#[test]
fn chart_grid_repairs_optional_shared_chord_without_erasing_area() {
    let frame = crate::geographic::GeographicFrame::crs84();
    let model = crate::crs::metric_model(Some("OGC:CRS84")).unwrap();
    let metric = crate::crs::GeodesicMetric::from_model(&model).unwrap();
    let access = || Ok(&metric);
    let context =
        SourceArcContext::new(crate::geometry::TopologyDomain::Chart(frame), Some(&access));
    let polygon = "POLYGON((-0.25 0.25,3.75 4.25,-0.25 4.25,-0.25 0.25))";
    let line = "LINESTRING(1.25 0.75,5.25 4.75)";
    let reversal = "LINESTRING(5.25 4.75,1.25 0.75)";
    for pair in [[polygon, line], [reversal, polygon]] {
        let input = rows(pair.into_iter().map(parse).collect(), &[]);
        let run = |op| {
            let mut work = GridWork::new("Chart polygon boundary recourse", 200_000);
            ready(
                GeographicGrid {
                    size: (1.0, 1.0),
                    origin: (0.0, 0.0),
                    context: &context,
                    work: &mut work,
                }
                .aggregate(&input, op)
                .unwrap(),
            )
        };
        let Shape::MultiPoint(contacts) = run(OverlayOp::Intersection) else {
            panic!("the two compulsory point contacts must not become a shared run");
        };
        let mut sites = contacts
            .iter()
            .map(|point| (point.x, point.y))
            .collect::<Vec<_>>();
        sites.sort_unstable_by(|a, b| a.0.total_cmp(&b.0));
        assert_eq!(sites, [(1.0, 1.0), (4.0, 4.0)]);
        let Shape::GeometryCollection(union) = run(OverlayOp::Union) else {
            panic!("union must retain both polygon and exterior line support");
        };
        assert_eq!(
            union
                .iter()
                .filter(|part| matches!(part, Shape::Polygon(_)))
                .count(),
            1
        );
        assert!(
            union
                .iter()
                .any(|part| matches!(part, Shape::LineString(_)))
        );
    }
}

#[test]
fn chart_grid_aggregate_recovers_avoidable_partial_sharing() {
    let domain =
        crate::geometry::TopologyDomain::Chart(crate::geographic::GeographicFrame::crs84());
    let model = crate::crs::metric_model(Some("OGC:CRS84")).unwrap();
    let metric = crate::crs::GeodesicMetric::from_model(&model).unwrap();
    let access = || Ok(&metric);
    let context = SourceArcContext::new(domain, Some(&access));
    // The two long originals are disjoint. Their mandatory marks at
    // (1,1) and (4,4) are shared, but the intervening chord is optional.
    // The third line either joins the lower-x end or lies detached
    // outside the resulting cycle.
    let pair = rows(
        [
            "LINESTRING Z(-0.25 0.25 0,3.75 4.25 40)",
            "LINESTRING Z(1.25 0.75 30,5.25 4.75 70)",
        ]
        .into_iter()
        .map(parse)
        .collect(),
        &[],
    );
    let mut work = GridWork::new("Chart partial sharing pair", 100_000);
    let mut grid = GeographicGrid {
        size: (1.0, 1.0),
        origin: (0.0, 0.0),
        context: &context,
        work: &mut work,
    };
    let Shape::MultiPoint(common) = ready(grid.aggregate(&pair, OverlayOp::Intersection).unwrap())
    else {
        panic!("the two compulsory contacts, not a shared run, are selected");
    };
    let mut actual = common.iter().map(|p| (p.x, p.y)).collect::<Vec<_>>();
    actual.sort_unstable_by(|a, b| a.0.total_cmp(&b.0));
    assert_eq!(actual, [(1.0, 1.0), (4.0, 4.0)]);

    let mut forward_fields: Option<[f64; 2]> = None;
    for words in [
        [
            "LINESTRING Z(-0.25 0.25 0,3.75 4.25 40)",
            "LINESTRING Z(1.25 0.75 30,5.25 4.75 70)",
            "LINESTRING Z(-2.25 0.25 90,-0.25 0.25 0)",
        ],
        [
            "LINESTRING Z(-0.25 0.25 0,-2.25 0.25 90)",
            "LINESTRING Z(5.25 4.75 70,1.25 0.75 30)",
            "LINESTRING Z(3.75 4.25 40,-0.25 0.25 0)",
        ],
        [
            "LINESTRING Z(-0.25 0.25 0,3.75 4.25 40)",
            "LINESTRING Z(1.25 0.75 30,5.25 4.75 70)",
            "LINESTRING Z(8.25 -2 90,8.25 2 100)",
        ],
    ] {
        let input = rows(words.into_iter().map(parse).collect(), &[]);
        let mut work = GridWork::new("Chart partial sharing recourse", 100_000);
        let mut grid = GeographicGrid {
            size: (1.0, 1.0),
            origin: (0.0, 0.0),
            context: &context,
            work: &mut work,
        };
        let points = match ready(grid.aggregate(&input, OverlayOp::Union).unwrap()) {
            Shape::LineString(line) => line.points().collect::<Vec<_>>(),
            Shape::MultiLineString(lines) => lines.iter().flat_map(|line| line.points()).collect(),
            Shape::Point(_)
            | Shape::MultiPoint(_)
            | Shape::Polygon(_)
            | Shape::MultiPolygon(_)
            | Shape::GeometryCollection(_)
            | Shape::Empty(..) => panic!("a route cycle does not fill a face"),
            Shape::Extended(_) => unreachable!("test fixtures hold simple features only"),
        };
        assert!(points.iter().any(|p| p.y > p.x && p.x > 0.0));
        assert!(points.iter().any(|p| p.y < p.x && p.x > 0.0));
        let mut fields = [0.0; 2];
        for (i, (x, authored, t)) in [(1.0, 30.0, 0.25), (4.0, 40.0, 0.75)]
            .into_iter()
            .enumerate()
        {
            let mut hits = points
                .iter()
                .filter(|p| (p.x, p.y) == (x, x))
                .map(|p| p.z().unwrap());
            let z = hits
                .next()
                .expect("compulsory contact in selected linework");
            fields[i] = z;
            assert!(hits.all(|other| other == z));
            // Independently derived inverse midpoints at t=1/4 and
            // t=3/4. Through these latitudes the original Chart speed
            // varies by less than 2%; affine t is not arclength.
            let base = if i == 0 { 0.0 } else { 30.0 };
            let fraction = (2.0 * z - authored - base) / 40.0;
            assert!(fraction >= t / 1.02 && fraction <= t * 1.02, "{x}: Z={z}");
        }
        if let Some(forward) = forward_fields {
            for (first, reversed) in forward.into_iter().zip(fields) {
                assert!((first - reversed).abs() < 1e-11);
            }
        } else {
            forward_fields = Some(fields);
        }
        assert!(ready(grid.aggregate(&input, OverlayOp::Intersection).unwrap()).is_empty());
    }
}

#[test]
fn chart_grid_recovers_distinct_routes_between_two_compulsory_pins() {
    let domain =
        crate::geometry::TopologyDomain::Chart(crate::geographic::GeographicFrame::crs84());
    let model = crate::crs::metric_model(Some("OGC:CRS84")).unwrap();
    let metric = crate::crs::GeodesicMetric::from_model(&model).unwrap();
    let access = || Ok(&metric);
    let context = SourceArcContext::new(domain, Some(&access));
    for operands in [
        [
            "LINESTRING Z(-0.25 0.25 0,2.75 3.25 30)",
            "LINESTRING Z(0.25 -0.25 100,3.25 2.75 130)",
        ],
        [
            "LINESTRING Z(3.25 2.75 130,0.25 -0.25 100)",
            "LINESTRING Z(2.75 3.25 30,-0.25 0.25 0)",
        ],
    ] {
        let input = rows(operands.into_iter().map(parse).collect(), &[]);
        let mut work = GridWork::new("Chart optional separation", 100_000);
        let mut grid = GeographicGrid {
            size: (1.0, 1.0),
            origin: (0.0, 0.0),
            context: &context,
            work: &mut work,
        };
        let Shape::MultiPoint(common) =
            ready(grid.aggregate(&input, OverlayOp::Intersection).unwrap())
        else {
            panic!("compulsory endpoints are the only shared support");
        };
        let mut common = common
            .iter()
            .map(|p| (p.x, p.y, p.z().unwrap()))
            .collect::<Vec<_>>();
        common.sort_unstable_by(|a, b| a.0.total_cmp(&b.0));
        assert_eq!(common, [(0.0, 0.0, 50.0), (3.0, 3.0, 80.0)]);
        let union = ready(grid.aggregate(&input, OverlayOp::Union).unwrap());
        let see = |p: crate::geometry::Point| {
            assert_eq!((p.x.fract(), p.y.fract()), (0.0, 0.0));
            let z = p.z().unwrap();
            if (p.x, p.y) == (0.0, 0.0) {
                assert_eq!(z, 50.0);
                return;
            }
            if (p.x, p.y) == (3.0, 3.0) {
                assert_eq!(z, 80.0);
                return;
            }
            let (sx, sy, z0) = if z < 50.0 {
                (-0.25, 0.25, 0.0)
            } else {
                (0.25, -0.25, 100.0)
            };
            // Independent source-cell inequalities on the two affine
            // originals. Across these latitudes the ratio of maximum
            // to minimum WGS84 chart speed is less than 1.03.
            let lo = ((p.x - 0.5 - sx) / 3.0)
                .max((p.y - 0.5 - sy) / 3.0)
                .max(0.0);
            let hi = ((p.x + 0.5 - sx) / 3.0)
                .min((p.y + 0.5 - sy) / 3.0)
                .min(1.0);
            let fraction = (z - z0) / 30.0;
            assert!(
                lo < hi
                    && fraction > 0.0
                    && fraction < 1.0
                    && fraction >= lo / 1.03
                    && fraction <= hi * 1.03
            );
        };
        // Compare cycle support, not the emitted chain decomposition or
        // exact optional vertices. A retraced line is not a cycle.
        let mut neighbors = std::collections::BTreeMap::<_, Vec<_>>::new();
        let mut add_line = |points: CoordIter<'_>| {
            let mut previous = None;
            for p in points {
                see(p);
                let site = (p.x as i32, p.y as i32);
                if let Some(prior) = previous.replace(site) {
                    assert_ne!(prior, site);
                    let adjacent = neighbors.entry(prior).or_default();
                    assert!(!adjacent.contains(&site));
                    adjacent.push(site);
                    neighbors.entry(site).or_default().push(prior);
                }
            }
        };
        match union {
            Shape::LineString(line) => add_line(line.points()),
            Shape::MultiLineString(lines) => {
                for line in lines.iter() {
                    add_line(line.points());
                }
            },
            Shape::Point(_)
            | Shape::MultiPoint(_)
            | Shape::Polygon(_)
            | Shape::MultiPolygon(_)
            | Shape::GeometryCollection(_)
            | Shape::Empty(..) => panic!("two line routes cannot fill the enclosed face"),
            Shape::Extended(_) => unreachable!("test fixtures hold simple features only"),
        }
        assert!(neighbors.contains_key(&(3, 3)));
        assert!(neighbors.values().all(|adjacent| adjacent.len() == 2));
        let mut pending = vec![(0, 0)];
        let mut visited = std::collections::BTreeSet::new();
        while let Some(site) = pending.pop() {
            if visited.insert(site) {
                pending.extend(&neighbors[&site]);
            }
        }
        assert_eq!(visited.len(), neighbors.len());
    }
}

#[test]
fn chart_grid_routes_distinct_and_coalesced_marks_in_one_word() {
    let domain =
        crate::geometry::TopologyDomain::Chart(crate::geographic::GeographicFrame::crs84());
    let model = crate::crs::metric_model(Some("OGC:CRS84")).unwrap();
    let metric = crate::crs::GeodesicMetric::from_model(&model).unwrap();
    let access = || Ok(&metric);
    let context = SourceArcContext::new(domain, Some(&access));
    let authored = "POINT Z(2 0 100)";
    let coalesced = "POINT Z(2.25 0.125 60)";
    let second = "POINT Z(4 -0.125 100)";
    for operands in [
        ["LINESTRING Z(0 0 0,6 0 60)", authored, coalesced, second],
        [coalesced, second, "LINESTRING Z(6 0 60,0 0 0)", authored],
    ] {
        let input = rows(operands.into_iter().map(parse).collect(), &[]);
        let mut work = GridWork::new("Chart marked word", 100_000);
        let mut grid = GeographicGrid {
            size: (1.0, 1.0),
            origin: (0.0, 0.0),
            context: &context,
            work: &mut work,
        };
        let Shape::LineString(line) = ready(grid.aggregate(&input, OverlayOp::Union).unwrap())
        else {
            panic!("shared marks belong to one original line");
        };
        let mut coordinates = line
            .points()
            .map(|p| (p.x, p.y, p.z().unwrap()))
            .collect::<Vec<_>>();
        coordinates.sort_unstable_by(|a, b| a.0.total_cmp(&b.0));
        let expected = [(0.0, 0.0), (2.0, 60.0), (4.0, 70.0), (6.0, 60.0)];
        assert_eq!(coordinates.len(), expected.len());
        for ((x, y, z), (want_x, want_z)) in coordinates.into_iter().zip(expected) {
            assert_eq!([x, y], [want_x, 0.0]);
            assert!((z - want_z).abs() < 1e-11);
        }
        assert!(ready(grid.aggregate(&input, OverlayOp::Intersection).unwrap()).is_empty());
    }
}

#[test]
fn chart_grid_overlap_selects_both_original_intervals() {
    let domain =
        crate::geometry::TopologyDomain::Chart(crate::geographic::GeographicFrame::crs84());
    let model = crate::crs::metric_model(Some("OGC:CRS84")).unwrap();
    let metric = crate::crs::GeodesicMetric::from_model(&model).unwrap();
    let access = || Ok(&metric);
    let context = SourceArcContext::new(domain, Some(&access));
    for pair in [
        ["LINESTRING Z(0 0 0,4 0 40)", "LINESTRING Z(6 0 120,2 0 80)"],
        ["LINESTRING Z(2 0 80,6 0 120)", "LINESTRING Z(4 0 40,0 0 0)"],
        [
            "LINESTRING Z(0 -0.125 0,4 -0.125 40)",
            "LINESTRING Z(6 0.125 120,2 0.125 80)",
        ],
        [
            "LINESTRING Z(2 0.125 80,6 0.125 120)",
            "LINESTRING Z(4 -0.125 40,0 -0.125 0)",
        ],
    ] {
        let input = rows(pair.into_iter().map(parse).collect(), &[]);
        let mut work = GridWork::new("Chart shared interval", 100_000);
        let mut grid = GeographicGrid {
            size: (1.0, 1.0),
            origin: (0.0, 0.0),
            context: &context,
            work: &mut work,
        };
        let Shape::LineString(line) =
            ready(grid.aggregate(&input, OverlayOp::Intersection).unwrap())
        else {
            panic!("the required partial overlap must select one line");
        };
        let mut points = line
            .points()
            .map(|p| (p.x, p.y, p.z().unwrap()))
            .collect::<Vec<_>>();
        points.sort_unstable_by(|a, b| a.0.total_cmp(&b.0));
        assert_eq!(points.len(), 2);
        for ((x, y, z), (want_x, want_z)) in points.into_iter().zip([(2.0, 50.0), (4.0, 70.0)]) {
            assert_eq!([x, y], [want_x, 0.0]);
            assert!((z - want_z).abs() < 1e-11);
        }
    }
}

#[test]
fn chart_grid_pair_distinguishes_join_disjoint_and_optional_coincidence() {
    let domain =
        crate::geometry::TopologyDomain::Chart(crate::geographic::GeographicFrame::crs84());
    let model = crate::crs::metric_model(Some("OGC:CRS84")).unwrap();
    let metric = crate::crs::GeodesicMetric::from_model(&model).unwrap();
    let access = || Ok(&metric);
    let context = SourceArcContext::new(domain, Some(&access));
    let base = parse("LINESTRING Z(0 0 0,4 0 40)");
    for (text, expected) in [
        ("LINESTRING Z(2 2 900,2 0 50)", Some(true)),
        ("LINESTRING Z(2 2 900,2 0.125 50)", Some(true)),
        ("LINESTRING Z(2 3 90,2 2 50)", Some(false)),
        ("LINESTRING Z(0 0.125 90,4 4.125 50)", None),
    ] {
        let base = if expected.is_none() {
            parse("LINESTRING Z(0 -0.125 0,4 3.875 40)")
        } else {
            base.clone()
        };
        let other = parse(text);
        for pair in [vec![base.clone(), other.clone()], vec![other, base]] {
            let input = rows(pair, &[]);
            let mut work = GridWork::new("Chart pair", 100_000);
            let mut grid = GeographicGrid {
                size: (1.0, 1.0),
                origin: (0.0, 0.0),
                context: &context,
                work: &mut work,
            };
            let result = grid.aggregate(&input, OverlayOp::Intersection).unwrap();
            match expected {
                Some(true) => {
                    let Shape::Point(p) = ready(result) else {
                        panic!("expected one certified T join");
                    };
                    assert_eq!([p.x, p.y], [2.0, 0.0]);
                    assert!((p.z().unwrap() - 35.0).abs() < 1e-11);
                },
                Some(false) => {
                    assert!(ready(result).is_empty());
                    assert!(matches!(
                        ready(grid.aggregate(&input, OverlayOp::Union).unwrap()),
                        Shape::MultiLineString(_)
                    ));
                },
                None => {
                    // These disjoint sources snap to the same endpoints,
                    // but each can leave the diagonal on its own side:
                    // (1, 0) on the lower source and (0, 1) on the upper.
                    let Shape::MultiPoint(points) = ready(result) else {
                        panic!("coincident direct chords do not force a shared run");
                    };
                    let mut contacts = points
                        .iter()
                        .map(|p| (p.x, p.y, p.z().unwrap()))
                        .collect::<Vec<_>>();
                    contacts.sort_unstable_by(|a, b| a.0.total_cmp(&b.0));
                    assert_eq!(contacts, [(0.0, 0.0, 45.0), (4.0, 4.0, 45.0)]);
                },
            }
        }
    }
}

#[test]
fn chart_grid_crossing_selects_both_original_clocks_at_a_shifted_tie() {
    let domain =
        crate::geometry::TopologyDomain::Chart(crate::geographic::GeographicFrame::crs84());
    let model = crate::crs::metric_model(Some("OGC:CRS84")).unwrap();
    let metric = crate::crs::GeodesicMetric::from_model(&model).unwrap();
    let access = || Ok(&metric);
    let context = SourceArcContext::new(domain, Some(&access));
    for pair in [
        [
            "LINESTRING Z(0 0 0,2 0 32)",
            "LINESTRING Z(0.375 -1 20,0.375 1 60)",
        ],
        [
            "LINESTRING Z(0.375 1 60,0.375 -1 20)",
            "LINESTRING Z(2 0 32,0 0 0)",
        ],
    ] {
        let input = rows(pair.into_iter().map(parse).collect(), &[]);
        let mut work = GridWork::new("Chart crossing", 100_000);
        let mut grid = GeographicGrid {
            size: (0.5, 0.5),
            origin: (0.125, 0.0),
            context: &context,
            work: &mut work,
        };
        let Shape::Point(point) = ready(grid.aggregate(&input, OverlayOp::Intersection).unwrap())
        else {
            panic!("expected one jointly routed crossing");
        };
        assert_eq!([point.x, point.y], [0.625, 0.0]);
        // The original equator contributes 6 and the original symmetric
        // meridian contributes 40, not the fields at the moved longitude.
        assert!((point.z().unwrap() - 23.0).abs() < 1e-11);
    }
}

#[test]
fn chart_grid_selects_original_line_and_point_on_one_account() {
    let domain =
        crate::geometry::TopologyDomain::Chart(crate::geographic::GeographicFrame::crs84());
    let model = crate::crs::metric_model(Some("OGC:CRS84")).unwrap();
    let metric = crate::crs::GeodesicMetric::from_model(&model).unwrap();
    let access = || Ok(&metric);
    let context = SourceArcContext::new(domain, Some(&access));
    for (line, mark, incident) in [
        (
            "LINESTRING Z(0.25 0 10,4.25 0 30)",
            "POINT Z(2.25 0 50)",
            true,
        ),
        (
            "LINESTRING Z(4.25 0 30,0.25 0 10)",
            "POINT Z(2.25 3 50)",
            false,
        ),
    ] {
        let line = parse(line);
        let mark = parse(mark);
        for operands in [vec![line.clone(), mark.clone()], vec![mark, line]] {
            let line_first = matches!(&operands[0], Shape::LineString(_));
            let inputs = rows(operands, &[]);
            let run = |limit, op| {
                let mut work = GridWork::new("Chart grid intersection", limit);
                GeographicGrid {
                    size: (1.0, 1.0),
                    origin: (0.0, 0.0),
                    context: &context,
                    work: &mut work,
                }
                .aggregate(&inputs, op)
            };
            assert!(matches!(
                run(8, OverlayOp::Intersection).unwrap_err().kind(),
                crate::error::ErrorKind::Geometry(
                    crate::geometry::GeometryErrorKind::GeographicGridWorkLimit { .. }
                )
            ));
            let result = ready(run(100_000, OverlayOp::Intersection).unwrap());
            let union = ready(run(100_000, OverlayOp::Union).unwrap());
            let difference = ready(run(100_000, OverlayOp::Difference).unwrap());
            let xor = ready(run(100_000, OverlayOp::SymmetricDifference).unwrap());
            // Closed line cells remain closed after point subtraction.
            // A selected shared vertex keeps both eligible donor records.
            assert_eq!(xor, union);
            if line_first && incident {
                assert_eq!(difference, union);
            } else if line_first {
                assert!(matches!(difference, Shape::LineString(_)));
            } else if incident {
                assert!(difference.is_empty());
            } else {
                let Shape::Point(point) = difference else {
                    panic!("an isolated first point survives subtraction");
                };
                assert_eq!([point.x, point.y, point.z().unwrap()], [2.0, 3.0, 50.0]);
            }
            if incident {
                let Shape::Point(point) = result else {
                    panic!("expected selected original contact");
                };
                assert_eq!([point.x, point.y], [2.0, 0.0]);
                assert!((point.z().unwrap() - 35.0).abs() < 1e-11);
                let Shape::LineString(line) = union else {
                    panic!("the incident point belongs to the selected line");
                };
                let mut points = line
                    .points()
                    .map(|p| [p.x, p.y, p.z().unwrap()])
                    .collect::<Vec<_>>();
                points.sort_unstable_by(|a, b| a[0].total_cmp(&b[0]));
                assert_eq!(points.len(), 3);
                assert_eq!(points[0], [0.0, 0.0, 10.0]);
                assert_eq!(points[2], [4.0, 0.0, 30.0]);
                assert_eq!(points[1][..2], [2.0, 0.0]);
                assert!((points[1][2] - 35.0).abs() < 1e-11);
            } else {
                assert!(result.is_empty());
                assert!(matches!(union, Shape::GeometryCollection(_)));
            }
        }
    }
}
