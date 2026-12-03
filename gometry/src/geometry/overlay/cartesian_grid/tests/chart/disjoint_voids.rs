//! Active and inactive exclusions when the grid republishes a full background.

use super::*;
use crate::geometry::relate::Loc;

fn fixture() -> ChartGridFixture {
    ChartGridFixture::new("Chart common background and disjoint voids")
}

fn boundary(shape: &Shape) -> SurfaceRing {
    let Shape::Polygon(polygon) = shape else {
        panic!("prepared cutter")
    };
    SurfaceRing::new(polygon.shell().unwrap().clone(), SurfaceSide::Right)
}

#[test]
fn disjoint_cutters_publish_two_reusable_exclusions() {
    let grid = fixture();
    let full = Shape::Polygon(crate::geometry::Polygon::full());
    let cutter_a = parse("POLYGON((0.25 0.25,4.25 0.25,4.25 4.25,0.25 4.25,0.25 0.25))");
    let cutter_b = parse("POLYGON((8.25 0.25,12.25 0.25,12.25 4.25,8.25 4.25,8.25 0.25))");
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
        let locate = exact_area_locator(grid.frame(), shape);
        probes.each_ref().map(|probe| {
            let Shape::Point(p) = probe else {
                panic!("probe fixture")
            };
            locate(*p)
        })
    };
    assert_eq!(memberships(&oracle), expected);
    for cutters in [[&cutter_a, &cutter_b], [&cutter_b, &cutter_a]] {
        let remainder = grid.select(
            vec![full.clone(), cutters[0].clone(), cutters[1].clone()],
            OverlayOp::Difference,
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
            let hit = grid.select(
                vec![probe.clone(), remainder.clone()],
                OverlayOp::Intersection,
            );
            if side == Loc::Interior {
                assert_eq!(&hit, probe);
            } else {
                assert!(hit.is_empty());
            }
        }
    }
    assert!(matches!(
        grid.run(vec![full, cutter_a, cutter_b], OverlayOp::Difference, 40)
            .unwrap_err()
            .kind(),
        crate::error::ErrorKind::Geometry(
            crate::geometry::GeometryErrorKind::GeographicGridWorkLimit { .. }
        )
    ));
}

#[test]
fn collapsed_void_preserves_the_marker_and_other_void_fields() {
    let grid = fixture();
    let other_void = parse("POINT(10 2)");
    let between = parse("POINT(6 2)");
    let tiny = parse(
        "POLYGON ZM((0.125 0.125 900 700,0.375 0.125 901 701,0.375 0.375 902 702,0.125 0.375 903 703,0.125 0.125 900 700))",
    );
    let two = Shape::Polygon(crate::geometry::Polygon::surface(boundary(&tiny), vec![
        boundary(&parse(
            "POLYGON ZM((8.25 0.25 11 101,12.25 0.25 22 102,12.25 4.25 33 103,8.25 4.25 44 104,8.25 0.25 11 101))",
        )),
    ]));
    let i = OverlayOp::Intersection;
    let marker = parse("POINT ZM(0.25 0.25 123 321)");
    assert!(grid.strict_overlay(&[&two, &marker], i).is_empty());
    assert!(grid.strict_overlay(&[&two, &other_void], i).is_empty());
    assert_eq!(grid.strict_overlay(&[&two, &between], i), between);
    let surviving_background = Shape::Polygon(crate::geometry::Polygon::surface(
        boundary(&parse(
            "POLYGON ZM((8 0 11 101,12 0 22 102,12 4 33 103,8 4 44 104,8 0 11 101))",
        )),
        Vec::new(),
    ));
    let u = OverlayOp::Union;
    let d = OverlayOp::Difference;
    for area in [two.clone(), two.reverse().unwrap()] {
        let selected = grid.select(vec![area.clone(), marker.clone()], u);
        assert!(
            grid.strict_overlay(
                &[&selected, &surviving_background],
                OverlayOp::SymmetricDifference
            )
            .is_empty()
        );
        for (probe, expected) in [
            ("POINT(8 0)", "POINT ZM(8 0 11 101)"),
            ("POINT(12 4)", "POINT ZM(12 4 33 103)"),
        ] {
            assert_eq!(
                grid.strict_overlay(&[&selected, &parse(probe)], i),
                parse(expected)
            );
        }
        assert_eq!(
            grid.select(vec![marker.clone(), area.clone()], i),
            parse("POINT ZM(0 0 123 321)")
        );
        assert!(
            grid.select(vec![marker.clone(), area.clone()], d)
                .is_empty()
        );
        assert_eq!(grid.select(vec![other_void.clone(), area], d), other_void);
    }
}

#[test]
fn inactive_nested_void_preserves_active_rings_and_wire_fields() {
    let grid = fixture();
    let i = OverlayOp::Intersection;
    let u = OverlayOp::Union;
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
            grid.strict_overlay(&[&nested, &outer_only], OverlayOp::SymmetricDifference)
                .is_empty()
        );
        let drawn = Shape::Polygon(crate::geometry::Polygon::surface(
            boundary(&parse("POLYGON((0 0,4 0,4 4,0 4,0 0))")),
            keep_second
                .then(|| boundary(&parse("POLYGON((8 0,12 0,12 4,8 4,8 0))")))
                .into_iter()
                .collect(),
        ));
        let feasible = grid.select(vec![outer_only, wire.clone()], u);
        assert!(
            grid.strict_overlay(&[&feasible, &drawn], OverlayOp::SymmetricDifference)
                .is_empty()
        );
        for area in [nested.clone(), nested.reverse().unwrap()] {
            let selected = grid.select(vec![area.clone(), wire.clone()], u);
            assert!(
                grid.strict_overlay(&[&selected, &drawn], OverlayOp::SymmetricDifference)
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
            assert!(
                grid.strict_overlay(&[&selected, &parse("POINT(1 1)")], i)
                    .is_empty()
            );
            let hit = grid.select(vec![wire.clone(), area], i);
            assert_eq!(
                grid.strict_overlay(&[&hit, &parse("POINT(5 1)")], i),
                parse("POINT ZM(5 1 31 301)")
            );
            assert!(
                grid.strict_overlay(&[&hit, &drawn_wire], OverlayOp::SymmetricDifference)
                    .is_empty()
            );
        }
    }
}

#[test]
fn aligned_inactive_void_does_not_acquire_marker_fields() {
    let grid = fixture();
    let i = OverlayOp::Intersection;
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
        let selected = grid.select(vec![area, marker.clone()], OverlayOp::Union);
        assert!(
            grid.strict_overlay(&[&selected, &expected], OverlayOp::SymmetricDifference)
                .is_empty()
        );
        assert_eq!(
            grid.strict_overlay(&[&selected, &parse("POINT(0 0)")], i),
            parse("POINT ZM(0 0 21 101)")
        );
        assert!(
            grid.strict_overlay(&[&selected, &parse("POINT(1 1)")], i)
                .is_empty()
        );
    }
}
