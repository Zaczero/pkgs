use super::test_support::{
    assert_all_points_have_z, assert_topologically_equal, line, manual_left_fold, point, square,
    z_square,
};
use crate::geometry::overlay::{OverlayOp, Strictness, overlay_all};
use crate::geometry::{GeometryKind, MOrdinate, Point, Shape, XY, ZOrdinate};

#[rstest::rstest]
#[case::order_0_1_2([0, 1, 2])]
#[case::order_2_0_1([2, 0, 1])]
#[case::order_1_2_0([1, 2, 0])]
#[case::order_2_1_0([2, 1, 0])]
fn intersection_all_matches_left_fold_for_permutations(#[case] order: [usize; 3]) {
    let shapes = [
        square(0.0, 0.0, 4.0, 4.0),
        square(1.0, -1.0, 5.0, 3.0),
        square(2.0, 1.0, 6.0, 5.0),
    ];

    let inputs = order
        .iter()
        .map(|&index| &shapes[index])
        .collect::<Vec<_>>();
    let canonical = overlay_all(
        &inputs,
        crate::geometry::TopologyDomain::Cartesian,
        OverlayOp::Intersection,
        Strictness::Strict,
    )
    .unwrap();
    let folded = manual_left_fold(&inputs, OverlayOp::Intersection);
    assert_topologically_equal(&canonical, &folded);
}

#[test]
fn intersection_all_mixed_dimension_narrows_like_left_fold() {
    let area = square(0.0, 0.0, 4.0, 4.0);
    let crossing = line(&[(-1.0, 2.0), (5.0, 2.0)]);
    let marker = point(2.0, 2.0);
    let inputs = [&area, &crossing, &marker];
    let canonical = overlay_all(
        &inputs,
        crate::geometry::TopologyDomain::Cartesian,
        OverlayOp::Intersection,
        Strictness::Strict,
    )
    .unwrap();
    let folded = manual_left_fold(&inputs, OverlayOp::Intersection);
    assert!(matches!(canonical, Shape::Point(_)), "{canonical:?}");
    assert_topologically_equal(&canonical, &folded);
}

#[rstest::rstest]
#[case::strictness_lenient(Strictness::Lenient)]
#[case::strictness_strict(Strictness::Strict)]
fn intersection_all_singleton_is_faithful_and_keeps_ordinates(#[case] strictness: Strictness) {
    let input = Shape::geometry_collection(vec![
        Shape::Point(Point::new_axes(1.0, 2.0, ZOrdinate(Some(3.0)), MOrdinate(None)).unwrap()),
        Shape::Point(Point::new_axes(4.0, 5.0, ZOrdinate(None), MOrdinate(Some(6.0))).unwrap()),
    ])
    .expect("test collection is valid");
    // A single operand intersects to itself — faithful, so both policies
    // keep Z/M (force_2d is the way to flatten).

    let kept = overlay_all(
        &[&input],
        crate::geometry::TopologyDomain::Cartesian,
        OverlayOp::Intersection,
        strictness,
    )
    .unwrap();
    assert_eq!(kept, input);
    assert!(kept.has_z() && kept.has_m(), "{kept:?}");
}

#[test]
fn aggregate_point_components_keep_distinct_axes_and_report_measure_conflicts() {
    let xyz =
        Shape::Point(Point::new_axes(1.0, 2.0, ZOrdinate(Some(3.0)), MOrdinate(None)).unwrap());
    let xym =
        Shape::Point(Point::new_axes(4.0, 5.0, ZOrdinate(None), MOrdinate(Some(6.0))).unwrap());
    for strictness in [Strictness::Lenient, Strictness::Strict] {
        let result = overlay_all(
            &[&xyz, &xym],
            crate::geometry::TopologyDomain::Cartesian,
            OverlayOp::Union,
            strictness,
        )
        .unwrap();
        assert!(
            result.any_point(|p| p.xy() == XY::new(1.0, 2.0)
                && p.z() == Some(3.0)
                && p.m().is_none())
        );
        assert!(
            result.any_point(|p| p.xy() == XY::new(4.0, 5.0)
                && p.z().is_none()
                && p.m() == Some(6.0))
        );
    }

    let first = Shape::Point(
        Point::new_axes(0.0, 0.0, ZOrdinate(Some(7.0)), MOrdinate(Some(10.0))).unwrap(),
    );
    let second = Shape::Point(
        Point::new_axes(0.0, 0.0, ZOrdinate(Some(7.0)), MOrdinate(Some(100.0))).unwrap(),
    );
    let run = |strictness| {
        overlay_all(
            &[&first, &second],
            crate::geometry::TopologyDomain::Cartesian,
            OverlayOp::Union,
            strictness,
        )
    };
    let lenient = run(Strictness::Lenient).unwrap();
    assert!(lenient.any_point(|p| p.z() == Some(7.0) && p.m().is_none()));
    let error = run(Strictness::Strict).unwrap_err();
    assert!(matches!(
        error.kind(),
        crate::error::ErrorKind::Geometry(crate::geometry::GeometryErrorKind::OrdinateDropped(_))
    ));
}

#[test]
fn intersection_keeps_fields_on_separate_line_components() {
    let lines = crate::io::parse_wkt(
        "GEOMETRYCOLLECTION (LINESTRING Z (0 0 3, 2 0 5), LINESTRING M (0 2 6, 2 2 8))",
    )
    .unwrap();
    let cover = crate::io::parse_wkt("POLYGON ((-5 -5, 5 -5, 0 10, -5 -5))").unwrap();
    for strictness in [Strictness::Lenient, Strictness::Strict] {
        let result = overlay_all(
            &[&lines, &cover],
            crate::geometry::TopologyDomain::Cartesian,
            OverlayOp::Intersection,
            strictness,
        )
        .unwrap();
        assert!(
            result.any_point(|p| p.x == 0.0 && p.y == 0.0 && p.z() == Some(3.0) && p.m().is_none())
        );
        assert!(
            result.any_point(|p| p.xy() == XY::new(2.0, 2.0)
                && p.z().is_none()
                && p.m() == Some(8.0))
        );
    }
}

#[test]
fn crossing_component_drops_conflicting_measure_without_losing_z() {
    let first = crate::io::parse_wkt("LINESTRING ZM (-1 0 7 10, 1 0 7 10)").unwrap();
    let second = crate::io::parse_wkt("LINESTRING ZM (0 -1 7 100, 0 1 7 100)").unwrap();
    let run = |strictness| {
        overlay_all(
            &[&first, &second],
            crate::geometry::TopologyDomain::Cartesian,
            OverlayOp::Intersection,
            strictness,
        )
    };
    let point = run(Strictness::Lenient).unwrap();
    assert!(point.any_point(|point| point.x == 0.0
        && point.y == 0.0
        && point.z() == Some(7.0)
        && point.m().is_none()));
    assert!(matches!(
        run(Strictness::Strict).unwrap_err().kind(),
        crate::error::ErrorKind::Geometry(crate::geometry::GeometryErrorKind::OrdinateDropped(_))
    ));
}

#[test]
fn touching_polygon_does_not_request_its_fields_on_another_component() {
    let xy = crate::io::parse_wkt("POLYGON ((0 0, 2 0, 2 2, 0 2, 0 0))").unwrap();
    let xyz = crate::io::parse_wkt("POLYGON Z ((2 2 9, 4 2 9, 4 4 9, 2 4 9, 2 2 9))").unwrap();
    let result = overlay_all(
        &[&xy, &xyz],
        crate::geometry::TopologyDomain::Cartesian,
        OverlayOp::Union,
        Strictness::Strict,
    )
    .unwrap();
    assert!(result.any_point(|p| p.x == 0.0 && p.y == 0.0 && p.z().is_none()));
    assert!(result.any_point(|p| p.xy() == XY::new(4.0, 4.0) && p.z() == Some(9.0)));
}

#[test]
fn removed_touching_member_does_not_request_fields_on_survivor() {
    let xy = crate::io::parse_wkt("POLYGON ((0 0, 2 0, 2 2, 0 2, 0 0))").unwrap();
    let xyz = crate::io::parse_wkt("POLYGON Z ((2 2 9, 4 2 9, 4 4 9, 2 4 9, 2 2 9))").unwrap();
    let left = Shape::geometry_collection(vec![xy.clone(), xyz]).unwrap();
    let cut = crate::io::parse_wkt("POLYGON ((2 2, 5 2, 5 5, 2 5, 2 2))").unwrap();
    let result = overlay_all(
        &[&left, &cut],
        crate::geometry::TopologyDomain::Cartesian,
        OverlayOp::Difference,
        Strictness::Strict,
    )
    .unwrap();
    assert!(result.equals(&xy).unwrap());
    assert!(!result.has_z(), "{result:?}");
}

#[test]
fn cancelled_polygon_spur_donates_without_requiring_line_z() {
    let polygon = crate::io::parse_wkt(
        "POLYGON Z ((0 0 7, 4 0 7, 4 2 7, 6 2 7, 4 2 7, 4 4 7, 0 4 7, 0 0 7))",
    )
    .unwrap();
    let line = crate::io::parse_wkt("LINESTRING (4 2, 8 2)").unwrap();
    let result = overlay_all(
        &[&polygon, &line],
        crate::geometry::TopologyDomain::Cartesian,
        OverlayOp::Union,
        Strictness::Strict,
    )
    .unwrap();
    assert!(result.any_point(|p| p.xy() == XY::new(8.0, 2.0) && p.z().is_none()));
    assert!(result.any_point(|p| p.x == 0.0 && p.y == 0.0 && p.z() == Some(7.0)));
}

#[test]
fn intersection_all_carries_z_once_from_original_inputs() {
    let first = z_square(0.0, 0.0, 4.0, 4.0, 10.0);
    let second = z_square(1.0, -1.0, 5.0, 3.0, 10.0);
    let third = z_square(2.0, 1.0, 6.0, 5.0, 10.0);
    let result = overlay_all(
        &[&first, &second, &third],
        crate::geometry::TopologyDomain::Cartesian,
        OverlayOp::Intersection,
        Strictness::Lenient,
    )
    .unwrap();
    assert!(result.has_z(), "{result:?}");
    assert_all_points_have_z(&result);
}

#[test]
fn intersection_all_unresolved_survivor_degrades_under_auto_raises_under_strict() {
    let source = z_square(0.0, 0.0, 10.0, 10.0, 10.0);
    let interior = square(2.0, 2.0, 4.0, 4.0);
    // 'auto' (strict=false): an interior survivor vertex cannot source Z, so
    // the result degrades to 2D rather than raising.
    let auto = overlay_all(
        &[&source, &interior],
        crate::geometry::TopologyDomain::Cartesian,
        OverlayOp::Intersection,
        Strictness::Lenient,
    )
    .unwrap();
    assert_topologically_equal(&auto, &interior);
    assert!(!auto.has_z() && !auto.has_m(), "{auto:?}");
    // 'error' (strict=true) raises on the unsourceable survivor.
    let error = overlay_all(
        &[&source, &interior],
        crate::geometry::TopologyDomain::Cartesian,
        OverlayOp::Intersection,
        Strictness::Strict,
    );
    assert!(error.is_err(), "{error:?}");
}

#[rstest::rstest]
#[case::order_2_1_0([2, 1, 0])]
#[case::order_1_0_2([1, 0, 2])]
#[case::order_0_2_1([0, 2, 1])]
fn symmetric_difference_all_permutation_invariant_for_polygons(#[case] order: [usize; 3]) {
    let shapes = [
        square(0.0, 0.0, 3.0, 3.0),
        square(1.0, 1.0, 4.0, 4.0),
        square(2.0, -1.0, 5.0, 2.0),
    ];
    let baseline = overlay_all(
        &[&shapes[0], &shapes[1], &shapes[2]],
        crate::geometry::TopologyDomain::Cartesian,
        OverlayOp::SymmetricDifference,
        Strictness::Strict,
    )
    .unwrap();

    let inputs = order
        .iter()
        .map(|&index| &shapes[index])
        .collect::<Vec<_>>();
    let canonical = overlay_all(
        &inputs,
        crate::geometry::TopologyDomain::Cartesian,
        OverlayOp::SymmetricDifference,
        Strictness::Strict,
    )
    .unwrap();
    let folded = manual_left_fold(&inputs, OverlayOp::SymmetricDifference);
    assert_topologically_equal(&canonical, &baseline);
    assert_topologically_equal(&canonical, &folded);
}

#[test]
fn symmetric_difference_all_mixed_polygon_duplicates_leave_contained_line() {
    let polygon = square(0.0, 0.0, 4.0, 4.0);
    let contained_line = line(&[(1.0, 1.0), (3.0, 3.0)]);
    let result = overlay_all(
        &[&polygon, &polygon, &contained_line],
        crate::geometry::TopologyDomain::Cartesian,
        OverlayOp::SymmetricDifference,
        Strictness::Strict,
    )
    .unwrap();
    assert_eq!(result, contained_line);
}

#[test]
fn symmetric_difference_all_mixed_collection_sees_non_empty_component_dimensions() {
    let polygon = square(0.0, 0.0, 4.0, 4.0);
    let contained_line = line(&[(1.0, 1.0), (3.0, 3.0)]);
    let collection =
        Shape::geometry_collection(vec![contained_line.clone(), Shape::empty_polygon()])
            .expect("test collection is valid");
    let result = overlay_all(
        &[&polygon, &polygon, &collection],
        crate::geometry::TopologyDomain::Cartesian,
        OverlayOp::SymmetricDifference,
        Strictness::Strict,
    )
    .unwrap();
    assert_eq!(result, contained_line);
}

#[test]
fn mixed_symmetric_difference_keeps_line_support_outside_selected_area() {
    let left = crate::io::parse_wkt(
        "GEOMETRYCOLLECTION(LINESTRING(1 1,3 1),POLYGON((0 0,4 0,4 4,0 4,0 0)))",
    )
    .unwrap();
    let right = crate::io::parse_wkt("POLYGON((2 -1,6 -1,6 5,2 5,2 -1))").unwrap();
    let result = left
        .symmetric_difference(&right, Strictness::Strict)
        .unwrap();
    let expected = crate::io::parse_wkt(
        "MULTIPOLYGON (((0 0, 2 0, 2 4, 0 4, 0 0)), ((2 -1, 6 -1, 6 5, 2 5, 2 4, 4 4, 4 0, 2 0, 2 -1)))",
    )
    .unwrap();
    assert_topologically_equal(&result, &expected);
}

#[test]
fn symmetric_difference_all_mixed_line_duplicates_leave_point() {
    let line = line(&[(-1.0, 0.0), (1.0, 0.0)]);
    let point_on_line = point(0.0, 0.0);
    let result = overlay_all(
        &[&line, &line, &point_on_line],
        crate::geometry::TopologyDomain::Cartesian,
        OverlayOp::SymmetricDifference,
        Strictness::Strict,
    )
    .unwrap();
    assert_eq!(result, point_on_line);
}

#[test]
fn symmetric_difference_all_same_dimension_polygons_match_left_fold() {
    let shapes = [
        square(0.0, 0.0, 2.0, 2.0),
        square(0.0, 0.0, 2.0, 2.0),
        square(3.0, 3.0, 5.0, 5.0),
        square(3.0, 3.0, 5.0, 5.0),
    ];
    let inputs = [&shapes[0], &shapes[1], &shapes[2], &shapes[3]];
    let result = overlay_all(
        &inputs,
        crate::geometry::TopologyDomain::Cartesian,
        OverlayOp::SymmetricDifference,
        Strictness::Strict,
    )
    .unwrap();
    let folded = manual_left_fold(&inputs, OverlayOp::SymmetricDifference);
    assert_topologically_equal(&result, &folded);
    assert!(
        matches!(result, Shape::Empty(GeometryKind::Polygon, _)),
        "{result:?}"
    );
}

#[test]
fn symmetric_difference_all_same_dimension_collections_are_canonical() {
    let duplicate =
        Shape::geometry_collection(vec![square(0.0, 0.0, 2.0, 2.0), Shape::empty_polygon()])
            .expect("test collection is valid");
    let survivor =
        Shape::geometry_collection(vec![square(3.0, 3.0, 5.0, 5.0), Shape::empty_polygon()])
            .expect("test collection is valid");
    let result = overlay_all(
        &[&duplicate, &duplicate, &survivor],
        crate::geometry::TopologyDomain::Cartesian,
        OverlayOp::SymmetricDifference,
        Strictness::Strict,
    )
    .unwrap();
    assert_topologically_equal(&result, &survivor);
}

#[test]
fn symmetric_difference_all_duplicate_polygons_cancel_to_polygon_empty() {
    let polygon = square(0.0, 0.0, 2.0, 2.0);
    let result = overlay_all(
        &[&polygon, &polygon],
        crate::geometry::TopologyDomain::Cartesian,
        OverlayOp::SymmetricDifference,
        Strictness::Strict,
    )
    .unwrap();
    assert!(
        matches!(result, Shape::Empty(GeometryKind::Polygon, _)),
        "{result:?}"
    );
}

#[test]
fn symmetric_difference_all_duplicate_pair_cancels_before_survivor() {
    let duplicate = square(0.0, 0.0, 2.0, 2.0);
    let survivor = square(1.0, 1.0, 3.0, 3.0);
    let result = overlay_all(
        &[&duplicate, &duplicate, &survivor],
        crate::geometry::TopologyDomain::Cartesian,
        OverlayOp::SymmetricDifference,
        Strictness::Strict,
    )
    .unwrap();
    assert_topologically_equal(&result, &survivor);
}

#[test]
fn symmetric_difference_all_disjoint_inputs_match_union() {
    let shapes = [square(0.0, 0.0, 1.0, 1.0), square(3.0, 3.0, 4.0, 4.0)];
    let canonical = overlay_all(
        &[&shapes[0], &shapes[1]],
        crate::geometry::TopologyDomain::Cartesian,
        OverlayOp::SymmetricDifference,
        Strictness::Strict,
    )
    .unwrap();
    let union = Shape::union_all(&shapes, Strictness::Strict).unwrap();
    assert_topologically_equal(&canonical, &union);
}
