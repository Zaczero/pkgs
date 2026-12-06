//! Model-preserving H3 coverage, complete unions, and output budgets.

use h3o::{LatLng, Resolution};

use super::{
    H3CoverError, H3CoverPlan, H3CoveredCell, H3TraversalRule, h3_cover_planar_shape,
    h3_cover_shape,
};
use crate::geographic::GeographicFrame;
use crate::geometry::types::{SurfaceRing, SurfaceSide};
use crate::geometry::{
    CoordSeq, Loc, NativeChartSource, PlanarImageSource, Point, Polygon, Ring, Shape,
};
use crate::py::cells::GridCoverError;

fn ring(west: f64, south: f64, east: f64, north: f64) -> Ring {
    Ring::try_from_closed(
        CoordSeq::try_from_points(&[
            Point::new_raw_xy(west, south),
            Point::new_raw_xy(east, south),
            Point::new_raw_xy(east, north),
            Point::new_raw_xy(west, north),
            Point::new_raw_xy(west, south),
        ])
        .unwrap(),
    )
    .unwrap()
}

fn rectangle(west: f64, south: f64, east: f64, north: f64) -> Shape {
    Shape::Polygon(Polygon::new(ring(west, south, east, north), Vec::new()))
}

#[test]
fn planar_literal_long_edges_and_short_chart_edges_keep_distinct_support() {
    let shape = rectangle(-170.0, -10.0, 170.0, 10.0);
    let planar = PlanarImageSource::build(&shape, GeographicFrame::crs84()).unwrap();
    let chart = NativeChartSource::build(&shape, GeographicFrame::crs84()).unwrap();
    assert_eq!(
        planar
            .query()
            .unwrap()
            .area_location(Point::new_raw_xy(0.0, 0.0))
            .unwrap(),
        Loc::Interior
    );
    assert_eq!(
        chart
            .query()
            .unwrap()
            .area_location(Point::new_raw_xy(0.0, 0.0))
            .unwrap(),
        Loc::Exterior
    );
}

#[test]
fn chart_alias_edges_do_not_replace_explicit_waypoint_laps() {
    let alias = crate::io::parse_wkt("LINESTRING(0 0,360 0)").unwrap();
    let lap = crate::io::parse_wkt("LINESTRING(0 0,120 0,240 0,0 0)").unwrap();
    let plan = H3CoverPlan::new(Resolution::One);
    let far = LatLng::new(0.0, 100.0).unwrap().to_cell(Resolution::One);
    let chart_alias = h3_cover_shape(&alias, &plan, H3TraversalRule::Overlap, None).unwrap();
    assert!(!chart_alias.iter().any(|entry| entry.cell == far));
    let chart_lap = h3_cover_shape(&lap, &plan, H3TraversalRule::Overlap, None).unwrap();
    assert!(chart_lap.iter().any(|entry| entry.cell == far));
    let literal = h3_cover_planar_shape(&alias, &plan, H3TraversalRule::Overlap, None).unwrap();
    assert!(literal.iter().any(|entry| entry.cell == far));
}

#[test]
fn full_support_covers_all_h3_roots_and_obeys_the_output_budget() {
    let full = Shape::Polygon(Polygon::full());
    let plan = H3CoverPlan::new(Resolution::Zero);
    for cover in [h3_cover_planar_shape, h3_cover_shape] {
        for rule in [H3TraversalRule::Within, H3TraversalRule::Overlap] {
            let cells = cover(&full, &plan, rule, Some(122)).unwrap();
            assert_eq!(cells.len(), 122);
            assert!(cells.iter().all(|cell| cell.interior));
            assert!(matches!(
                cover(&full, &plan, rule, Some(121)),
                Err(H3CoverError::Budget(_))
            ));
        }
    }
}

#[test]
fn chart_closed_cell_rules_keep_the_large_selected_complement() {
    let excluded = LatLng::new(0.0, 0.0).unwrap().to_cell(Resolution::Zero);
    let center = LatLng::from(excluded);
    let (x, y) = (center.lng(), center.lat());
    let small = Ring::try_from_closed(
        CoordSeq::try_from_points(&[
            Point::new_raw_xy(x - 0.1, y - 0.1),
            Point::new_raw_xy(x - 0.1, y + 0.1),
            Point::new_raw_xy(x + 0.1, y + 0.1),
            Point::new_raw_xy(x + 0.1, y - 0.1),
            Point::new_raw_xy(x - 0.1, y - 0.1),
        ])
        .unwrap(),
    )
    .unwrap();
    let shape = Shape::Polygon(Polygon::surface(
        SurfaceRing::new(small, SurfaceSide::Left),
        Vec::new(),
    ));
    let plan = H3CoverPlan::new(Resolution::Zero);
    let within = h3_cover_shape(&shape, &plan, H3TraversalRule::Within, None).unwrap();
    assert_eq!(within.len(), 121);
    assert!(!within.iter().any(|entry| entry.cell == excluded));
    assert!(within.iter().all(|entry| entry.interior));
    assert_eq!(
        h3_cover_shape(&shape, &plan, H3TraversalRule::Overlap, None)
            .unwrap()
            .len(),
        122
    );
}

#[test]
fn chart_within_composes_overlapping_seam_patches_in_one_selection() {
    let shape = crate::io::parse_wkt(
        "GEOMETRYCOLLECTION(\
         POLYGON((170 -10,-170 -10,-170 10,170 10,170 -10)),\
         POLYGON((-175 -10,-165 -10,-165 10,-175 10,-175 -10)))",
    )
    .unwrap();
    let resolution = Resolution::Two;
    let cell = LatLng::new(0.0, -168.0).unwrap().to_cell(resolution);
    let covered = h3_cover_shape(
        &shape,
        &H3CoverPlan::new(resolution),
        H3TraversalRule::Within,
        None,
    )
    .unwrap();
    assert!(covered.iter().any(|entry| entry.cell == cell));
}

#[rstest::rstest]
#[case::resolution_two(Resolution::Two)]
#[case::resolution_eight(Resolution::Eight)]
fn within_discards_non_areal_support_before_traversal(#[case] resolution: Resolution) {
    let line = crate::io::parse_wkt("LINESTRING(-90 0,90 0)").unwrap();
    for cover in [h3_cover_planar_shape, h3_cover_shape] {
        assert!(
            cover(
                &line,
                &H3CoverPlan::new(resolution),
                H3TraversalRule::Within,
                Some(1)
            )
            .unwrap()
            .is_empty()
        );
    }
}

#[test]
fn within_ignores_residual_lines_beside_selected_area() {
    let line = crate::io::parse_wkt("LINESTRING(-90 0,90 0)").unwrap();
    let area = rectangle(-1.0, -1.0, 1.0, 1.0);
    let mixed = Shape::geometry_collection(vec![area.clone(), line]).unwrap();
    let plan = H3CoverPlan::new(Resolution::Three);
    for cover in [h3_cover_planar_shape, h3_cover_shape] {
        let area_only = cover(&area, &plan, H3TraversalRule::Within, None).unwrap();
        assert!(!area_only.is_empty());
        assert_eq!(
            cover(&mixed, &plan, H3TraversalRule::Within, None).unwrap(),
            area_only
        );
    }
}

#[test]
fn complete_union_emits_duplicate_components_once_before_budgeting() {
    let shape = rectangle(-3.0, -3.0, 3.0, 3.0);
    let duplicate =
        Shape::geometry_collection(vec![shape.clone(), shape.clone(), shape.clone()]).unwrap();
    let plan = H3CoverPlan::new(Resolution::One);
    for cover in [h3_cover_planar_shape, h3_cover_shape] {
        let single = cover(&shape, &plan, H3TraversalRule::Overlap, None).unwrap();
        assert!(!single.is_empty());
        let duplicated = cover(
            &duplicate,
            &plan,
            H3TraversalRule::Overlap,
            Some(single.len()),
        )
        .unwrap();
        assert_eq!(duplicated, single);
        assert!(
            duplicated
                .array_windows::<2>()
                .all(|[a, b]| a.cell < b.cell)
        );
        assert!(matches!(
            cover(
                &duplicate,
                &plan,
                H3TraversalRule::Overlap,
                Some(single.len().wrapping_sub(1))
            ),
            Err(H3CoverError::Budget(_)),
        ));
    }
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot execute CPython FFI")]
fn native_resource_errors_preserve_their_python_exception_kind() {
    let error = H3CoverError::Native(crate::error::ResourceError::Entropy.into());
    let grid_error: GridCoverError = error.into();
    let GridCoverError::Native(native) = &grid_error else {
        panic!("expected a native H3 error");
    };
    assert!(matches!(
        native.kind(),
        crate::error::ErrorKind::Resource(crate::error::ResourceError::Entropy)
    ));
    crate::test_support::initialize_python();
    pyo3::Python::attach(|py| {
        let error: pyo3::PyErr = grid_error.into();
        assert!(error.is_instance_of::<pyo3::exceptions::PyOSError>(py));
    });
}

/// Same H3 cell query over one of the supported source-curve models.
type ShapeCover = fn(
    &Shape,
    &H3CoverPlan,
    H3TraversalRule,
    Option<usize>,
) -> Result<Vec<H3CoveredCell>, H3CoverError>;

#[rstest::rstest]
#[case::planar(h3_cover_planar_shape)]
#[case::chart(h3_cover_shape)]
fn disjoint_collection_cover_is_the_union_of_its_component_covers(#[case] cover: ShapeCover) {
    let a = rectangle(-3.0, -3.0, 3.0, 3.0);
    let b = rectangle(90.0, 0.0, 95.0, 3.0);
    let combined = Shape::geometry_collection(vec![a.clone(), b.clone()]).unwrap();
    let plan = H3CoverPlan::new(Resolution::One);
    let mut expected = cover(&a, &plan, H3TraversalRule::Overlap, None)
        .unwrap()
        .into_iter()
        .map(|entry| entry.cell)
        .collect::<Vec<_>>();
    expected.extend(
        cover(&b, &plan, H3TraversalRule::Overlap, None)
            .unwrap()
            .into_iter()
            .map(|entry| entry.cell),
    );
    expected.sort_unstable();
    expected.dedup();
    let actual = cover(&combined, &plan, H3TraversalRule::Overlap, None).unwrap();
    assert_eq!(
        actual
            .into_iter()
            .map(|entry| entry.cell)
            .collect::<Vec<_>>(),
        expected
    );
}

#[test]
fn distant_point_collection_cover_is_the_union_of_its_component_covers() {
    let area = rectangle(-3.0, -3.0, 3.0, 3.0);
    let point = Shape::Point(Point::new_raw_xy(90.0, 0.0));
    let combined = Shape::geometry_collection(vec![area.clone(), point.clone()]).unwrap();
    let plan = H3CoverPlan::new(Resolution::One);
    let cells = |shape: &Shape| {
        h3_cover_planar_shape(shape, &plan, H3TraversalRule::Overlap, None)
            .unwrap()
            .into_iter()
            .map(|entry| entry.cell)
            .collect::<Vec<_>>()
    };
    let mut expected = cells(&area);
    expected.extend(cells(&point));
    expected.sort_unstable();
    expected.dedup();
    let actual = cells(&combined);
    assert_eq!(actual, expected);
    for (latitude, longitude) in [(0.0, 0.0), (0.0, 90.0)] {
        let cell = LatLng::new(latitude, longitude)
            .unwrap()
            .to_cell(Resolution::One);
        assert!(actual.contains(&cell));
    }
}

#[test]
fn chart_distant_point_collection_preserves_component_union() {
    let area = rectangle(-3.0, -3.0, 3.0, 3.0);
    let point = Shape::Point(Point::new_raw_xy(90.0, 0.0));
    let combined = Shape::geometry_collection(vec![area.clone(), point.clone()]).unwrap();
    let plan = H3CoverPlan::new(Resolution::One);
    let cells = |shape: &Shape| {
        h3_cover_shape(shape, &plan, H3TraversalRule::Overlap, None)
            .unwrap()
            .into_iter()
            .map(|entry| entry.cell)
            .collect::<Vec<_>>()
    };
    let mut expected = cells(&area);
    expected.extend(cells(&point));
    expected.sort_unstable();
    expected.dedup();
    let actual = cells(&combined);
    assert_eq!(actual, expected);
    for (latitude, longitude) in [(0.0, 0.0), (0.0, 90.0)] {
        assert!(
            actual.contains(
                &LatLng::new(latitude, longitude)
                    .unwrap()
                    .to_cell(Resolution::One)
            )
        );
    }
}

#[test]
fn an_off_center_selected_hole_vetoes_planar_within() {
    let cell = LatLng::new(0.0, 0.0).unwrap().to_cell(Resolution::Zero);
    let center = LatLng::from(cell);
    let hole_x = center.lng() + 0.3;
    let hole_y = center.lat() + 0.3;
    let shape = Shape::Polygon(Polygon::new(ring(-180.0, -90.0, 180.0, 90.0), vec![ring(
        hole_x - 0.01,
        hole_y - 0.01,
        hole_x + 0.01,
        hole_y + 0.01,
    )]));
    let source = PlanarImageSource::build(&shape, GeographicFrame::crs84()).unwrap();
    assert_eq!(
        source
            .query()
            .unwrap()
            .area_location(Point::new_raw_xy(center.lng(), center.lat()))
            .unwrap(),
        Loc::Interior
    );
    let within = h3_cover_planar_shape(
        &shape,
        &H3CoverPlan::new(Resolution::Zero),
        H3TraversalRule::Within,
        None,
    )
    .unwrap();
    assert!(!within.iter().any(|entry| entry.cell == cell));
}

#[test]
fn another_selected_literal_sheet_fills_a_hole_before_planar_within() {
    let cell = LatLng::new(0.0, 0.0).unwrap().to_cell(Resolution::One);
    let center = LatLng::from(cell);
    let shape = Shape::Polygon(Polygon::new(
        ring(
            center.lng() - 10.0,
            center.lat() - 10.0,
            center.lng() + 370.0,
            center.lat() + 10.0,
        ),
        vec![ring(
            center.lng() - 1.0,
            center.lat() - 1.0,
            center.lng() + 1.0,
            center.lat() + 1.0,
        )],
    ));
    let covered = h3_cover_planar_shape(
        &shape,
        &H3CoverPlan::new(Resolution::One),
        H3TraversalRule::Within,
        None,
    )
    .unwrap();
    assert!(covered.iter().any(|entry| entry.cell == cell));
}

#[test]
fn accepted_outward_pole_points_use_the_single_physical_owner() {
    let shape = Shape::Point(Point::new_raw_xy(17.0, 90.0_f64.next_up()));
    let resolution = Resolution::Two;
    let owner = LatLng::new(90.0, 0.0).unwrap().to_cell(resolution);
    for cover in [h3_cover_planar_shape, h3_cover_shape] {
        let covered = cover(
            &shape,
            &H3CoverPlan::new(resolution),
            H3TraversalRule::Overlap,
            None,
        )
        .unwrap();
        assert_eq!(covered.len(), 1);
        assert_eq!(covered[0].cell, owner);
    }
}

#[rstest::rstest]
#[case::north(85.0, 87.0, 1.0)]
#[case::south(-85.0, -87.0, -1.0)]
fn explicit_chart_waypoint_caps_keep_the_polar_owner(
    #[case] boundary_latitude: f64,
    #[case] latitude: f64,
    #[case] direction: f64,
) {
    let points = [0.0, direction * 120.0, direction * 240.0, 0.0]
        .map(|longitude| Point::new_raw_xy(longitude, boundary_latitude));
    let shape = Shape::Polygon(Polygon::surface(
        SurfaceRing::new(
            Ring::try_from_closed(CoordSeq::try_from_points(&points).unwrap()).unwrap(),
            SurfaceSide::Left,
        ),
        Vec::new(),
    ));
    let resolution = Resolution::One;
    let owner = LatLng::new(latitude, 0.0).unwrap().to_cell(resolution);
    let covered = h3_cover_shape(
        &shape,
        &H3CoverPlan::new(resolution),
        H3TraversalRule::Overlap,
        None,
    )
    .unwrap();
    assert!(covered.iter().any(|entry| entry.cell == owner));
}
