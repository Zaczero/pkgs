use super::*;
use crate::geometry::ordinates::take_source_arc_activity;

#[test]
fn spherical_subdivision_follows_the_original_arc() {
    let source = CoordSeq::try_from_vecs(
        vec![0.0, 90.0],
        vec![30.0, 30.0],
        Some(vec![0.0, 20.0]),
        Some(vec![10.0, 30.0]),
    )
    .unwrap();
    let sphere = geographiclib_rs::Geodesic::new(7.0, 0.0);
    let mut budget = ExpansionBudget::new("segmentize", "fraction");
    let output = densify_points_budgeted_with_placement(
        &source,
        0.5,
        &SegmentPlacement::Spherical(&sphere, GeographicFrame::crs84(), None),
        &mut budget,
    )
    .unwrap();
    assert_eq!(output.len(), 3);
    let midpoint = output.nth_coord(1);
    approx::assert_abs_diff_eq!(midpoint.x, 45.0, epsilon = 1e-12);
    approx::assert_abs_diff_eq!(
        midpoint.y,
        (2.0_f64 / 3.0).sqrt().atan().to_degrees(),
        epsilon = 1e-12,
    );
    assert_eq!(midpoint.z(), Some(10.0));
    assert_eq!(midpoint.m(), Some(20.0));
}

#[test]
fn literal_geographic_subdivision_retains_full_longitude_travel() {
    let source = CoordSeq::try_from_vecs(
        vec![0.0, 720.0],
        vec![0.0, 0.0],
        None,
        Some(vec![0.0, 100.0]),
    )
    .unwrap();
    let sphere = geographiclib_rs::Geodesic::new(7.0, 0.0);
    let mut budget = ExpansionBudget::new("segmentize", "fraction");
    let output = densify_points_budgeted_with_placement(
        &source,
        0.5,
        &SegmentPlacement::Literal(&sphere, GeographicFrame::crs84()),
        &mut budget,
    )
    .unwrap();
    assert_eq!(output.len(), 3);
    let midpoint = output.nth_coord(1);
    assert_eq!(midpoint.x, 360.0);
    assert_eq!(midpoint.y, 0.0);
    assert_eq!(midpoint.m(), Some(50.0));
}

#[test]
fn literal_physical_subdivision_carries_affine_source_ordinates() {
    let source = CoordSeq::try_from_vecs(
        vec![0.0, 120.0],
        vec![0.0, 60.0],
        Some(vec![0.0, 100.0]),
        Some(vec![0.0, 100.0]),
    )
    .unwrap();
    let sphere = geographiclib_rs::Geodesic::new(7.0, 0.0);
    let mut budget = ExpansionBudget::new("segmentize", "fraction");
    let output = densify_points_budgeted_with_placement(
        &source,
        0.5,
        &SegmentPlacement::Literal(&sphere, GeographicFrame::crs84()),
        &mut budget,
    )
    .unwrap();
    let midpoint = output.nth_coord(1);
    let parameter = midpoint.x / 120.0;
    assert!(parameter < 0.49);
    approx::assert_abs_diff_eq!(midpoint.y, 60.0 * parameter, epsilon = 1e-12);
    approx::assert_abs_diff_eq!(midpoint.z().unwrap(), 100.0 * parameter, epsilon = 1e-11);
    approx::assert_abs_diff_eq!(midpoint.m().unwrap(), 100.0 * parameter, epsilon = 1e-11);
}

#[test]
fn ordinary_chart_stations_keep_common_root_carry_without_remeasurement() {
    let source = CoordSeq::try_from_vecs(
        vec![0.0, 120.0],
        vec![10.0, 60.0],
        Some(vec![7.0, 47.0]),
        Some(vec![101.0, 701.0]),
    )
    .unwrap();
    let geodesic = geographiclib_rs::Geodesic::new(6_378_137.0, 1.0 / 298.257_223_563);
    crate::crs::reset_quadrature_test_progress();
    let _ = take_source_arc_activity();
    let mut budget = ExpansionBudget::new("segmentize", "fraction");
    let output = densify_points_budgeted_with_placement(
        &source,
        0.25,
        &SegmentPlacement::Chart(&geodesic, GeographicFrame::crs84(), None),
        &mut budget,
    )
    .unwrap();
    let progress = crate::crs::quadrature_test_progress();
    let activity = take_source_arc_activity();
    assert_eq!(output.len(), 5);
    assert!(progress.station_measurements >= 3);
    assert_eq!(progress.fraction_measurements, 0);
    assert_eq!(activity.root_resolutions, 3);
    assert_eq!(output.nth_coord(0), source.nth_coord(0));
    assert_eq!(output.nth_coord(4), source.nth_coord(1));
    for (index, expected_z, expected_m) in [(1, 17.0, 251.0), (2, 27.0, 401.0), (3, 37.0, 551.0)] {
        let point = output.nth_coord(index);
        approx::assert_abs_diff_eq!(point.z().unwrap(), expected_z, epsilon = 1e-9);
        approx::assert_abs_diff_eq!(point.m().unwrap(), expected_m, epsilon = 1e-9);
    }
}

#[test]
fn chart_max_length_refines_long_edges_and_preserves_ordinates() {
    let line = CoordSeq::try_from_vecs(
        vec![0.0, 0.25, 0.25, 0.5],
        vec![0.0, 0.0, 1.0, 1.0],
        Some(vec![1.0, 2.0, 32.0, 33.0]),
        Some(vec![10.0, 20.0, 80.0, 90.0]),
    )
    .unwrap();
    let geodesic = geographiclib_rs::Geodesic::new(6_371_000.0, 0.0);
    // Forty kilometres splits the one-degree meridian into three pieces,
    // while both quarter-degree horizontal edges already fit the limit.
    let mut budget = ExpansionBudget::new("segmentize", "max_segment_length");
    budget.add(7).unwrap();
    let refined = segmentize_points_budgeted(
        &line,
        40_000.0,
        &SegmentPlacement::Chart(&geodesic, GeographicFrame::crs84(), None),
        &mut budget,
    )
    .unwrap();

    assert_eq!(refined.xs(), &[0.0, 0.25, 0.25, 0.25, 0.25, 0.5]);
    assert_eq!(refined.ys(), &[0.0, 0.0, 1.0 / 3.0, 2.0 / 3.0, 1.0, 1.0]);
    for (actual, expected) in refined
        .zs()
        .unwrap()
        .iter()
        .zip([1.0, 2.0, 12.0, 22.0, 32.0, 33.0])
    {
        assert!((*actual - expected).abs() <= 1.0e-12);
    }
    for (actual, expected) in refined
        .ms()
        .unwrap()
        .iter()
        .zip([10.0, 20.0, 40.0, 60.0, 80.0, 90.0])
    {
        assert!((*actual - expected).abs() <= 1.0e-12);
    }
    assert_eq!(
        refined.zs().unwrap().first().unwrap().to_bits(),
        1.0_f64.to_bits()
    );
    assert_eq!(
        refined.zs().unwrap().last().unwrap().to_bits(),
        33.0_f64.to_bits()
    );
    assert_eq!(budget.used(), 9);
}
#[test]
fn chart_stations_preserve_source_fields_in_reversed_grad_frames() {
    use crate::geographic::{AngularFactor, GeographicAxisOrientation};

    let grad = AngularFactor::try_new("grad", std::f64::consts::TAU / 400.0).unwrap();
    let frame = GeographicFrame::try_new_with_orientation(
        grad,
        grad,
        0.0,
        GeographicAxisOrientation::from_axis_directions(false, false),
    )
    .unwrap();
    let geodesic = geographiclib_rs::Geodesic::new(6_378_137.0, 1.0 / 300.0);
    let source = [
        Point::new_raw_axes(
            -10.0,
            -20.0,
            crate::geometry::ZOrdinate(Some(10.0)),
            crate::geometry::MOrdinate(Some(100.0)),
        ),
        Point::new_raw_axes(
            -60.0,
            -70.0,
            crate::geometry::ZOrdinate(Some(210.0)),
            crate::geometry::MOrdinate(Some(500.0)),
        ),
    ];
    for points in [source, [source[1], source[0]]] {
        let coordinates = CoordSeq::try_from_points(&points).unwrap();
        let mut budget = ExpansionBudget::new("segmentize", "fraction");
        let refined = densify_points_budgeted_with_placement(
            &coordinates,
            0.25,
            &SegmentPlacement::Chart(&geodesic, frame, None),
            &mut budget,
        )
        .unwrap();

        let edge = crate::crs::ChartEdge::new(
            Point::new_raw_xy(points[0].x, points[0].y),
            Point::new_raw_xy(points[1].x, points[1].y),
            frame,
        )
        .unwrap();
        let length = edge.length(&geodesic).unwrap();
        let first_equal_arclength_parameter = edge
            .locate_t(length / 4.0, length, &geodesic)
            .unwrap()
            .parameter();
        assert_ne!(first_equal_arclength_parameter, 0.25);
        let station = edge
            .chart_position(first_equal_arclength_parameter)
            .unwrap();
        let point = refined
            .iter()
            .find(|point| {
                (point.x - station.x).abs() < 1e-10 && (point.y - station.y).abs() < 1e-10
            })
            .expect("the first requested arclength station is emitted");
        let expected_z =
            points[0].z().unwrap() + 0.25 * (points[1].z().unwrap() - points[0].z().unwrap());
        let expected_m =
            points[0].m().unwrap() + 0.25 * (points[1].m().unwrap() - points[0].m().unwrap());
        approx::assert_abs_diff_eq!(point.z().unwrap(), expected_z, epsilon = 1e-9);
        approx::assert_abs_diff_eq!(point.m().unwrap(), expected_m, epsilon = 1e-9);
        assert_eq!(refined.nth_coord(0), points[0]);
        assert_eq!(refined.nth_coord(refined.len() - 1), points[1]);
    }
}
