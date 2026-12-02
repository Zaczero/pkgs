//! Independent sampled controls for retained curve upper bounds.
use geographiclib_rs::{Geodesic, InverseGeodesic as _};

use super::*;
use crate::crs::{EllipsoidMetric, PointEdgeScratch};
use crate::geographic::GeographicFrame;
use crate::geometry::{ChartPointDistanceSample, SourceCurveDifferential};
fn target_evaluation(
    source: Point,
    target: Point,
    differential: SourceCurveDifferential,
    metric: &(impl GeodesicMetric + ChartMetric<PointEdgeScratch = PointEdgeScratch>),
) -> TargetEvaluation {
    let ChartPointDistanceSample {
        distance,
        derivative,
    } = metric
        .chart_point_distance_sample(source, target, differential.speed, differential.azimuth)
        .expect("endpoint distance and derivative");
    let lower_bound = metric
        .point_distance_lower_bound(source, target)
        .expect("endpoint distance lower bound");
    TargetEvaluation {
        distance,
        lower_bound: lower_bound.min(distance),
        derivative,
    }
}

fn chart_source(parameter: f64) -> Point {
    Point::new_raw_xy(10.0 * parameter, 0.0)
}

#[test]
fn polar_target_rotation_bounds_parallel_distance_variation() {
    let geodesic = Geodesic::wgs84();
    let frame = GeographicFrame::crs84();
    let metric = EllipsoidMetric::for_geodesic_at_frame(&geodesic, 0, frame);
    let target = Point::new_raw_xy(10.0, 89.99);
    for [first, last] in [
        [Point::new_raw_xy(0.0, 85.0), Point::new_raw_xy(179.0, 85.0)],
        [Point::new_raw_xy(179.0, 85.0), Point::new_raw_xy(0.0, 85.0)],
    ] {
        let edge = metric.chart_edge(first, last).unwrap();
        let variation = metric
            .chart_parallel_target_variation_upper(&edge, [0.0, 1.0], target)
            .expect("a parallel admits axis rotation");
        assert!(variation > 0.0);
        assert!(variation < metric.chart_edge_differential_bounds(&edge).speed * 0.01);
        let first_distance: f64 = geodesic.inverse(first.y, first.x, target.y, target.x);
        for parameter in [0.0, 0.125, 0.25, 0.5, 0.75, 1.0] {
            let point = edge.chart_position(parameter).unwrap();
            let distance: f64 = geodesic.inverse(point.y, point.x, target.y, target.x);
            assert!((distance - first_distance).abs() <= variation);
        }
        let upper = fixed_site_interval_upper(&edge, [0.0, 1.0], target, &metric).unwrap();
        for parameter in [0.0, 0.125, 0.25, 0.5, 0.75, 1.0] {
            let point = edge.chart_position(parameter).unwrap();
            let distance: f64 = geodesic.inverse(point.y, point.x, target.y, target.x);
            assert!(distance <= upper);
        }
        let interval = [0.960_937_5, 0.968_75];
        let upper = fixed_site_interval_upper(&edge, interval, target, &metric).unwrap();
        let endpoint_max = interval
            .into_iter()
            .map(|parameter| {
                let point = edge.chart_position(parameter).unwrap();
                let distance: f64 = geodesic.inverse(point.y, point.x, target.y, target.x);
                distance
            })
            .fold(0.0_f64, f64::max);
        assert!(upper >= endpoint_max);
        assert!(upper - endpoint_max < 1.0, "{upper} vs {endpoint_max}");
    }
}

fn interval_upper(
    left: &TargetEvaluation,
    right: &TargetEvaluation,
    edge: &ChartEdge,
    metric: &(impl GeodesicMetric + ChartMetric<PointEdgeScratch = PointEdgeScratch>),
) -> f64 {
    let width = CertifiedInterval::exact(0.55)
        .sub(CertifiedInterval::exact(0.45))
        .upper();
    let bounds = metric.chart_edge_differential_bounds(edge);
    source_interval_upper(width, left, right, bounds, bounds.speed, metric)
}

fn moving_edge_upper(
    source: &ChartEdge,
    target: &ChartEdge,
    metric: &EllipsoidMetric<'_>,
    source_interval: [f64; 2],
    target_interval: [f64; 2],
) -> f64 {
    let source_points = [
        source.chart_position(source_interval[0]).unwrap(),
        source.chart_position(source_interval[1]).unwrap(),
    ];
    let target_points = [
        target.chart_position(target_interval[0]).unwrap(),
        target.chart_position(target_interval[1]).unwrap(),
    ];
    let endpoint_distances = [
        metric.segment_length(source_points[0], target_points[0]),
        metric.segment_length(source_points[1], target_points[1]),
    ];
    metric
        .chart_edge_moving_correspondence_upper(
            source,
            target,
            source_interval,
            target_interval,
            &source_points,
            &target_points,
            endpoint_distances,
        )
        .expect("the paired chart interval has a pole-free transport strip")
}

fn assert_moving_upper_contains_samples(
    geodesic: &Geodesic,
    frame: GeographicFrame,
    source_coordinates: &[Point; 2],
    target_coordinates: &[Point; 2],
    source_interval: [f64; 2],
    target_interval: [f64; 2],
    name: &str,
) -> (f64, f64) {
    let metric = EllipsoidMetric::for_geodesic_at_frame(geodesic, 0, frame);
    let source = metric
        .chart_edge(source_coordinates[0], source_coordinates[1])
        .unwrap();
    let target = metric
        .chart_edge(target_coordinates[0], target_coordinates[1])
        .unwrap();
    let upper = moving_edge_upper(&source, &target, &metric, source_interval, target_interval);
    let mut sampled_max = 0.0_f64;
    for fraction in [0.0, 0.125, 0.25, 0.375, 0.5, 0.625, 0.75, 0.875, 1.0] {
        let source_parameter =
            source_interval[0] + (source_interval[1] - source_interval[0]) * fraction;
        let target_parameter =
            target_interval[0] + (target_interval[1] - target_interval[0]) * fraction;
        let source_point = frame
            .to_geodesic_point(source.chart_position(source_parameter).unwrap())
            .unwrap();
        let target_point = frame
            .to_geodesic_point(target.chart_position(target_parameter).unwrap())
            .unwrap();
        let distance: f64 = geodesic.inverse(
            source_point.y,
            source_point.x,
            target_point.y,
            target_point.x,
        );
        sampled_max = sampled_max.max(distance);
        assert!(
            upper >= distance,
            "{name}: t={fraction}, moving upper {upper} < paired distance {distance}"
        );
    }
    (upper, sampled_max)
}

fn hessian_distance_region(
    left: &TargetEvaluation,
    right: &TargetEvaluation,
    speed: f64,
    metric: &impl GeodesicMetric,
) -> (f64, f64) {
    let width = CertifiedInterval::exact(0.55).sub(CertifiedInterval::exact(0.45));
    let source_span = CertifiedInterval::exact(speed).mul(width);
    let allowance = metric
        .geodesic_numerical_policy()
        .evaluation_allowance(4.0)
        .next_up();
    let lower = CertifiedInterval::exact(left.lower_bound)
        .add(CertifiedInterval::exact(right.lower_bound))
        .sub(source_span)
        .div(CertifiedInterval::exact(2.0))
        .lower()
        .max(0.0);
    let lower = CertifiedInterval::exact(lower)
        .sub(CertifiedInterval::exact(allowance))
        .lower()
        .max(0.0);
    let upper = CertifiedInterval::exact(left.distance.max(right.distance))
        .add(source_span)
        .add(CertifiedInterval::exact(allowance))
        .upper();
    (lower, upper)
}

#[test]
fn singleton_target_taylor_upper_contains_attained_interior_distances() {
    let geodesic = Geodesic::wgs84();
    let frame = GeographicFrame::crs84();
    let metric = EllipsoidMetric::for_geodesic_at_frame(&geodesic, 0, frame);
    let edge = metric
        .chart_edge(Point::new_raw_xy(0.0, 0.0), Point::new_raw_xy(10.0, 0.0))
        .unwrap();
    let target = Point::new_raw_xy(5.0, 1.0);
    let left_source = chart_source(0.45);
    let right_source = chart_source(0.55);
    let left = target_evaluation(
        left_source,
        target,
        metric.chart_edge_differential(&edge, 0.45),
        &metric,
    );
    let right = target_evaluation(
        right_source,
        target,
        metric.chart_edge_differential(&edge, 0.55),
        &metric,
    );
    let bounds = metric.chart_edge_differential_bounds(&edge);
    let upper = source_interval_upper(
        CertifiedInterval::exact(0.55)
            .sub(CertifiedInterval::exact(0.45))
            .upper(),
        &left,
        &right,
        bounds,
        bounds.speed,
        &metric,
    );
    let (distance_lower, distance_upper) =
        hessian_distance_region(&left, &right, bounds.speed, &metric);
    assert!(
        metric
            .geodesic_distance_hessian_upper_bound(distance_lower, distance_upper)
            .is_finite()
    );
    for parameter in [0.46, 0.5, 0.54] {
        let source = chart_source(parameter);
        let attained: f64 = geodesic.inverse(source.y, source.x, target.y, target.x);
        assert!(
            upper >= attained,
            "source t={parameter}: interval upper {upper} is below attained {attained}"
        );
    }
}

#[rstest::rstest]
#[case::parameter_0_46(0.46)]
#[case::parameter_0_5(0.5)]
#[case::parameter_0_54(0.54)]
fn hausdorff_upper_contains_intervals_where_nearest_target_changes(#[case] parameter: f64) {
    let geodesic = Geodesic::wgs84();
    let frame = GeographicFrame::crs84();
    let metric = EllipsoidMetric::for_geodesic_at_frame(&geodesic, 0, frame);
    let edge = metric
        .chart_edge(Point::new_raw_xy(0.0, 0.0), Point::new_raw_xy(10.0, 0.0))
        .unwrap();
    let left_target = Point::new_raw_xy(0.0, 0.5);
    let right_target = Point::new_raw_xy(10.0, 0.5);
    let left_source = chart_source(0.45);
    let right_source = chart_source(0.55);
    let left = target_evaluation(
        left_source,
        left_target,
        metric.chart_edge_differential(&edge, 0.45),
        &metric,
    );
    let right = target_evaluation(
        right_source,
        right_target,
        metric.chart_edge_differential(&edge, 0.55),
        &metric,
    );
    let upper = interval_upper(&left, &right, &edge, &metric);

    let source = chart_source(parameter);
    let left_distance: f64 = geodesic.inverse(source.y, source.x, left_target.y, left_target.x);
    let right_distance: f64 = geodesic.inverse(source.y, source.x, right_target.y, right_target.x);
    let attained = left_distance.min(right_distance);
    assert!(
        upper >= attained,
        "source t={parameter}: interval upper {upper} is below target-set distance {attained}"
    );
}

#[test]
fn moving_correspondence_uses_complete_polar_coordinate_path() {
    let geodesic = Geodesic::wgs84();
    let frame = GeographicFrame::crs84();
    let source = [
        Point::new_raw_xy(170.0, 89.9),
        Point::new_raw_xy(190.0, 89.91),
    ];
    let target = [
        Point::new_raw_xy(170.000_001, 89.900_01),
        Point::new_raw_xy(190.000_001, 89.910_01),
    ];
    for (left, right) in [(&source, &target), (&target, &source)] {
        let (upper, sampled_max) = assert_moving_upper_contains_samples(
            &geodesic,
            frame,
            left,
            right,
            [0.0, 1.0],
            [0.0, 1.0],
            "near-pole retained correspondence",
        );
        assert!(upper < 1.12, "whole-interval path bound was {upper}");
        assert!(upper >= sampled_max);
    }
}

#[test]
fn moving_correspondence_bounds_cover_offsets_and_metric_deformation() {
    let wgs84 = Geodesic::wgs84();
    let frame = GeographicFrame::crs84();
    let source = [Point::new_raw_xy(10.0, 60.0), Point::new_raw_xy(12.5, 60.0)];
    for (name, target_longitudes) in [
        ("exact parallel", [10.0, 12.5]),
        ("one-ULP parallel", [10.0_f64.next_up(), 12.5_f64.next_up()]),
        ("1e-9 parallel", [10.0 + 1.0e-9, 12.5 + 1.0e-9]),
        ("1e-6 parallel", [10.0 + 1.0e-6, 12.5 + 1.0e-6]),
    ] {
        let target = [
            Point::new_raw_xy(target_longitudes[0], 60.01),
            Point::new_raw_xy(target_longitudes[1], 60.01),
        ];
        let (upper, sampled_max) = assert_moving_upper_contains_samples(
            &wgs84,
            frame,
            &source,
            &target,
            [0.0, 1.0],
            [0.0, 1.0],
            name,
        );
        let endpoint_distances: [f64; 2] = [
            wgs84.inverse(60.0, 10.0, 60.01, target_longitudes[0]),
            wgs84.inverse(60.0, 12.5, 60.01, target_longitudes[1]),
        ];
        assert!(
            upper <= endpoint_distances[0].max(endpoint_distances[1]) + 0.001,
            "{name}: upper {upper} materially exceeds its endpoint witness"
        );
        assert!(sampled_max <= upper, "{name}");
    }

    let oblique_source = [
        Point::new_raw_xy(10.0, 60.0),
        Point::new_raw_xy(12.5, 60.05),
    ];
    let oblique_target = [
        Point::new_raw_xy(10.000_001, 60.01),
        Point::new_raw_xy(12.500_001, 60.06),
    ];
    assert_moving_upper_contains_samples(
        &wgs84,
        frame,
        &oblique_source,
        &oblique_target,
        [0.1, 0.9],
        [0.15, 0.85],
        "oblique partial correspondence",
    );

    let prolate = Geodesic::new(6_378_137.0, -0.02);
    assert_moving_upper_contains_samples(
        &prolate,
        frame,
        &oblique_source,
        &oblique_target,
        [0.0, 1.0],
        [0.0, 1.0],
        "prolate metric deformation",
    );

    let meridian_pair_source = [Point::new_raw_xy(10.0, 60.0), Point::new_raw_xy(10.0, 62.0)];
    let meridian_pair_target = [
        Point::new_raw_xy(10.0, 60.01),
        Point::new_raw_xy(10.0, 62.01),
    ];
    let (upper, sampled_max) = assert_moving_upper_contains_samples(
        &wgs84,
        frame,
        &meridian_pair_source,
        &meridian_pair_target,
        [0.0, 1.0],
        [0.0, 1.0],
        "WGS84 common-meridian motion",
    );
    let meridian_at_60: f64 = wgs84.inverse(60.0, 10.0, 60.01, 10.0);
    let meridian_at_62: f64 = wgs84.inverse(62.0, 10.0, 62.01, 10.0);
    assert!((meridian_at_60 - 1_114.123_724_286_158_6).abs() < 1.0e-6);
    assert!((meridian_at_62 - 1_114.456_553_643_796_5).abs() < 1.0e-6);
    assert!(sampled_max + 1.0e-6 >= meridian_at_62);
    assert!(upper + 1.0e-6 >= meridian_at_62);

    let meridian_source = [Point::new_raw_xy(10.0, -1.0), Point::new_raw_xy(10.0, 1.0)];
    let meridian_target = [
        Point::new_raw_xy(10.01, -1.0),
        Point::new_raw_xy(10.01, 1.0),
    ];
    let sphere = Geodesic::new(6_378_137.0, 0.0);
    let (upper, sampled_max) = assert_moving_upper_contains_samples(
        &sphere,
        frame,
        &meridian_source,
        &meridian_target,
        [0.0, 1.0],
        [0.0, 1.0],
        "spherical meridian deformation control",
    );
    let endpoint_distances: [f64; 2] = [
        sphere.inverse(-1.0, 10.0, -1.0, 10.01),
        sphere.inverse(1.0, 10.0, 1.0, 10.01),
    ];
    let endpoint_max = endpoint_distances[0].max(endpoint_distances[1]);
    let equatorial_distance = 6_378_137.0 * 0.01_f64.to_radians();
    assert!(endpoint_max < equatorial_distance);
    assert!(sampled_max + 1.0e-6 >= equatorial_distance);
    assert!(
        upper + 1.0e-6 >= equatorial_distance,
        "spherical meridian upper {upper} missed the equatorial maximum {equatorial_distance}"
    );
}
