//! Literal physical travel, source-frame binding and whole-operation reduction.

use super::*;
use crate::crs::frame::Frame;
use crate::crs::geodesic::normal_length::fraction_ratio;
use crate::crs::{literal_line_length_columns, literal_shape_length};
use crate::geographic::PlanarGeographicPath;
use crate::geometry::space::GeometryModel;
use crate::geometry::{ExactRational, LineSeq, storage};

#[test]
fn spherical_line_length_measures_the_normal_arc_instead_of_the_chart_parallel() {
    let frame = GeographicFrame::crs84();
    let metric = metric_with_semimajor_and_frame(7.0, 0.0, frame);
    let actual =
        crate::crs::normal_line_length_columns(&metric, &[0.0, 90.0], &[30.0, 30.0], frame)
            .unwrap();
    // The endpoint normal directions have dot product sin(30°)^2 = 1/4.
    let expected = 7.0 * 0.25_f64.acos();
    approx::assert_relative_eq!(
        actual,
        expected,
        epsilon = 0.0,
        max_relative = 16.0 * f64::EPSILON,
    );
}

#[test]
fn spherical_column_length_matches_conditioned_arcs_across_local_range() {
    let frame = GeographicFrame::crs84();
    let metric = metric_with_semimajor_and_frame(7.0, 0.0, frame);
    for latitude in [-75.0, -30.0, 0.0, 30.0, 75.0] {
        for delta in [0.01_f64, 0.079, 0.081] {
            let step = delta.to_degrees();
            let xs = [20.0, 20.0 + step, 20.0];
            let ys = [latitude, latitude + step, latitude];
            let arc = crate::geographic::NormalArc::from_admitted(frame, &[
                Point::new_raw_xy(20.0, latitude),
                Point::new_raw_xy(20.0 + step, latitude + step),
            ])
            .unwrap()
            .unwrap();
            let expected = ExactRational::from_dyadic(arc.angle().clone())
                .round()
                .unwrap()
                * 14.0;
            let length = crate::crs::normal_line_length_columns(&metric, &xs, &ys, frame).unwrap();
            approx::assert_relative_eq!(
                length,
                expected,
                epsilon = 0.0,
                max_relative = 16.0 * f64::EPSILON
            );
        }
    }
}

#[test]
fn spherical_zonal_columns_keep_accuracy_across_the_midlatitude_kernel_boundary() {
    let frame = GeographicFrame::crs84();
    let metric = metric_with_semimajor_and_frame(7.0, 0.0, frame);
    for latitude in [-1.001, (-1.0_f64).next_up(), -0.75, 0.0, 0.75, 1.0, 1.001] {
        let ys = [latitude.to_degrees(); 3];
        for longitude in [0.001_f64, 0.04, 0.08] {
            let xs = [0.0, longitude.to_degrees(), 0.0];
            let expected = 28.0 * (latitude.cos() * (longitude * 0.5).sin()).asin();
            let actual = crate::crs::normal_line_length_columns(&metric, &xs, &ys, frame).unwrap();
            approx::assert_relative_eq!(
                actual,
                expected,
                epsilon = 0.0,
                max_relative = 16.0 * f64::EPSILON
            );
        }
    }
}

#[test]
fn normal_arc_tangent_uses_the_selected_ellipsoid_metric() {
    let frame = GeographicFrame::crs84();
    let metric = metric();
    let source = [Point::new_raw_xy(0.0, 30.0), Point::new_raw_xy(90.0, 30.0)];
    let arc = crate::geographic::NormalArc::from_admitted(frame, &source)
        .unwrap()
        .unwrap();
    let tangent = metric.normal_arc_differential(&arc, 0.5).unwrap();
    let latitude = (2.0_f64 / 3.0).sqrt().atan();
    let eccentricity_squared = metric.geodesic.f * (2.0 - metric.geodesic.f);
    let prime_vertical =
        metric.geodesic.a / (1.0 - eccentricity_squared * latitude.sin().powi(2)).sqrt();
    let angular_extent = 2.0 * (3.0_f64 / 8.0).sqrt().asin();
    approx::assert_relative_eq!(
        tangent.speed,
        angular_extent * prime_vertical,
        max_relative = 64.0 * f64::EPSILON
    );
    approx::assert_relative_eq!(
        tangent.azimuth,
        std::f64::consts::FRAC_PI_2,
        max_relative = 64.0 * f64::EPSILON
    );

    let reversed = [source[1], source[0]];
    let reverse = crate::geographic::NormalArc::from_admitted(frame, &reversed)
        .unwrap()
        .unwrap();
    let tangent = metric.normal_arc_differential(&reverse, 0.5).unwrap();
    approx::assert_relative_eq!(
        tangent.speed,
        angular_extent * prime_vertical,
        max_relative = 64.0 * f64::EPSILON
    );
    approx::assert_relative_eq!(
        tangent.azimuth,
        -std::f64::consts::FRAC_PI_2,
        max_relative = 64.0 * f64::EPSILON
    );
}

#[test]
fn normal_arc_tangent_reaches_a_pole_without_a_longitude_singularity() {
    let frame = GeographicFrame::crs84();
    let geodesic = Geodesic::new(7.0, 0.0);
    let metric = crate::crs::EllipsoidMetric::for_geodesic_at_frame(&geodesic, 0, frame);
    let arc = crate::geographic::NormalArc::from_admitted(frame, &[
        Point::new_raw_xy(0.0, 0.0),
        Point::new_raw_xy(0.0, 90.0),
    ])
    .unwrap()
    .unwrap();
    let tangent = metric.normal_arc_differential(&arc, 1.0).unwrap();
    approx::assert_relative_eq!(
        tangent.speed,
        7.0 * std::f64::consts::FRAC_PI_2,
        max_relative = 64.0 * f64::EPSILON
    );
    assert!(tangent.azimuth.is_finite());
}

#[test]
fn chart_aliases_have_zero_extent_and_explicit_laps_retain_length() {
    let frame = GeographicFrame::crs84();
    let metric = metric_with_semimajor_and_frame(7.0, 0.0, frame);
    let alias = crate::crs::chart_line_length_columns(&metric, &[0.0, 360.0], &[0.0, 0.0]).unwrap();
    assert_eq!(alias, 0.0);
    let lap =
        crate::crs::chart_line_length_columns(&metric, &[0.0, 120.0, 240.0, 360.0], &[0.0; 4])
            .unwrap();
    approx::assert_relative_eq!(
        lap,
        7.0 * std::f64::consts::TAU,
        epsilon = 0.0,
        max_relative = 16.0 * f64::EPSILON,
    );
}

#[test]
fn spherical_polygon_length_measures_each_boundary_arc() {
    let frame = GeographicFrame::crs84();
    let metric = metric_with_semimajor_and_frame(7.0, 0.0, frame);
    let triangle = Shape::Polygon(polygon(&[(0.0, 0.0), (90.0, 0.0), (0.0, 90.0)], &[]));
    let actual = crate::crs::normal_shape_length(&metric, &triangle, frame).unwrap();
    // Three quarter great circles bound one spherical octant.
    approx::assert_relative_eq!(
        actual,
        7.0 * 3.0 * std::f64::consts::FRAC_PI_2,
        epsilon = 0.0,
        max_relative = 16.0 * f64::EPSILON,
    );
}

#[test]
fn chart_measure_station_retains_attributes_on_a_stationary_edge() {
    use crate::geometry::{CoordSeq, MOrdinate, ZOrdinate};

    let frame = GeographicFrame::crs84();
    let metric = metric_with_semimajor_and_frame(7.0, 0.0, frame);
    let points = [
        Point::new_axes(0.0, 0.0, ZOrdinate(Some(10.0)), MOrdinate(Some(0.0))).unwrap(),
        Point::new_axes(360.0, 0.0, ZOrdinate(Some(30.0)), MOrdinate(Some(10.0))).unwrap(),
    ];
    let line = Shape::LineString(LineSeq::from_proven(
        CoordSeq::try_from_points(&points).unwrap(),
    ));
    let Shape::Point(point) = line.line_interpolate_point_m_with(5.0, &metric).unwrap() else {
        panic!("measure station returns a point");
    };
    assert_eq!(point.x, 0.0);
    assert_eq!(point.y, 0.0);
    assert_eq!(point.z(), Some(20.0));
    assert_eq!(point.m(), Some(5.0));
}

#[test]
fn chart_measure_station_indexes_each_multipart_component() {
    use crate::geometry::{ChartParts, CoordSeq, MeasuredLineIndex, MultiLineString};

    let line = |xs, measures| {
        LineSeq::try_new(CoordSeq::try_from_vecs(xs, vec![0.0, 0.0], None, Some(measures)).unwrap())
            .unwrap()
    };
    let source = Shape::MultiLineString(
        MultiLineString::from_dense(vec![
            line(vec![0.0, 1.0], vec![0.0, 1.0]),
            line(vec![10.0, 11.0], vec![3.0, 4.0]),
        ])
        .unwrap(),
    );
    let metric = metric_with_semimajor_and_frame(7.0, 0.0, GeographicFrame::crs84());
    let index = MeasuredLineIndex::build(&source).unwrap();
    let parts = ChartParts::measured_route(index.parts(), &metric).unwrap();
    assert!(
        index
            .chart_interpolate(2.0, &parts, &metric)
            .unwrap()
            .is_none()
    );
    let point = index
        .chart_interpolate(3.5, &parts, &metric)
        .unwrap()
        .unwrap();
    approx::assert_abs_diff_eq!(point.x, 10.5, epsilon = 1e-12);
    assert_eq!(point.m(), Some(3.5));
}

#[test]
fn spherical_measure_station_follows_the_retained_arc() {
    use crate::geometry::{CoordSeq, MOrdinate, SphericalSegmentMetric, ZOrdinate};

    let frame = GeographicFrame::crs84();
    let metric = metric_with_semimajor_and_frame(7.0, 0.0, frame);
    let points = [
        Point::new_axes(0.0, 30.0, ZOrdinate(Some(10.0)), MOrdinate(Some(0.0))).unwrap(),
        Point::new_axes(90.0, 30.0, ZOrdinate(Some(30.0)), MOrdinate(Some(10.0))).unwrap(),
    ];
    let line = Shape::LineString(LineSeq::from_proven(
        CoordSeq::try_from_points(&points).unwrap(),
    ));
    let placement = SphericalSegmentMetric {
        metric: &metric,
        frame,
    };
    let Shape::Point(point) = line.line_interpolate_point_m_with(5.0, &placement).unwrap() else {
        panic!("measure station returns a point");
    };
    approx::assert_abs_diff_eq!(point.x, 45.0, epsilon = 1e-12);
    approx::assert_abs_diff_eq!(
        point.y,
        (2.0_f64 / 3.0).sqrt().atan().to_degrees(),
        epsilon = 1e-12,
    );
    assert_eq!(point.z(), Some(20.0));
    assert_eq!(point.m(), Some(5.0));
}

#[test]
fn literal_measure_station_preserves_longitude_sheets() {
    use crate::geometry::{CoordSeq, LiteralSegmentMetric, MOrdinate, ZOrdinate};

    let frame = GeographicFrame::crs84();
    let metric = metric_with_semimajor_and_frame(7.0, 0.0, frame);
    let points = [
        Point::new_axes(0.0, 0.0, ZOrdinate(Some(10.0)), MOrdinate(Some(0.0))).unwrap(),
        Point::new_axes(720.0, 0.0, ZOrdinate(Some(30.0)), MOrdinate(Some(10.0))).unwrap(),
    ];
    let line = Shape::LineString(LineSeq::from_proven(
        CoordSeq::try_from_points(&points).unwrap(),
    ));
    let placement = LiteralSegmentMetric {
        metric: &metric,
        frame,
    };
    let Shape::Point(point) = line.line_interpolate_point_m_with(5.0, &placement).unwrap() else {
        panic!("measure station returns a point");
    };
    assert_eq!(point.x, 360.0);
    assert_eq!(point.y, 0.0);
    assert_eq!(point.z(), Some(20.0));
    assert_eq!(point.m(), Some(5.0));
}

#[test]
fn literal_measure_station_uses_the_affine_source_parameter() {
    use crate::geometry::{CoordSeq, LiteralSegmentMetric, MOrdinate, ZOrdinate};

    let frame = GeographicFrame::crs84();
    let metric = metric_with_semimajor_and_frame(7.0, 0.0, frame);
    let points = [
        Point::new_axes(0.0, 0.0, ZOrdinate(Some(10.0)), MOrdinate(Some(0.0))).unwrap(),
        Point::new_axes(120.0, 60.0, ZOrdinate(Some(30.0)), MOrdinate(Some(10.0))).unwrap(),
    ];
    let line = Shape::LineString(LineSeq::from_proven(
        CoordSeq::try_from_points(&points).unwrap(),
    ));
    let placement = LiteralSegmentMetric {
        metric: &metric,
        frame,
    };
    let Shape::Point(point) = line.line_interpolate_point_m_with(5.0, &placement).unwrap() else {
        panic!("measure station returns a point");
    };
    assert_eq!(point.x, 60.0);
    assert_eq!(point.y, 30.0);
    assert_eq!(point.z(), Some(20.0));
    assert_eq!(point.m(), Some(5.0));
}

#[test]
fn retained_distance_stations_follow_each_source_model() {
    use crate::geometry::{LineIndex, LiteralSegmentMetric, SphericalSegmentMetric};

    let frame = GeographicFrame::crs84();
    let metric = metric_with_semimajor_and_frame(7.0, 0.0, frame);
    let literal = Shape::LineString(
        LineSeq::segment(Point::new_raw_xy(0.0, 0.0), Point::new_raw_xy(720.0, 0.0)).unwrap(),
    );
    let literal_metric = LiteralSegmentMetric {
        metric: &metric,
        frame,
    };
    let index = LineIndex::build_retained(&literal, &literal_metric).unwrap();
    let point = index
        .interpolate_retained(0.5, true, &literal_metric)
        .unwrap();
    assert_eq!(point.x, 360.0);

    let spherical = Shape::LineString(
        LineSeq::segment(Point::new_raw_xy(0.0, 30.0), Point::new_raw_xy(90.0, 30.0)).unwrap(),
    );
    let spherical_metric = SphericalSegmentMetric {
        metric: &metric,
        frame,
    };
    let index = LineIndex::build_retained(&spherical, &spherical_metric).unwrap();
    let point = index
        .interpolate_retained(0.5, true, &spherical_metric)
        .unwrap();
    approx::assert_abs_diff_eq!(point.x, 45.0, epsilon = 1e-12);
    approx::assert_abs_diff_eq!(
        point.y,
        (2.0_f64 / 3.0).sqrt().atan().to_degrees(),
        epsilon = 1e-12,
    );
}

#[test]
fn spherical_normalized_station_survives_an_overflowing_physical_length() {
    use crate::geometry::{LineIndex, SphericalSegmentMetric};

    let frame = GeographicFrame::crs84();
    let metric = metric_with_semimajor_and_frame(1e308, 0.0, frame);
    let line = Shape::LineString(
        LineSeq::segment(Point::new_raw_xy(0.0, 0.0), Point::new_raw_xy(170.0, 0.0)).unwrap(),
    );
    let placement = SphericalSegmentMetric {
        metric: &metric,
        frame,
    };
    let index = LineIndex::build_retained(&line, &placement).unwrap();
    let midpoint = index.interpolate_retained(0.5, true, &placement).unwrap();
    approx::assert_abs_diff_eq!(midpoint.x, 85.0, epsilon = 1e-12);
    approx::assert_abs_diff_eq!(midpoint.y, 0.0, epsilon = 1e-12);
}

#[test]
fn source_station_inversion_preserves_exact_endpoints() {
    let frame = GeographicFrame::crs84();
    let geodesic = Geodesic::wgs84();
    let source = [Point::new_raw_xy(0.0, 0.0), Point::new_raw_xy(90.0, 45.0)];
    let arc = crate::geographic::NormalArc::from_admitted(frame, &source)
        .unwrap()
        .unwrap();
    let literal =
        crate::crs::LiteralPathStations::new(&geodesic, frame, source[0], source[1]).unwrap();
    for fraction in [0.0, 1.0] {
        assert_eq!(
            crate::crs::normal_arc_parameter_at_fraction(&arc, &geodesic, frame, fraction)
                .unwrap()
                .to_bits(),
            fraction.to_bits(),
        );
        assert_eq!(
            literal.parameter_at_fraction(fraction).unwrap().to_bits(),
            fraction.to_bits(),
        );
    }
}

#[rstest::rstest]
#[case::scalar(false)]
#[case::packed_nullable(true)]
#[cfg_attr(miri, ignore = "Miri cannot execute CPython and PROJ FFI")]
fn physical_length_dispatch_measures_spherical_polygon_boundaries(#[case] packed: bool) {
    use pyo3::prelude::*;

    let _guard = crate::crs::RUNTIME_STATE_TEST_LOCK.lock().unwrap();
    crate::test_support::initialize_python();
    Python::attach(|py| {
        let space = crate::Space::new(
            Frame::Crs("+proj=longlat +a=7 +b=7 +type=crs".into()),
            GeometryModel::Spherical,
        )
        .unwrap();
        let source = Shape::Polygon(polygon(&[(0.0, 0.0), (90.0, 0.0), (0.0, 90.0)], &[]));
        let value = if packed {
            let array =
                crate::array::PyGeometryArray::from_shapes(vec![source.clone(), source], space)
                    .unwrap()
                    .with_missing_mask(Some(
                        storage::ValidityMask::from_vec(2, vec![false, true]).unwrap(),
                    ))
                    .unwrap();
            assert!(matches!(
                array.storage(),
                storage::GeometryArrayStorage::Packed(_)
            ));
            Bound::new(py, array).unwrap().into_any()
        } else {
            Bound::new(py, crate::PyGeometry::with_frame(source, space))
                .unwrap()
                .into_any()
        };
        let result =
            crate::measures::length(py, &value, Some(crate::DistanceUnit::Meters), None).unwrap();
        let actual = if packed {
            let values = result.bind(py).extract::<Vec<f64>>().unwrap();
            assert!(values[1].is_nan());
            values[0]
        } else {
            result.bind(py).extract::<f64>().unwrap()
        };
        approx::assert_relative_eq!(
            actual,
            7.0 * 3.0 * std::f64::consts::FRAC_PI_2,
            epsilon = 0.0,
            max_relative = 16.0 * f64::EPSILON,
        );
    });
}

#[rstest::rstest]
#[case::parallel_endpoints(30.0, 90.0, 30.0, 0.02, 9.271_344_504_119_1)]
#[case::oblique(10.0, 130.0, 55.0, 0.02, 12.548_990_037_727_734)]
#[case::wgs84_shape(
    10.0, 130.0, 55.0, 1.0 / 298.257_223_563, 12.553_300_464_228_533
)]
#[case::near_antipodal_meridian(
    30.0, 180.0, (-30.0_f64).next_up(), 0.02, 21.771_792_424_953_38
)]
#[case::near_antipodal_oblique(
    30.0, 180.0_f64.next_down(), (-30.0_f64).next_up(), 0.02, 21.934_978_820_185_584
)]
fn normal_arc_length_matches_independent_central_section_ellipse(
    #[case] latitude0: f64,
    #[case] longitude1: f64,
    #[case] latitude1: f64,
    #[case] flattening: f64,
    #[case] expected: f64,
) {
    let frame = GeographicFrame::crs84();
    let metric = metric_with_semimajor_and_frame(7.0, flattening, frame);
    // Independent 100-decimal elliptic-integral reference, integrating the
    // central section selected by the two endpoint normal directions.
    for (xs, ys) in [
        ([0.0, longitude1], [latitude0, latitude1]),
        ([longitude1, 0.0], [latitude1, latitude0]),
    ] {
        let actual = crate::crs::normal_line_length_columns(&metric, &xs, &ys, frame).unwrap();
        approx::assert_relative_eq!(
            actual,
            expected,
            epsilon = 0.0,
            max_relative = 32.0 * f64::EPSILON,
        );
    }
}

#[test]
fn short_prolate_normal_arc_uses_adaptive_arclength() {
    let frame = GeographicFrame::crs84();
    let arc = crate::geographic::NormalArc::from_admitted(frame, &[
        Point::new_raw_xy(0.0, 0.0),
        Point::new_raw_xy(0.0, 0.9),
    ])
    .unwrap()
    .unwrap();
    let geodesic = Geodesic::new(1.0, -999.0);
    let ratio = fraction_ratio(&arc, &geodesic, 0.375, false).unwrap();
    approx::assert_abs_diff_eq!(0.375 * ratio, 0.987_889_400_356_405_2, epsilon = 1e-11);

    let extreme = Geodesic::new(1.0, -999_999.0);
    let ratio = fraction_ratio(&arc, &extreme, 0.375, false).unwrap();
    // 70-decimal transformed-variable integral of the same meridian.
    approx::assert_abs_diff_eq!(0.375 * ratio, 0.999_999_987_615_809_6, epsilon = 1e-13);
    let reverse = crate::geographic::NormalArc::from_admitted(frame, &[
        Point::new_raw_xy(0.0, 0.9),
        Point::new_raw_xy(0.0, 0.0),
    ])
    .unwrap()
    .unwrap();
    let tail = fraction_ratio(&reverse, &extreme, 0.375, true).unwrap();
    approx::assert_abs_diff_eq!(0.375 * tail, 0.999_999_987_615_809_6, epsilon = 1e-13);
}

#[rstest::rstest]
#[case::scalar(false)]
#[case::packed_nullable(true)]
#[cfg_attr(miri, ignore = "Miri cannot execute CPython and PROJ FFI")]
fn physical_length_dispatch_uses_the_spherical_source_curve(#[case] packed: bool) {
    use pyo3::prelude::*;

    let _guard = crate::crs::RUNTIME_STATE_TEST_LOCK.lock().unwrap();
    crate::test_support::initialize_python();
    Python::attach(|py| {
        let space = crate::Space::new(
            Frame::Crs("+proj=longlat +a=7 +b=7 +type=crs".into()),
            GeometryModel::Spherical,
        )
        .unwrap();
        let source = Shape::LineString(
            LineSeq::segment(Point::new_raw_xy(0.0, 30.0), Point::new_raw_xy(90.0, 30.0)).unwrap(),
        );
        let value = if packed {
            let array =
                crate::array::PyGeometryArray::from_shapes(vec![source.clone(), source], space)
                    .unwrap()
                    .with_missing_mask(Some(
                        storage::ValidityMask::from_vec(2, vec![false, true]).unwrap(),
                    ))
                    .unwrap();
            assert!(matches!(
                array.storage(),
                storage::GeometryArrayStorage::Packed(_)
            ));
            Bound::new(py, array).unwrap().into_any()
        } else {
            Bound::new(py, crate::PyGeometry::with_frame(source, space))
                .unwrap()
                .into_any()
        };
        let result =
            crate::measures::length(py, &value, Some(crate::DistanceUnit::Meters), None).unwrap();
        let actual = if packed {
            let values = result.bind(py).extract::<Vec<f64>>().unwrap();
            assert_eq!(values.len(), 2);
            assert!(values[1].is_nan());
            values[0]
        } else {
            result.bind(py).extract::<f64>().unwrap()
        };
        approx::assert_relative_eq!(
            actual,
            7.0 * 0.25_f64.acos(),
            epsilon = 0.0,
            max_relative = 16.0 * f64::EPSILON,
        );
    });
}

#[test]
fn normal_arc_length_scales_a_subnormal_angular_extent_before_rounding() {
    let frame = GeographicFrame::crs84();
    let metric = metric_with_semimajor_and_frame(1e100, 0.0, frame);
    let tiny = f64::from_bits(1);
    let records = [Point::new_raw_xy(0.0, 0.0), Point::new_raw_xy(0.0, tiny)];
    let arc = crate::geographic::NormalArc::from_admitted(frame, &records)
        .unwrap()
        .expect("a nonconstant native meridian");
    assert_eq!(
        ExactRational::from_dyadic(arc.angle().clone())
            .round()
            .unwrap(),
        0.0,
    );
    let actual = ExactRational::from_dyadic(metric.normal_arc_length(&arc).unwrap())
        .round()
        .unwrap();
    let expected = (tiny * 1e100).to_radians();
    assert!(actual > 0.0);
    approx::assert_relative_eq!(
        actual,
        expected,
        epsilon = 0.0,
        max_relative = 8.0 * f64::EPSILON,
    );
}

#[test]
fn normal_arc_length_keeps_source_units_separate_from_measuring_adapter_units() {
    let grad = AngularFactor::try_new("grad", std::f64::consts::PI / 200.0).unwrap();
    let source_frame = GeographicFrame::try_new(grad, grad, 0.0).unwrap();
    let records = [Point::new_raw_xy(0.0, 0.0), Point::new_raw_xy(100.0, 0.0)];
    let arc = crate::geographic::NormalArc::from_admitted(source_frame, &records)
        .unwrap()
        .unwrap();
    let metric = metric_with_semimajor_and_frame(7.0, 0.02, GeographicFrame::crs84());
    let borrowed = crate::crs::EllipsoidMetric::for_geodesic_at_frame(
        &metric.geodesic,
        0,
        GeographicFrame::crs84(),
    );
    for measured in [
        metric.normal_arc_length(&arc).unwrap(),
        borrowed.normal_arc_length(&arc).unwrap(),
    ] {
        let actual = ExactRational::from_dyadic(measured).round().unwrap();
        approx::assert_relative_eq!(
            actual,
            7.0 * std::f64::consts::FRAC_PI_2,
            epsilon = 0.0,
            max_relative = 16.0 * f64::EPSILON,
        );
    }
}

#[rstest::rstest]
#[case::long_branch(170.0, -170.0, 340.0_f64.to_radians())]
#[case::two_turns(0.0, 720.0, 2.0 * std::f64::consts::TAU)]
#[case::many_turns(
    0.0, 360.0 * 2.0_f64.powi(900), std::f64::consts::TAU * 2.0_f64.powi(900)
)]
#[case::overflowing_native_difference(-f64::MAX, f64::MAX, 2.0 * f64::MAX.to_radians())]
fn literal_parallel_length_keeps_complete_source_travel(
    #[case] start: f64,
    #[case] end: f64,
    #[case] radians: f64,
) {
    let frame = GeographicFrame::crs84();
    let metric = metric_with_semimajor_and_frame(7.0, 0.0, frame);
    for xs in [[start, end], [end, start]] {
        let actual = literal_line_length_columns(&metric, &xs, &[0.0, 0.0], frame).unwrap();
        approx::assert_relative_eq!(
            actual,
            7.0 * radians,
            epsilon = 0.0,
            max_relative = 8.0 * f64::EPSILON,
        );
    }
}

#[test]
fn literal_slanted_length_integrates_without_enumerating_source_turns() {
    let frame = GeographicFrame::crs84();
    let metric = metric_with_semimajor_and_frame(7.0, 0.0, frame);
    let turns = 2.0_f64.powi(900);
    let actual =
        literal_line_length_columns(&metric, &[0.0, 360.0 * turns], &[0.0, 60.0], frame).unwrap();
    // On a sphere the longitude-dominant integral is Δλ*sin(φ)/φ.
    // The meridional contribution here is below binary64 relative resolution.
    let expected = 7.0
        * std::f64::consts::TAU
        * turns
        * ((3.0_f64.sqrt() / 2.0) / (std::f64::consts::PI / 3.0));
    approx::assert_relative_eq!(
        actual,
        expected,
        epsilon = 0.0,
        max_relative = 16.0 * f64::EPSILON,
    );
}

#[test]
fn literal_path_uses_its_source_frame_with_both_measuring_adapters() {
    let grad = AngularFactor::try_new("grad", std::f64::consts::PI / 200.0).unwrap();
    let source_frame = GeographicFrame::try_new(grad, grad, 0.0).unwrap();
    let records = [Point::new_raw_xy(0.0, 0.0), Point::new_raw_xy(400.0, 0.0)];
    let path = PlanarGeographicPath::from_admitted(source_frame, &records);
    let metric = metric_with_semimajor_and_frame(7.0, 0.02, GeographicFrame::crs84());
    let borrowed = crate::crs::EllipsoidMetric::for_geodesic_at_frame(
        &metric.geodesic,
        0,
        GeographicFrame::crs84(),
    );
    for measured in [
        metric.literal_path_length(path).unwrap(),
        borrowed.literal_path_length(path).unwrap(),
    ] {
        let actual = ExactRational::from_dyadic(measured).round().unwrap();
        approx::assert_relative_eq!(
            actual,
            7.0 * std::f64::consts::TAU,
            epsilon = 0.0,
            max_relative = 8.0 * f64::EPSILON,
        );
    }
}

#[test]
fn literal_length_weights_shared_occurrences_before_underflow_rounding() {
    let frame = GeographicFrame::crs84();
    let metric = metric_with_semimajor_and_frame(1e-160, 0.0, frame);
    let mut source = Shape::LineString(
        LineSeq::segment(Point::new_raw_xy(0.0, 0.0), Point::new_raw_xy(0.0, 1e-180)).unwrap(),
    );
    assert_eq!(literal_shape_length(&metric, &source, frame).unwrap(), 0.0);
    for _ in 0..128 {
        source = Shape::geometry_collection(vec![source.clone(), source]).unwrap();
    }
    let actual = literal_shape_length(&metric, &source, frame).unwrap();
    let expected = (1e-180_f64.to_radians() * 2.0_f64.powi(128)) * 1e-160;
    assert!(actual > 0.0);
    approx::assert_relative_eq!(
        actual,
        expected,
        epsilon = 0.0,
        max_relative = 8.0 * f64::EPSILON,
    );
}

#[rstest::rstest]
#[case::scalar(false)]
#[case::packed_nullable(true)]
#[cfg_attr(miri, ignore = "Miri cannot execute CPython and PROJ FFI")]
fn physical_length_dispatch_retains_planar_ring_travel(#[case] packed: bool) {
    use pyo3::prelude::*;

    let _guard = crate::crs::RUNTIME_STATE_TEST_LOCK.lock().unwrap();
    crate::test_support::initialize_python();
    Python::attach(|py| {
        let space =
            crate::Space::new_planar(Some("+proj=longlat +a=7 +b=7 +type=crs".into()), None)
                .unwrap();
        let source = Shape::Polygon(polygon(
            &[(0.0, 0.0), (720.0, 0.0), (720.0, 30.0), (0.0, 30.0)],
            &[],
        ));
        let value = if packed {
            let array =
                crate::array::PyGeometryArray::from_shapes(vec![source.clone(), source], space)
                    .unwrap()
                    .with_missing_mask(Some(
                        storage::ValidityMask::from_vec(2, vec![false, true]).unwrap(),
                    ))
                    .unwrap();
            assert!(matches!(
                array.storage(),
                storage::GeometryArrayStorage::Packed(_)
            ));
            Bound::new(py, array).unwrap().into_any()
        } else {
            Bound::new(py, crate::PyGeometry::with_frame(source, space))
                .unwrap()
                .into_any()
        };
        let result =
            crate::measures::length(py, &value, Some(crate::DistanceUnit::Meters), None).unwrap();
        let actual = if packed {
            let values = result.bind(py).extract::<Vec<f64>>().unwrap();
            assert_eq!(values.len(), 2);
            assert!(values[1].is_nan());
            values[0]
        } else {
            result.bind(py).extract::<f64>().unwrap()
        };
        let expected = 7.0
            * (2.0 * std::f64::consts::TAU * (1.0 + 3.0_f64.sqrt() / 2.0)
                + std::f64::consts::PI / 3.0);
        approx::assert_relative_eq!(
            actual,
            expected,
            epsilon = 0.0,
            max_relative = 16.0 * f64::EPSILON,
        );
    });
}
