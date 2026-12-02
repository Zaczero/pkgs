use super::*;

#[rstest::rstest]
#[case::collinear_disjoint([[0.0, 0.0], [10.0, 0.0]], [[20.0, 0.0], [30.0, 0.0]], 10.0_f64.to_radians())]
#[case::interior_crossing([[-10.0, 0.0], [10.0, 0.0]], [[0.0, -10.0], [0.0, 10.0]], 0.0)]
#[case::nearly_parallel_crossing([[-20.0, 0.0], [20.0, 0.0]], [[-10.0, -1e-13], [10.0, 1e-13]], 0.0)]
#[case::near_plane_normal([[-1.0,89.999_999_94],[1.0,89.999_999_94]], [[-80.0,0.0],[80.0,0.0]],
    89.999_999_94_f64.to_radians())]
#[case::clamped_projection([[0.0, 0.0], [10.0, 0.0]], [[20.0, 1.0], [20.0, 2.0]],
    2.0 * ((0.5_f64.to_radians().sin().powi(2)
        + 1.0_f64.to_radians().cos() * 5.0_f64.to_radians().sin().powi(2)).sqrt()).asin())]
fn normal_section_comparison_keeps_intersections_and_endpoint_clamping(
    #[case] first: [[f64; 2]; 2],
    #[case] second: [[f64; 2]; 2],
    #[case] expected: f64,
) {
    let frame = GeographicFrame::crs84();
    let first = NormalDistanceCurve::new(frame, first.map(|[x, y]| Point::new_raw_xy(x, y)))
        .unwrap()
        .unwrap();
    let second = NormalDistanceCurve::new(frame, second.map(|[x, y]| Point::new_raw_xy(x, y)))
        .unwrap()
        .unwrap();
    let geodesic = Geodesic::new(1.0, 0.0);
    let [first, second] = [&first, &second].map(|curve| {
        NormalDistanceSection::new(
            curve,
            [
                NormalSectionEndpoint::Known {
                    node: 0,
                    parameter: 0.0,
                },
                NormalSectionEndpoint::Known {
                    node: 1,
                    parameter: 1.0,
                },
            ],
            [0.0, 1.0],
            &geodesic,
        )
        .unwrap()
    });
    for lower in [
        first.angular_distance_lower(&second),
        second.angular_distance_lower(&first),
    ] {
        assert!(
            lower <= expected,
            "{lower} exceeds independent angle {expected}"
        );
        // The comparison steps down by 512 epsilons and evaluates elementary
        // functions in binary64. This allowance also requires a useful positive
        // bound in the disjoint cases, rather than accepting zero everywhere.
        assert!(
            expected - lower <= 1e-12,
            "{lower} discarded the independent angle {expected}"
        );
    }
}

#[test]
fn oblate_parallel_normal_sections_have_a_complete_tight_plane_lower_bound() {
    let frame = GeographicFrame::crs84();
    let latitude = 0.1_f64;
    let longitude = 1e-4_f64;
    let curves = [0.0, longitude.to_degrees()].map(|x| {
        NormalDistanceCurve::new(frame, [
            Point::new_raw_xy(x, -latitude.to_degrees()),
            Point::new_raw_xy(x, latitude.to_degrees()),
        ])
        .unwrap()
        .unwrap()
    });
    let b = 6.9 / 7.0;
    let geodesic = Geodesic::new(1.0, 1.0 - b);
    let [first, second] = curves.each_ref().map(|curve| {
        NormalDistanceSection::new(
            curve,
            [
                NormalSectionEndpoint::Known {
                    node: 0,
                    parameter: 0.0,
                },
                NormalSectionEndpoint::Known {
                    node: 1,
                    parameter: 1.0,
                },
            ],
            [0.0, 1.0],
            &geodesic,
        )
        .unwrap()
    });
    let lower = first.unit_surface_distance_lower(&second);
    // The source meridian lies in y=0. Along the other central ellipse the
    // smallest positive y is at either extreme latitude: N*cos(phi)*sin(lambda).
    let e2 = 1.0 - b * b;
    let expected_plane =
        latitude.cos() * longitude.sin() / (1.0 - e2 * latitude.sin().powi(2)).sqrt();
    assert!(lower >= expected_plane - 1e-12);
    let position = |point: Point| {
        let (latitude, longitude) = (point.y.to_radians(), point.x.to_radians());
        let n = (1.0 - e2 * latitude.sin().powi(2)).sqrt().recip();
        [
            n * latitude.cos() * longitude.cos(),
            n * latitude.cos() * longitude.sin(),
            n * b * b * latitude.sin(),
        ]
    };
    for s in [0.0, 0.25, 0.5, 0.75, 1.0] {
        for t in [0.0, 0.25, 0.5, 0.75, 1.0] {
            let a = position(first.source_point(s).unwrap());
            let b = position(second.source_point(t).unwrap());
            let chord = a
                .into_iter()
                .zip(b)
                .map(|(a, b)| (a - b).powi(2))
                .sum::<f64>()
                .sqrt();
            assert!(lower <= chord, "{lower} exceeds an attained chord {chord}");
        }
    }
}

#[test]
fn spherical_sample_retains_tiny_angle_and_endpoint_direction() {
    let geodesic = Geodesic::new(1e308, 0.0);
    let frame = GeographicFrame::crs84();
    let query = Point::new_raw_xy(0.0, 1e-20);
    let edge = ChartEdge::new(
        Point::new_raw_xy(0.0, 0.0),
        Point::new_raw_xy(1e-20, 0.0),
        frame,
    )
    .unwrap();
    let (distance, azimuth) = sample(&geodesic, query, &edge, 0.0).unwrap();
    let expected = ((1e-20 * 1e308) * std::f64::consts::PI) / 180.0;
    assert!((distance / expected - 1.0).abs() < 1e-14);
    assert!(azimuth.to_radians().cos() < -0.999_999_999_999);
    let direct = conditioned_point_distance(&geodesic, query, Point::new_raw_xy(0.0, 0.0)).unwrap();
    assert!((direct / expected - 1.0).abs() < 1e-14);
}

#[test]
fn spherical_sample_retains_a_nonzero_backend_rounded_angle() {
    let geodesic = Geodesic::new(1e308, 0.0);
    let query = Point::new_raw_xy(0.0, 1e-17);
    let edge = ChartEdge::new(
        Point::new_raw_xy(0.0, 0.0),
        Point::new_raw_xy(1e-17, 0.0),
        GeographicFrame::crs84(),
    )
    .unwrap();
    let (distance, _) = sample(&geodesic, query, &edge, 0.0).unwrap();
    let expected = ((1e-17 * 1e308) * std::f64::consts::PI) / 180.0;
    assert!((distance / expected - 1.0).abs() < 1e-14);
}

#[test]
fn spherical_sample_uses_native_positions_when_prime_meridian_rounds_them_together() {
    let unit =
        crate::geographic::AngularFactor::try_new("angular unit", std::f64::consts::PI / 180.0)
            .unwrap();
    let frame = GeographicFrame::try_new(unit, unit, std::f64::consts::FRAC_PI_2).unwrap();
    let query = Point::new_raw_xy(1e-20, 0.0);
    let geographic = frame.to_geodesic_point(query).unwrap();
    let edge = ChartEdge::new(
        Point::new_raw_xy(0.0, 0.0),
        Point::new_raw_xy(0.0, 1.0),
        frame,
    )
    .unwrap();
    let geodesic = Geodesic::new(1e308, 0.0);
    let (distance, _) =
        sample_with_source(&geodesic, frame, query, geographic, &edge, 0.0).unwrap();
    let expected = ((1e-20 * 1e308) * std::f64::consts::PI) / 180.0;
    assert!((distance / expected - 1.0).abs() < 1e-14);
}

#[test]
fn spherical_sample_uses_native_positions_when_prime_meridian_changes_a_small_angle() {
    let unit =
        crate::geographic::AngularFactor::try_new("angular unit", std::f64::consts::PI / 180.0)
            .unwrap();
    let frame = GeographicFrame::try_new(unit, unit, std::f64::consts::FRAC_PI_2).unwrap();
    let query = Point::new_raw_xy(1e-14, 0.0);
    let geographic = frame.to_geodesic_point(query).unwrap();
    let edge = ChartEdge::new(
        Point::new_raw_xy(0.0, 0.0),
        Point::new_raw_xy(0.0, 1.0),
        frame,
    )
    .unwrap();
    let geodesic = Geodesic::new(1e308, 0.0);
    let (distance, _) =
        sample_with_source(&geodesic, frame, query, geographic, &edge, 0.0).unwrap();
    let expected = ((1e-14 * 1e308) * std::f64::consts::PI) / 180.0;
    assert!((distance / expected - 1.0).abs() < 1e-14);
}

#[test]
fn spherical_curve_speed_scales_before_a_sub_binary64_angle_is_narrowed() {
    let geodesic = Geodesic::new(1e308, 0.0);
    let frame = GeographicFrame::crs84();
    let edge = ChartEdge::new(
        Point::new_raw_xy(0.0, 0.0),
        Point::new_raw_xy(1e-322, 0.0),
        frame,
    )
    .unwrap();
    let differential = DistanceCurve::differential(&edge, 0.5, &geodesic).unwrap();
    let expected = ((1e-322 * 1e308) * std::f64::consts::PI) / 180.0;
    assert!((differential.speed / expected - 1.0).abs() < 1e-14);
    assert!((differential.azimuth.sin() - 1.0).abs() < 1e-14);
    let bounds = DistanceCurve::bounds(&edge, &geodesic).unwrap();
    assert!(bounds.speed >= expected * (1.0 - 1e-14));
    assert!(bounds.speed <= expected * 1.001);
}

#[test]
fn spherical_curve_direction_retains_both_subnormal_angular_rates() {
    let geodesic = Geodesic::new(1e308, 0.0);
    let edge = ChartEdge::new(
        Point::new_raw_xy(0.0, 0.0),
        Point::new_raw_xy(f64::from_bits(57), f64::from_bits(20)),
        GeographicFrame::crs84(),
    )
    .unwrap();
    let differential = DistanceCurve::differential(&edge, 0.5, &geodesic).unwrap();
    let expected = 57.0_f64.atan2(20.0);
    assert!((differential.azimuth - expected).abs() < 1e-14);
}

#[test]
fn selected_chart_section_bounds_scale_before_squaring_a_tiny_interval() {
    let geodesic = Geodesic::new(1e308, 0.0);
    let edge = ChartEdge::new(
        Point::new_raw_xy(0.0, 0.0),
        Point::new_raw_xy(1.0, 1.0),
        GeographicFrame::crs84(),
    )
    .unwrap();
    let section = ChartDistanceSection {
        edge: &edge,
        start: 0.0,
        end: 1e-200,
        extent: 1e-200,
    };
    let bounds = DistanceCurve::bounds(&section, &geodesic).unwrap();
    assert!(bounds.covariant_acceleration > 0.0);
}

#[test]
fn selected_spherical_section_scales_before_an_unbounded_whole_edge_speed() {
    let geodesic = Geodesic::new(f64::MAX, 0.0);
    let edge = ChartEdge::new(
        Point::new_raw_xy(0.0, 0.0),
        Point::new_raw_xy(180.0, 0.0),
        GeographicFrame::crs84(),
    )
    .unwrap();
    let extent = 1e-308;
    let section = ChartDistanceSection {
        edge: &edge,
        start: 0.0,
        end: extent,
        extent,
    };
    let differential = DistanceCurve::differential(&section, 0.5, &geodesic).unwrap();
    let expected = (f64::MAX * extent) * std::f64::consts::PI;
    assert!(differential.speed.is_finite());
    assert!((differential.speed / expected - 1.0).abs() < 1e-14);
    let bounds = DistanceCurve::bounds(&section, &geodesic).unwrap();
    assert!(bounds.speed.is_finite());
    assert!(bounds.speed >= differential.speed);
}

#[test]
fn hessian_bound_requires_the_whole_distance_interval_inside_its_normal_ball() {
    let sphere = Geodesic::new(1.0, 0.0);
    let hessian = curvature_hessian_bound(&sphere, 0.2, 1.4);
    assert!(hessian.is_finite());
    assert!(hessian >= 5.0);
    assert!(curvature_hessian_bound(&sphere, 0.2, 1.6).is_infinite());
    assert!(curvature_hessian_bound(&sphere, 0.0, 0.2).is_infinite());
}

#[test]
fn local_spherical_interval_keeps_a_lipschitz_lower_bound() {
    let geodesic = Geodesic::new(1e308, 0.0);
    let lower = interval_lower_bound(
        IntervalEndpoints {
            t0: 0.0,
            d0: 1.0,
            g0: f64::NAN,
            t1: 1.0,
            d1: 1.0,
            g1: f64::NAN,
        },
        SourceCurveDifferentialBounds {
            speed: 0.5,
            covariant_acceleration: f64::INFINITY,
        },
        &geodesic,
        GeodesicNumericalPolicy::local_sphere(1.5),
    );
    assert!(lower <= 0.75);
    assert!(lower > 0.749);
}

#[rstest::rstest]
#[case::native_samples(0.0)]
#[case::displaced_samples(0.001)]
fn local_secant_lower_uses_values_without_trusting_inverse_slopes(#[case] displacement: f64) {
    let sphere = Geodesic::new(1.0, 0.0);
    let longitude = 0.1_f64;
    let latitude = 0.01_f64;
    // A meridian at fixed longitude has its nearest point at latitude zero.
    // These endpoint distances follow directly from spherical coordinates.
    let endpoint = latitude
        .sin()
        .hypot(latitude.cos() * longitude.sin())
        .atan2(latitude.cos() * longitude.cos());
    let lower = interval_lower_bound(
        IntervalEndpoints {
            t0: 0.0,
            d0: endpoint + displacement,
            g0: f64::NAN,
            t1: 1.0,
            d1: endpoint + displacement,
            g1: f64::NAN,
        },
        SourceCurveDifferentialBounds {
            speed: 2.0 * latitude,
            covariant_acceleration: 0.0,
        },
        &sphere,
        GeodesicNumericalPolicy::local_sphere(endpoint).with_source_displacement(displacement),
    );
    // The upper-biased samples must not lift the lower above the real minimum.
    // The first-order speed cover alone would leave it below 0.091.
    assert!(lower <= longitude);
    assert!(lower > 0.099);
}

#[test]
fn local_secant_lower_keeps_the_normal_ball_boundary() {
    let sphere = Geodesic::new(1.0, 0.0);
    let lower = interval_lower_bound(
        IntervalEndpoints {
            t0: 0.0,
            d0: 2.0,
            g0: f64::NAN,
            t1: 1.0,
            d1: 2.0,
            g1: f64::NAN,
        },
        SourceCurveDifferentialBounds {
            speed: 0.02,
            covariant_acceleration: 0.0,
        },
        &sphere,
        GeodesicNumericalPolicy::local_sphere(2.0),
    );
    // No second-derivative promise spans this distance interval. The existing
    // complete Lipschitz cover remains the authority.
    assert!(lower <= 1.99);
    assert!(lower > 1.989);
}

#[test]
fn spherical_chart_latitude_bound_retains_subnormal_angles() {
    let frame = GeographicFrame::crs84();
    let radius = 1e308;
    let horizontal = ChartEdge::new(
        Point::new_raw_xy(0.0, 0.0),
        Point::new_raw_xy(1e-306, 0.0),
        frame,
    )
    .unwrap();
    let latitude = 1e-320;
    let lower = spherical_chart_native_lower(
        &horizontal,
        frame,
        Point::new_raw_xy(5e-307, latitude),
        radius,
        [0.0, 1.0],
    )
    .unwrap();
    let expected = (latitude * radius).to_radians();
    assert!(lower <= expected);
    assert!(lower >= expected * (1.0 - 1e-8));

    let vertical = ChartEdge::new(
        Point::new_raw_xy(0.0, 0.0),
        Point::new_raw_xy(0.0, 1e-306),
        frame,
    )
    .unwrap();
    let lower = spherical_chart_native_lower(
        &vertical,
        frame,
        Point::new_raw_xy(1e-320, 5e-307),
        radius,
        [0.0, 1.0],
    )
    .unwrap();
    assert!(lower <= expected);
    assert!(lower >= expected * (1.0 - 1e-8));
}

#[test]
fn spherical_chart_chord_bound_retains_diagonal_clearance() {
    let frame = GeographicFrame::crs84();
    let radius = 1e308;
    let width = 1e-306;
    let midpoint = width * 0.5;
    let query = Point::new_raw_xy(midpoint, midpoint + 1e-320);
    let edge = ChartEdge::new(
        Point::new_raw_xy(0.0, 0.0),
        Point::new_raw_xy(width, width),
        frame,
    )
    .unwrap();
    let lower = spherical_chart_native_lower(&edge, frame, query, radius, [0.0, 1.0]).unwrap();
    let expected = ((query.y - midpoint) * radius).to_radians() / std::f64::consts::SQRT_2;
    assert!(lower <= expected);
    assert!(lower >= expected * (1.0 - 1e-8));

    let on_edge = Point::new_raw_xy(midpoint, midpoint);
    assert_eq!(
        spherical_chart_native_lower(&edge, frame, on_edge, radius, [0.0, 1.0]).unwrap(),
        0.0
    );
}

#[test]
fn spherical_chart_chord_bound_declines_a_wrapped_branch() {
    let frame = GeographicFrame::crs84();
    let edge = ChartEdge::new(
        Point::new_raw_xy(179.0, 0.0),
        Point::new_raw_xy(-179.0, 0.0),
        frame,
    )
    .unwrap();
    let lower =
        spherical_chart_native_lower(&edge, frame, Point::new_raw_xy(0.0, 0.0), 1.0, [0.0, 1.0])
            .unwrap();
    assert_eq!(lower, 0.0);
}

#[test]
fn spherical_chart_chord_bound_clamps_to_a_source_endpoint() {
    let frame = GeographicFrame::crs84();
    let radius = 1e308;
    let edge = ChartEdge::new(
        Point::new_raw_xy(0.0, 0.0),
        Point::new_raw_xy(1e-306, 0.0),
        frame,
    )
    .unwrap();
    let probe = Point::new_raw_xy(-1e-320, 1e-320);
    let lower = spherical_chart_native_lower(&edge, frame, probe, radius, [0.0, 1.0]).unwrap();
    let expected = (1e-320 * radius).to_radians() * std::f64::consts::SQRT_2;
    assert!(lower <= expected);
    assert!(lower >= expected * (1.0 - 1e-8));
}

#[test]
fn spherical_chart_chord_bound_stays_below_a_high_latitude_witness() {
    let frame = GeographicFrame::crs84();
    let radius = crate::crs::SphereRadius::new(1.0).unwrap();
    let width = crate::geometry::scale_by_power_of_two(1.0, -20);
    let edge = ChartEdge::new(
        Point::new_raw_xy(0.0, 80.0),
        Point::new_raw_xy(width, 80.0 + width),
        frame,
    )
    .unwrap();
    let probe = Point::new_raw_xy(width * 0.25, 80.0 + width * 0.75);
    let lower =
        spherical_chart_native_lower(&edge, frame, probe, radius.get(), [0.0, 1.0]).unwrap();
    for parameter in [0.0, 0.25, 0.5, 0.75, 1.0] {
        let witness = edge.chart_position(parameter).unwrap();
        let distance = crate::geometry::round_nonnegative_distance(
            spherical_point_distance_wide(frame, radius, probe, witness).unwrap(),
        )
        .unwrap();
        assert!(lower <= distance);
    }
}

#[test]
fn spherical_chart_chord_bound_preserves_near_pole_longitude_scale() {
    let frame = GeographicFrame::crs84();
    let radius = crate::crs::SphereRadius::new(1e308).unwrap();
    let step = 90.0 - 90.0_f64.next_down();
    let edge = ChartEdge::new(
        Point::new_raw_xy(0.0, 90.0 - 8.0 * step),
        Point::new_raw_xy(0.0, 90.0 - 4.0 * step),
        frame,
    )
    .unwrap();
    let probe = Point::new_raw_xy(1e-307, 90.0 - 6.0 * step);
    let lower =
        spherical_chart_native_lower(&edge, frame, probe, radius.get(), [0.0, 1.0]).unwrap();
    let witness = edge.chart_position(0.5).unwrap();
    let distance = crate::geometry::round_nonnegative_distance(
        spherical_point_distance_wide(frame, radius, probe, witness).unwrap(),
    )
    .unwrap();
    assert!(lower > 0.0);
    assert!(lower <= distance);
}

#[test]
fn spherical_chart_chord_bound_refines_a_long_source_interval() {
    let frame = GeographicFrame::crs84();
    let radius = crate::crs::SphereRadius::new(6_371_000.0).unwrap();
    let edge = ChartEdge::new(
        Point::new_raw_xy(0.0, 0.0),
        Point::new_raw_xy(1.0, 1.0),
        frame,
    )
    .unwrap();
    let probe = Point::new_raw_xy(0.5, 0.500_000_01);
    let whole =
        spherical_chart_native_lower(&edge, frame, probe, radius.get(), [0.0, 1.0]).unwrap();
    let local =
        spherical_chart_native_lower(&edge, frame, probe, radius.get(), [0.499_999, 0.500_001])
            .unwrap();
    let witness = edge.chart_position(0.5).unwrap();
    let distance = crate::geometry::round_nonnegative_distance(
        spherical_point_distance_wide(frame, radius, probe, witness).unwrap(),
    )
    .unwrap();
    assert_eq!(whole, 0.0);
    assert!(local > 0.0);
    assert!(local <= distance);
}

#[test]
fn spherical_antipodal_interval_lower_never_exceeds_its_attained_endpoint() {
    let geodesic = Geodesic::new(1.0, 0.0);
    let frame = GeographicFrame::crs84();
    let latitude = 0.2_f64.to_degrees();
    let edge = ChartEdge::new(
        Point::new_raw_xy(0.0, -latitude),
        Point::new_raw_xy(0.0, latitude),
        frame,
    )
    .unwrap();
    let query = Point::new_raw_xy(180.0, 0.0);
    let (distance0, azimuth0) = sample(&geodesic, query, &edge, 0.0).unwrap();
    let (distance1, azimuth1) = sample(&geodesic, query, &edge, 1.0).unwrap();
    let derivative0 = edge.differential(0.0, &geodesic).unwrap();
    let derivative1 = edge.differential(1.0, &geodesic).unwrap();
    let lower = interval_lower_bound(
        IntervalEndpoints {
            t0: 0.0,
            d0: distance0,
            g0: distance_derivative(derivative0, distance0, azimuth0),
            t1: 1.0,
            d1: distance1,
            g1: distance_derivative(derivative1, distance1, azimuth1),
        },
        edge.differential_bounds(&geodesic),
        &geodesic,
        GeodesicNumericalPolicy::new(geodesic.a),
    );
    let radians_per_degree =
        CertifiedInterval::from_bounds(PI_LOWER, PI_UPPER).div(CertifiedInterval::exact(180.0));
    let attained_lower = CertifiedInterval::from_bounds(PI_LOWER, PI_UPPER)
        .sub(CertifiedInterval::exact(latitude).mul(radians_per_degree))
        .mul(CertifiedInterval::exact(geodesic.a))
        .lower();
    assert!(
        lower <= attained_lower,
        "certified lower {lower} exceeds the independent spherical endpoint distance lower {attained_lower}"
    );
}
#[rstest::rstest]
#[case::point_new_raw_xy_180_0_0_0(Point::new_raw_xy(-180.0, 0.0), Point::new_raw_xy(179.0, 10.0), Point::new_raw_xy(-179.0, 20.0))]
#[case::point_new_raw_xy_30_0_89_9(Point::new_raw_xy(30.0, 89.9), Point::new_raw_xy(-45.0, 80.0), Point::new_raw_xy(45.0, 80.0))]
#[case::point_new_raw_xy_100_0_89_8(Point::new_raw_xy(100.0, -89.8), Point::new_raw_xy(170.0, 88.0), Point::new_raw_xy(-100.0, 87.0))]
#[case::point_new_raw_xy_0_0_90_0(Point::new_raw_xy(0.0, 90.0), Point::new_raw_xy(-120.0, 89.0), Point::new_raw_xy(120.0, 89.5))]
fn chart_box_lower_bound_is_sound_for_seams_and_poles(
    #[case] point: Point,
    #[case] start: Point,
    #[case] end: Point,
) {
    let frame = GeographicFrame::crs84();
    let metric = metric(&Geodesic::wgs84(), frame);

    let edge = metric.chart_edge(start, end).expect("admitted chart edge");
    let bounds = edge.geodesic_bounds();
    let lower = metric.point_envelope_bound(point)(bounds);
    for sample in 0..=256_u32 {
        let parameter = f64::from(sample) / 256.0;
        let distance = oracle_distance(&metric, point, &edge, parameter);
        assert!(
            lower <= distance + 1.0e-8,
            "bounds={bounds:?}, point={point:?}, t={parameter}: {lower} > {distance}"
        );
    }
}
