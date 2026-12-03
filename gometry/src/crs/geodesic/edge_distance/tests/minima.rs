use super::*;
use crate::geometry::{ExactDyadic, ExactRational};

#[test]
fn local_spherical_gap_tracks_clearance_not_full_edge_length() {
    let frame = GeographicFrame::crs84();
    let radius = 1e308;
    let metric = metric(&Geodesic::new(radius, 0.0), frame);
    let longitude = 1e-306;
    let latitude = 1e-320;
    let edge = metric
        .chart_edge(
            Point::new_raw_xy(0.0, 0.0),
            Point::new_raw_xy(longitude, 0.0),
        )
        .unwrap();
    let result = point_edge_query(
        &metric.geodesic,
        frame,
        Point::new_raw_xy(longitude * 0.5, latitude),
        &edge,
        0.0,
        PointEdgeQuery::Minimum {
            cutoff: f64::INFINITY,
        },
        GeodesicNumericalPolicy::new(radius),
        &mut PointEdgeScratch::new(),
    )
    .unwrap();
    let PointEdgeQueryResult::Minimum(minimum) = result else {
        panic!("the source edge has a finite minimum");
    };
    let expected = (latitude * radius).to_radians();
    assert!((minimum.distance / expected - 1.0).abs() < 1e-6);
    assert!(minimum.lower_bound >= expected * (1.0 - 1e-6));
    assert!(!minimum.budget_exhausted);
}

#[test]
fn local_spherical_gap_resolves_tiny_diagonal_clearance() {
    let frame = GeographicFrame::crs84();
    let radius = 1e308;
    let metric = metric(&Geodesic::new(radius, 0.0), frame);
    let width = crate::geometry::scale_by_power_of_two(1.0, -1016);
    let offset = crate::geometry::scale_by_power_of_two(1.0, -1064);
    let midpoint = width * 0.5;
    let edge = metric
        .chart_edge(Point::new_raw_xy(0.0, 0.0), Point::new_raw_xy(width, width))
        .unwrap();
    let result = point_edge_query(
        &metric.geodesic,
        frame,
        Point::new_raw_xy(midpoint - offset, midpoint + offset),
        &edge,
        0.0,
        PointEdgeQuery::Minimum {
            cutoff: f64::INFINITY,
        },
        GeodesicNumericalPolicy::new(radius),
        &mut PointEdgeScratch::new(),
    )
    .unwrap();
    let PointEdgeQueryResult::Minimum(minimum) = result else {
        panic!("the source edge has a finite minimum");
    };
    let expected = (offset * radius).to_radians() * std::f64::consts::SQRT_2;
    assert!((minimum.distance / expected - 1.0).abs() < 1e-6);
    assert!(minimum.lower_bound >= expected * (1.0 - 1e-6));
    assert!(!minimum.budget_exhausted);
}

#[test]
fn spherical_curve_sample_scales_a_sub_binary64_native_midpoint() {
    let frame = GeographicFrame::crs84();
    let start = Point::new_raw_xy(0.0, 0.0);
    let end = Point::new_raw_xy(f64::from_bits(1), 0.0);
    let edge = ChartEdge::new(start, end, frame).unwrap();
    let geodesic = Geodesic::new(1e308, 0.0);
    let (distance, _) = sample_with_source(&geodesic, frame, start, start, &edge, 0.5).unwrap();
    let expected = (f64::from_bits(1) * 1e308) * (std::f64::consts::PI / 360.0);
    assert!(distance > 0.0);
    assert!((distance / expected - 1.0).abs() < 1e-14);
}

#[test]
fn spherical_curve_sample_retains_a_midpoint_below_coordinate_ulp() {
    let frame = GeographicFrame::crs84();
    let start = Point::new_raw_xy(1.0, 0.0);
    let end = Point::new_raw_xy(1.0_f64.next_up(), 0.0);
    let edge = ChartEdge::new(start, end, frame).unwrap();
    let geodesic = Geodesic::new(1.0, 0.0);
    let (distance, _) = sample_with_source(&geodesic, frame, start, start, &edge, 0.5).unwrap();
    let expected = (1.0_f64.next_up() - 1.0) * (std::f64::consts::PI / 360.0);
    assert!(distance > 0.0);
    assert!((distance / expected - 1.0).abs() < 1e-14);
}

#[test]
fn tiny_spherical_diagonal_refines_a_local_complete_bound() {
    let frame = GeographicFrame::crs84();
    let width = f64::from_bits(4096);
    let edge = ChartEdge::new(
        Point::new_raw_xy(width, 0.0),
        Point::new_raw_xy(0.0, width),
        frame,
    )
    .unwrap();
    let axis = 1e308;
    let geodesic = Geodesic::new(axis, 0.0);
    let expected = (width * axis) * (std::f64::consts::PI / 180.0) / 2.0_f64.sqrt();
    let result = point_curve_query(
        &geodesic,
        frame,
        Point::new_raw_xy(0.0, 0.0),
        &edge,
        0.0,
        PointEdgeQuery::Minimum {
            cutoff: f64::INFINITY,
        },
        GeodesicNumericalPolicy::new(axis),
        Some(expected * 0.001),
        &mut PointEdgeScratch::new(),
    )
    .unwrap();
    let PointEdgeQueryResult::Minimum(minimum) = result else {
        panic!("the diagonal has a finite minimum");
    };
    assert!(minimum.distance >= expected * (1.0 - 1e-12));
    assert!(minimum.distance <= expected * (1.0 + 0.001));
    assert!(minimum.lower_bound <= expected * (1.0 + 1e-12));
    assert!(minimum.lower_bound >= expected * (1.0 - 0.002));
}

#[test]
fn chart_section_keeps_the_exact_selected_midpoint() {
    let frame = GeographicFrame::crs84();
    let edge = ChartEdge::new(
        Point::new_raw_xy(0.0, 0.0),
        Point::new_raw_xy(1.0, 1.0),
        frame,
    )
    .unwrap();
    let section = ChartDistanceSection {
        edge: &edge,
        start: 0.1,
        end: 0.9,
        extent: 0.9 - 0.1,
    };
    let midpoint = section.exact_native_position(0.5).unwrap().unwrap();
    let parameter = crate::geometry::ExactDyadic::from_f64(0.1)
        .try_add(crate::geometry::ExactDyadic::from_f64(0.9))
        .unwrap()
        .try_product(&crate::geometry::ExactDyadic::from_f64(0.5))
        .unwrap();
    let expected = edge.exact_chart_position(&parameter).unwrap();
    assert_eq!(midpoint, expected);
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot execute native geographic construction")]
fn point_policy_follows_the_measuring_surface_without_an_explicit_sphere() {
    let frame = GeographicFrame::crs84();
    let spherical = metric(&Geodesic::new(1e6, 0.0), frame);
    let oblate = metric(&Geodesic::new(1e6, 1.0 / 300.0), frame);
    assert!(spherical.sphere.is_none());
    assert!(spherical.point_distance_policy(1.0).uses_local_sphere());
    assert!(!oblate.point_distance_policy(1.0).uses_local_sphere());
    assert!(spherical.point_distance_policy(1.0).backend_floor() < 1e-9);
    assert!(oblate.point_distance_policy(1.0).backend_floor() > 1e-6);
}

#[test]
fn requested_gap_keeps_the_point_bound_for_a_stationary_chart_edge() {
    let frame = GeographicFrame::crs84();
    let point = Point::new_raw_xy(30.0, 0.0);
    let edge = ChartEdge::new(point, point, frame).unwrap();
    let geodesic = Geodesic::new(7.0, 0.0);
    let result = point_curve_query(
        &geodesic,
        frame,
        Point::new_raw_xy(0.0, 0.0),
        &edge,
        0.0,
        PointEdgeQuery::Minimum {
            cutoff: f64::INFINITY,
        },
        GeodesicNumericalPolicy::new(7.0),
        Some(1e-6),
        &mut PointEdgeScratch::new(),
    )
    .unwrap();
    let PointEdgeQueryResult::Minimum(minimum) = result else {
        panic!("the stationary source point has a finite minimum");
    };
    let expected = 7.0 * std::f64::consts::PI / 6.0;
    assert!((minimum.distance - expected).abs() < 1e-12);
    assert!(minimum.lower_bound <= expected);
    assert!(expected - minimum.lower_bound <= expected * 2e-11);
}

#[test]
fn normal_section_keeps_distinct_nodes_with_equal_global_parameters() {
    let frame = GeographicFrame::crs84();
    let curve = NormalDistanceCurve::new(frame, [
        Point::new_raw_xy(-45.0, 0.0),
        Point::new_raw_xy(45.0, 0.0),
    ])
    .unwrap()
    .unwrap();
    let angle = 1e-15_f64.to_radians();
    let unit = Geodesic::new(1.0, 0.0);
    let section = NormalDistanceSection::new(
        &curve,
        [
            NormalSectionEndpoint::Projected {
                node: 0,
                ray: [1.0, 0.0, 0.0],
            },
            NormalSectionEndpoint::Projected {
                node: 1,
                ray: [angle.cos(), angle.sin(), 0.0],
            },
        ],
        [0.0, 1.0],
        &unit,
    )
    .unwrap();
    let radius = 1e17;
    let geodesic = Geodesic::new(radius, 0.0);
    let result = point_normal_section_query(
        &geodesic,
        Point::new_raw_xy(2e-15, 0.0),
        &section,
        PointEdgeQuery::Minimum {
            cutoff: f64::INFINITY,
        },
        GeodesicNumericalPolicy::new(radius),
        &mut PointEdgeScratch::new(),
    )
    .unwrap();
    let PointEdgeQueryResult::Minimum(minimum) = result else {
        panic!("the selected section has an attained minimum");
    };
    assert!((minimum.distance - radius * angle).abs() < 1e-6);
}

#[test]
fn projected_normal_section_admission_is_independent_of_physical_scale() {
    let frame = GeographicFrame::crs84();
    let curve = NormalDistanceCurve::new(frame, [
        Point::new_raw_xy(-45.0, 0.0),
        Point::new_raw_xy(45.0, 0.0),
    ])
    .unwrap()
    .unwrap();
    let angle = 20.0_f64.to_radians();
    for flattening in [0.0, 0.5] {
        let unit = Geodesic::new(1.0, flattening);
        let section = NormalDistanceSection::new(
            &curve,
            [
                NormalSectionEndpoint::Projected {
                    node: 0,
                    ray: [1.0, 0.0, 0.0],
                },
                NormalSectionEndpoint::Projected {
                    node: 1,
                    ray: [angle.cos(), angle.sin(), 0.0],
                },
            ],
            [0.0, 1.0],
            &unit,
        )
        .unwrap();
        for radius in [f64::from_bits(1), 1.0, f64::MAX] {
            let geodesic = Geodesic::new(radius, flattening);
            assert!(
                section.interior_is_selected(&geodesic, 0.5),
                "the middle of a twenty-degree section is selected: a={radius}, f={flattening}"
            );
            for parameter in [0.0, 1.0] {
                assert!(
                    !section.interior_is_selected(&geodesic, parameter),
                    "an unqualified endpoint remains outside the interior margin"
                );
            }
        }
    }
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot execute native PROJ FFI")]
fn whole_tiny_normal_section_keeps_its_physical_cover() {
    let frame = GeographicFrame::crs84();
    let source = [Point::new_raw_xy(0.0, 0.0), Point::new_raw_xy(1e-307, 0.0)];
    let curve = NormalDistanceCurve::new(frame, source).unwrap().unwrap();
    let unit = Geodesic::new(1.0, 0.0);
    let section = NormalDistanceSection::new(
        &curve,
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
        &unit,
    )
    .unwrap();
    let mut model = crate::crs::metric_model(Some("OGC:CRS84")).unwrap();
    let crate::crs::MetricModel::Geodesic { sphere, .. } = &mut model else {
        panic!("CRS84 supplies a geographic metric");
    };
    let radius = crate::crs::SphereRadius::new(1e308).unwrap();
    *sphere = Some(crate::crs::SelectedSphere::Radius(radius));
    let metric = crate::crs::GeodesicMetric::from_model(&model).unwrap();
    let (center, cover) = section.physical_patch_cover(&metric, [0.0, 1.0]).unwrap();
    let expected = (1e-307_f64 * 1e308) * (std::f64::consts::PI / 180.0) / 2.0;

    for point in source {
        let distance = crate::geometry::round_nonnegative_distance(
            spherical_point_distance_wide(frame, radius, center, point).unwrap(),
        )
        .unwrap();
        assert!(distance <= cover);
    }
    assert!(cover >= expected * (1.0 - 1e-12));
    assert!(cover <= expected * (1.0 + 1e-8));
}

#[test]
fn normal_section_retains_an_angle_below_binary64_range() {
    let frame = GeographicFrame::crs84();
    let width = f64::from_bits(1);
    let source = [Point::new_raw_xy(0.0, 0.0), Point::new_raw_xy(width, 0.0)];
    let curve = NormalDistanceCurve::new(frame, source).unwrap().unwrap();
    let unit = Geodesic::new(1.0, 0.0);
    let section = NormalDistanceSection::new(
        &curve,
        [
            NormalSectionEndpoint::Known {
                node: 0,
                parameter: 0.0,
            },
            NormalSectionEndpoint::Known {
                node: 0,
                parameter: 1.0,
            },
        ],
        [0.0, 1.0],
        &unit,
    )
    .unwrap();
    let bounds = section.bounds(&Geodesic::new(1e308, 0.0)).unwrap();
    let expected = (width * 1e308) * (std::f64::consts::PI / 180.0);
    assert!(bounds.speed >= expected * (1.0 - 1e-12));
    assert!(bounds.speed <= expected * (1.0 + 1e-12));
    assert!(!section.exact_angular_extent().is_zero());
}

#[test]
fn native_normal_positioning_does_not_inherit_original_parameter_qualification() {
    let frame = GeographicFrame::crs84();
    let source = [Point::new_raw_xy(0.0, 0.0), Point::new_raw_xy(1e-8, 0.0)];
    let curve = NormalDistanceCurve::new(frame, source).unwrap().unwrap();
    let unit = Geodesic::new(1.0, 0.0);
    let original = NormalDistanceSection::original(&curve, &unit).unwrap();
    assert!(original.source_endpoints().is_none());
    assert!(original.source_local_sampling());
    assert!(original.original_parameter(0.5).unwrap().is_some());

    let angle = 1e-8_f64.to_radians();
    let (sine, cosine) = angle.sin_cos();
    let native = NormalDistanceSection::native(
        &curve,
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
        [[1.0, 0.0, 0.0], [cosine, sine, 0.0]],
        &unit,
    )
    .unwrap();
    assert!(native.source_endpoints().is_some());
    assert!(!native.source_local_sampling());
    assert!(native.original_parameter(0.5).unwrap().is_none());
}

#[test]
fn native_normal_plane_bounds_retain_the_complement_near_its_normal() {
    let frame = GeographicFrame::crs84();
    let curve = NormalDistanceCurve::new(frame, [
        Point::new_raw_xy(0.0, 0.0),
        Point::new_raw_xy(1e-8, 0.0),
    ])
    .unwrap()
    .unwrap();
    let unit = Geodesic::new(1.0, 0.0);
    let section = NormalDistanceSection::native(
        &curve,
        [0.0, 1.0].map(|parameter| NormalSectionEndpoint::Known { node: 0, parameter }),
        [[0.0, 1.0, 0.0], [0.0, 0.0, 1.0]],
        &unit,
    )
    .unwrap();
    let longitude = 1e-7_f64;
    // The closest point of this YZ quarter circle is its equatorial endpoint.
    // acos/cross-angle conditioning must retain this small complement to π/2.
    let expected_angle = std::f64::consts::FRAC_PI_2 - longitude.to_radians();
    for radius in [1.0, 1e308] {
        let geodesic = Geodesic::new(radius, 0.0);
        let mut scratch = PointEdgeScratch::new();
        for (angle, within) in [
            (expected_angle + longitude.to_radians() * 0.5, true),
            (expected_angle - longitude.to_radians() * 0.5, false),
        ] {
            let result = point_curve_query(
                &geodesic,
                frame,
                Point::new_raw_xy(longitude, 0.0),
                &section,
                0.0,
                PointEdgeQuery::Dwithin {
                    limit: angle * radius,
                },
                GeodesicNumericalPolicy::new(radius),
                None,
                &mut scratch,
            )
            .unwrap();
            if within {
                assert!(matches!(result, PointEdgeQueryResult::Within { .. }));
            } else {
                assert!(matches!(result, PointEdgeQueryResult::Outside { .. }));
            }
        }
    }
}

#[test]
fn nonfinite_normal_gradients_still_sample_the_interval_midpoint() {
    let frame = GeographicFrame::crs84();
    let source = [
        Point::new_raw_xy(-100.0, -10.0),
        Point::new_raw_xy(100.0, 10.0),
    ];
    let curve = NormalDistanceCurve::new(frame, source).unwrap().unwrap();
    let geodesic = Geodesic::new(1e308, 0.0);
    let mut scratch = PointEdgeScratch::new();
    let result = point_curve_query(
        &geodesic,
        frame,
        Point::new_raw_xy(-180.0, 0.0),
        &curve,
        0.0,
        PointEdgeQuery::Nearest {
            cutoff: f64::INFINITY,
        },
        GeodesicNumericalPolicy::new(geodesic.a),
        None,
        &mut scratch,
    )
    .unwrap();
    let PointEdgeQueryResult::Minimum(minimum) = result else {
        panic!("the source midpoint attains the minimum");
    };
    assert_eq!(minimum.distance, 0.0);
    assert_eq!(minimum.origin, PointEdgeSampleOrigin::Interior);
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot execute native PROJ FFI")]
fn collapsed_normal_section_separates_interval_cover_from_sample_error() {
    let frame = GeographicFrame::crs84();
    let source = [Point::new_raw_xy(0.0, 0.0), Point::new_raw_xy(1e-322, 0.0)];
    let curve = NormalDistanceCurve::new(frame, source).unwrap().unwrap();
    let unit = Geodesic::new(1.0, 0.0);
    let section = NormalDistanceSection::new(
        &curve,
        [0.0, 1.0].map(|parameter| NormalSectionEndpoint::Known { node: 0, parameter }),
        [0.0, 1.0],
        &unit,
    )
    .unwrap();
    let mut model = crate::crs::metric_model(Some("OGC:CRS84")).unwrap();
    let crate::crs::MetricModel::Geodesic { sphere, .. } = &mut model else {
        panic!("CRS84 supplies a geographic metric");
    };
    let radius = crate::crs::SphereRadius::new(1e308).unwrap();
    *sphere = Some(crate::crs::SelectedSphere::Radius(radius));
    let metric = crate::crs::GeodesicMetric::from_model(&model).unwrap();
    let (middle, whole) = section.physical_patch_cover(&metric, [0.0, 1.0]).unwrap();
    assert_eq!(middle.x, 1e-322 * 0.5);
    let sample_error = section.physical_sample_error(&metric, 0.5).unwrap();
    assert!(sample_error < whole * 1e-10);
    let (_, partial) = section.physical_patch_cover(&metric, [0.25, 0.75]).unwrap();
    assert!(partial < whole * 0.51);
    let endpoint = section
        .physical_patch_sample(&metric, [0.0, f64::from_bits(1)])
        .unwrap();
    assert_eq!(endpoint.origin, PointEdgeSampleOrigin::Start);
    assert_eq!(endpoint.center.x, source[0].x);
    assert_eq!(endpoint.sample_error, 0.0);
    for point in source {
        let distance = crate::geometry::round_nonnegative_distance(
            spherical_point_distance_wide(frame, radius, middle, point).unwrap(),
        )
        .unwrap();
        assert!(distance <= whole);
    }
}

#[test]
fn retained_section_position_keeps_the_exact_original_source_clock() {
    let frame = GeographicFrame::crs84();
    let source = [
        Point::new_raw_axes(
            -10.0,
            0.0,
            crate::geometry::ZOrdinate(Some(7.0)),
            crate::geometry::MOrdinate(Some(11.0)),
        ),
        Point::new_raw_axes(
            10.0,
            0.0,
            crate::geometry::ZOrdinate(Some(13.0)),
            crate::geometry::MOrdinate(Some(19.0)),
        ),
    ];
    let curve = NormalDistanceCurve::new(frame, source).unwrap().unwrap();
    let unit = Geodesic::new(1.0, 0.02);
    let section = NormalDistanceSection::new(
        &curve,
        [
            NormalSectionEndpoint::Known {
                node: 0,
                parameter: 0.5,
            },
            NormalSectionEndpoint::Known {
                node: 1,
                parameter: 0.5_f64.next_up(),
            },
        ],
        [0.0, 1.0],
        &unit,
    )
    .unwrap();
    let original = section.original_parameter(0.5).unwrap().unwrap();
    assert_eq!(
        ExactRational::from_dyadic(original.clone())
            .round()
            .unwrap(),
        0.5
    );
    assert!(original.cmp(&ExactDyadic::from_f64(0.5)).is_gt());

    // The exact midpoint is half an ULP beyond 1/2: narrowing it first would
    // move this symmetric equatorial source to zero longitude.
    let expected = 20.0 * f64::EPSILON / 4.0;
    let native = section.source_point(0.5).unwrap();
    let geodetic = DistanceCurve::position(&section, 0.5).unwrap();
    for point in [
        native,
        geodetic,
        curve.sample_at_source_parameter(&original).unwrap().point,
    ] {
        approx::assert_relative_eq!(point.x, expected, epsilon = 0.0, max_relative = 1e-12);
        assert_eq!(point.y, 0.0);
    }
    assert_eq!(curve.source_point(&ExactDyadic::zero()).unwrap(), source[0]);
    assert_eq!(curve.source_point(&ExactDyadic::one()).unwrap(), source[1]);
}

#[test]
fn coordinate_only_section_position_preserves_accounted_sample_allowance() {
    let frame = GeographicFrame::crs84();
    let source = [
        Point::new_raw_axes(
            -30.0,
            20.0,
            crate::geometry::ZOrdinate(Some(5.0)),
            crate::geometry::MOrdinate(Some(11.0)),
        ),
        Point::new_raw_axes(
            30.0,
            50.0,
            crate::geometry::ZOrdinate(Some(7.0)),
            crate::geometry::MOrdinate(Some(13.0)),
        ),
    ];
    let curve = NormalDistanceCurve::new(frame, source).unwrap().unwrap();
    let unit = Geodesic::new(1.0, 0.02);
    let section = NormalDistanceSection::original(&curve, &unit).unwrap();
    let parameter = ExactDyadic::from_f64(0.25);
    let accounted = curve.sample_at_source_parameter(&parameter).unwrap();
    for (t, endpoint) in [(0.0, source[0]), (1.0, source[1])] {
        assert_eq!(section.source_point(t).unwrap(), endpoint);
        let sample = curve
            .sample_at_source_parameter(&ExactDyadic::from_f64(t))
            .unwrap();
        assert_eq!(sample.point, endpoint);
        assert!(sample.error_angle().unwrap().is_zero());
    }

    // Independently bisect the minor arc twice by normalizing the sum of
    // endpoint unit vectors (80 decimal places, rounded here to binary64).
    let reference = Point::new_raw_xy(-19.217_608_076_368_01, 29.927_965_934_813_81);
    // Latitude then longitude is a path to the reference; on the unit sphere
    // its angular length is at most |dlat| + |dlon|. Include the two rounded
    // reference components' half-ULPs (both have the same spacing).
    let angular_error = |point: Point| {
        assert!(point.z().is_none() && point.m().is_none());
        ((point.y - reference.y).abs()
            + (point.x - reference.x).abs()
            + (reference.y.next_up() - reference.y))
            .to_radians()
    };
    assert!(angular_error(accounted.point) <= accounted.error_angle().unwrap().round().unwrap());
    let surface = Geodesic::new(6_378_137.0, 0.02);
    let scale = surface.a / (1.0 - surface.f); // maximum oblate radius of curvature
    let physical_error = angular_error(section.source_point(0.25).unwrap()) * scale;
    assert!(physical_error <= section.sample_displacement_bound(&surface).unwrap());
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot execute native PROJ FFI")]
fn oblate_equator_patch_cover_uses_its_physical_path_length() {
    let frame = GeographicFrame::crs84();
    let source = [Point::new_raw_xy(-10.0, 0.0), Point::new_raw_xy(10.0, 0.0)];
    let curve = NormalDistanceCurve::new(frame, source).unwrap().unwrap();
    let unit = Geodesic::new(1.0, 0.02);
    let section = NormalDistanceSection::new(
        &curve,
        [0.0, 1.0].map(|parameter| NormalSectionEndpoint::Known { node: 0, parameter }),
        [0.0, 1.0],
        &unit,
    )
    .unwrap();
    let model =
        crate::crs::metric_model(Some("+proj=longlat +a=6378137 +rf=50 +type=crs")).unwrap();
    let metric = crate::crs::GeodesicMetric::from_model(&model).unwrap();
    let sample = section.physical_patch_sample(&metric, [0.0, 1.0]).unwrap();
    let expected = 6_378_137.0 * 10.0_f64.to_radians();
    assert!(sample.radius >= expected);
    assert!(sample.radius <= expected + sample.sample_error + 1e-6);
}

#[test]
fn native_section_does_not_inherit_the_original_equator() {
    let frame = GeographicFrame::crs84();
    let source = [Point::new_raw_xy(-10.0, 0.0), Point::new_raw_xy(10.0, 0.0)];
    let curve = NormalDistanceCurve::new(frame, source).unwrap().unwrap();
    let unit = Geodesic::new(1.0, 0.02);
    let original = NormalDistanceSection::original(&curve, &unit).unwrap();
    let endpoints = [
        NormalSectionEndpoint::Known {
            node: 0,
            parameter: 0.0,
        },
        NormalSectionEndpoint::Known {
            node: 1,
            parameter: 1.0,
        },
    ];
    let native =
        NormalDistanceSection::native(&curve, endpoints, [[1.0, 0.0, 0.0], [0.0, 0.0, 1.0]], &unit)
            .unwrap();
    assert!(original.is_original_equator());
    assert!(!native.is_original_equator());
}

#[test]
fn tiny_original_normal_samples_retain_native_separation() {
    let frame = GeographicFrame::crs84();
    let width = 1e-322;
    let radius = crate::crs::SphereRadius::new(1e308).unwrap();
    let source = [Point::new_raw_xy(0.0, 0.0), Point::new_raw_xy(width, 0.0)];
    let probe = Point::new_raw_xy(width * 0.5, width);
    let expected = (width * radius.get()).to_radians();
    let curve = NormalDistanceCurve::new(frame, source).unwrap().unwrap();
    let geodesic = Geodesic::new(radius.get(), 0.0);
    let result = point_normal_arc_query(
        &geodesic,
        probe,
        &curve,
        PointEdgeQuery::Minimum {
            cutoff: f64::INFINITY,
        },
        GeodesicNumericalPolicy::new(radius.get()),
        &mut PointEdgeScratch::new(),
    )
    .unwrap();
    let PointEdgeQueryResult::Minimum(minimum) = result else {
        panic!("the original arc has a finite minimum");
    };
    assert!((minimum.distance / expected - 1.0).abs() < 1e-6);
    assert!(minimum.lower_bound <= expected);

    for (limit, within) in [(expected * 0.5, false), (expected * 2.0, true)] {
        let result = point_normal_arc_query(
            &geodesic,
            probe,
            &curve,
            PointEdgeQuery::Dwithin { limit },
            GeodesicNumericalPolicy::new(radius.get()),
            &mut PointEdgeScratch::new(),
        )
        .unwrap();
        if within {
            assert!(matches!(result, PointEdgeQueryResult::Within { .. }));
        } else {
            assert!(matches!(result, PointEdgeQueryResult::Outside { .. }));
        }
    }

    let unit = Geodesic::new(1.0, 0.0);
    let threshold = point_normal_arc_query(
        &unit,
        probe,
        &curve,
        PointEdgeQuery::Dwithin { limit: 0.0 },
        GeodesicNumericalPolicy::new(1.0),
        &mut PointEdgeScratch::new(),
    )
    .unwrap();
    assert!(!matches!(
        threshold,
        PointEdgeQueryResult::Within { .. } | PointEdgeQueryResult::Contact
    ));
}

#[test]
fn whole_tiny_normal_arc_can_be_measured_before_section_narrowing() {
    let frame = GeographicFrame::crs84();
    let width = f64::from_bits(1);
    let source = [Point::new_raw_xy(0.0, 0.0), Point::new_raw_xy(width, 0.0)];
    let curve = NormalDistanceCurve::new(frame, source).unwrap().unwrap();
    let endpoints = [
        NormalSectionEndpoint::Known {
            node: 0,
            parameter: 0.0,
        },
        NormalSectionEndpoint::Known {
            node: 1,
            parameter: 1.0,
        },
    ];
    let retained = curve.whole_selected_source(endpoints, [0.0, 1.0]).unwrap();
    let radius = crate::crs::SphereRadius::new(1e308).unwrap();
    let distance =
        spherical_point_arc_distance(frame, radius, Point::new_raw_xy(0.0, width), retained)
            .unwrap();
    let expected = (width * 1e308) * (std::f64::consts::PI / 180.0);
    assert!(distance > 0.0);
    assert!((distance / expected - 1.0).abs() < 1e-12);
    assert!(curve.whole_selected_source(endpoints, [0.0, 0.5]).is_none());
}

#[test]
fn normal_curve_uses_short_endpoint_tails_without_a_whole_arc_local_allowance() {
    let frame = GeographicFrame::crs84();
    let source = [Point::new_raw_xy(0.0, 0.0), Point::new_raw_xy(90.0, 45.0)];
    let curve = NormalDistanceCurve::new(frame, source).unwrap().unwrap();
    let point = curve.point_at_parameter(1e-300).unwrap();
    let expected = 90.0 * 1e-300 / std::f64::consts::SQRT_2;
    approx::assert_relative_eq!(point.x, expected, epsilon = 0.0, max_relative = 1e-12);
    approx::assert_relative_eq!(point.y, expected, epsilon = 0.0, max_relative = 1e-12);
    assert!(matches!(curve.native_sampling(), NativeSampling::Numerical));
}

#[test]
fn section_unit_tangent_survives_physical_speed_underflow_and_selected_flattening() {
    let frame = GeographicFrame::crs84();
    let tiny = f64::from_bits(1);
    let source = [Point::new_raw_xy(0.0, 0.0), Point::new_raw_xy(tiny, tiny)];
    let curve = NormalDistanceCurve::new(frame, source).unwrap().unwrap();
    let unit = Geodesic::new(1.0, 0.0);
    let section = NormalDistanceSection::original(&curve, &unit).unwrap();
    let point = section.source_point(0.5).unwrap();
    for flattening in [0.0, 0.5] {
        let metric =
            crate::crs::GeodesicMetric::from_retained("OGC:CRS84", frame, 1.0, flattening, None)
                .unwrap();
        assert_eq!(
            section.differential(0.5, &metric.geodesic).unwrap().speed,
            0.0
        );
        let [east, north] = section.tangent_at(&metric, 0.5, point).unwrap();
        let ratio = 1.0 - flattening;
        let north_scale = ratio * ratio;
        let norm = 1.0_f64.hypot(north_scale);
        approx::assert_abs_diff_eq!(east, 1.0 / norm, epsilon = 1e-12);
        approx::assert_abs_diff_eq!(north, north_scale / norm, epsilon = 1e-12);
    }
    assert!(
        NormalDistanceCurve::new(frame, [source[0]; 2])
            .unwrap()
            .is_none()
    );
}

#[test]
fn section_unit_tangent_uses_actual_native_geometry_despite_known_recipient_metadata() {
    let frame = GeographicFrame::crs84();
    let curve = NormalDistanceCurve::new(frame, [
        Point::new_raw_xy(0.0, 0.0),
        Point::new_raw_xy(90.0, 0.0),
    ])
    .unwrap()
    .unwrap();
    let unit = Geodesic::new(1.0, 0.0);
    let endpoints = [
        NormalSectionEndpoint::Known {
            node: 0,
            parameter: 0.0,
        },
        NormalSectionEndpoint::Known {
            node: 1,
            parameter: 1.0,
        },
    ];
    let section =
        NormalDistanceSection::native(&curve, endpoints, [[0.0, 1.0, 0.0], [0.0, 0.0, 1.0]], &unit)
            .unwrap();
    let metric =
        crate::crs::GeodesicMetric::from_retained("OGC:CRS84", frame, 1.0, 0.0, None).unwrap();
    let [east, north] = section
        .tangent_at(&metric, 0.0, Point::new_raw_xy(90.0, 0.0))
        .unwrap();
    approx::assert_abs_diff_eq!(east, 0.0, epsilon = 1e-12);
    approx::assert_abs_diff_eq!(north, 1.0, epsilon = 1e-12);
}

#[test]
fn section_unit_tangent_retains_actual_pole_longitude_gauges_and_direction() {
    let frame = GeographicFrame::crs84();
    let source = [Point::new_raw_xy(40.0, 90.0), Point::new_raw_xy(100.0, 0.0)];
    let metric =
        crate::crs::GeodesicMetric::from_retained("OGC:CRS84", frame, 1e308, 0.5, None).unwrap();
    let unit = Geodesic::new(1.0, 0.5);
    for reverse in [false, true] {
        let source = if reverse {
            [source[1], source[0]]
        } else {
            source
        };
        let curve = NormalDistanceCurve::new(frame, source).unwrap().unwrap();
        let section = NormalDistanceSection::original(&curve, &unit).unwrap();
        let parameter = if reverse { 1.0 } else { 0.0 };
        let sign = if reverse { -1.0 } else { 1.0 };
        for (longitude, azimuth) in [(40.0, 120.0_f64), (100.0, 180.0_f64)] {
            let [east, north] = section
                .tangent_at(&metric, parameter, Point::new_raw_xy(longitude, 90.0))
                .unwrap();
            let (expected_east, expected_north) = azimuth.to_radians().sin_cos();
            approx::assert_abs_diff_eq!(east, sign * expected_east, epsilon = 1e-12);
            approx::assert_abs_diff_eq!(north, sign * expected_north, epsilon = 1e-12);
        }
    }
}

#[test]
fn normal_continuation_uses_signed_angle_without_a_source_extent_ratio() {
    let unit =
        crate::geographic::AngularFactor::try_new("angle", std::f64::consts::PI / 180.0).unwrap();
    let shifted = GeographicFrame::try_new(unit, unit, 20.0_f64.to_radians()).unwrap();
    for frame in [GeographicFrame::crs84(), shifted] {
        let metric =
            crate::crs::GeodesicMetric::from_retained("OGC:CRS84", frame, 1e308, 0.0, None)
                .unwrap();
        for extent in [10.0, 1e-322] {
            let curve = NormalDistanceCurve::new(frame, [
                Point::new_raw_xy(0.0, 0.0),
                Point::new_raw_xy(extent, 0.0),
            ])
            .unwrap()
            .unwrap();
            for from_end in [false, true] {
                for angle in [-0.5_f64, 0.5] {
                    let result = curve
                        .sample_continuation(&metric, from_end, &ExactDyadic::from_f64(angle))
                        .unwrap();
                    let origin = if from_end { extent } else { 0.0 };
                    approx::assert_abs_diff_eq!(
                        result.sample.point.x,
                        origin + angle.to_degrees(),
                        epsilon = 1e-12
                    );
                    approx::assert_abs_diff_eq!(result.sample.point.y, 0.0, epsilon = 1e-12);
                    approx::assert_abs_diff_eq!(result.tangent[0], 1.0, epsilon = 1e-12);
                    approx::assert_abs_diff_eq!(result.tangent[1], 0.0, epsilon = 1e-12);
                }
            }
        }
    }
}

#[test]
fn normal_continuation_retains_subnormal_phase_and_unit_physical_tangent() {
    let frame = GeographicFrame::crs84();
    let tiny = f64::from_bits(1);
    let source = [
        Point::new_raw_axes(
            0.0,
            0.0,
            crate::geometry::ZOrdinate(Some(7.0)),
            crate::geometry::MOrdinate(Some(11.0)),
        ),
        Point::new_raw_axes(
            tiny,
            tiny,
            crate::geometry::ZOrdinate(Some(13.0)),
            crate::geometry::MOrdinate(Some(19.0)),
        ),
    ];
    let curve = NormalDistanceCurve::new(frame, source).unwrap().unwrap();
    let angle = ExactDyadic::from_f64(tiny)
        .try_product(&ExactDyadic::from_f64(frame.longitude().radians_per_unit()))
        .unwrap();
    assert!(!angle.is_zero());
    assert_eq!(
        ExactRational::from_dyadic(angle.clone()).round().unwrap(),
        0.0
    );
    for flattening in [0.0, 0.5] {
        let metric =
            crate::crs::GeodesicMetric::from_retained("OGC:CRS84", frame, 1.0, flattening, None)
                .unwrap();
        assert_eq!(
            curve.differential(0.0, &metric.geodesic).unwrap().speed,
            0.0
        );
        for sign in [-1.0, 1.0] {
            let result = curve
                .sample_continuation(
                    &metric,
                    false,
                    &angle.try_product(&ExactDyadic::from_f64(sign)).unwrap(),
                )
                .unwrap();
            assert!(sign * result.sample.point.x > 0.0);
            assert!(sign * result.sample.point.y > 0.0);
            let north_scale = (1.0 - flattening) * (1.0 - flattening);
            let norm = 1.0_f64.hypot(north_scale);
            approx::assert_abs_diff_eq!(result.tangent[0], 1.0 / norm, epsilon = 1e-12);
            approx::assert_abs_diff_eq!(result.tangent[1], north_scale / norm, epsilon = 1e-12);
            approx::assert_abs_diff_eq!(
                result.speed_per_axis,
                norm * std::f64::consts::FRAC_1_SQRT_2,
                epsilon = 1e-12
            );
            let curvature_sign = result
                .curvature_times_axis
                .try_cmp(&ExactRational::zero())
                .unwrap();
            if flattening > 0.0 {
                assert_eq!(curvature_sign, sign.total_cmp(&0.0));
            } else {
                assert!(curvature_sign.is_eq());
            }
        }
        let endpoint = curve
            .sample_continuation(&metric, true, &ExactDyadic::zero())
            .unwrap();
        assert_eq!(endpoint.sample.point, source[1].to_xy());
        assert!(endpoint.sample.point.z().is_none());
        assert!(endpoint.sample.point.m().is_none());
    }
}

#[test]
fn normal_continuation_preserves_endpoint_and_published_pole_gauges() {
    let frame = GeographicFrame::crs84();
    let source = [
        Point::new_raw_axes(
            40.0,
            90.0,
            crate::geometry::ZOrdinate(Some(3.0)),
            crate::geometry::MOrdinate(Some(7.0)),
        ),
        Point::new_raw_xy(100.0, 0.0),
    ];
    let metric =
        crate::crs::GeodesicMetric::from_retained("OGC:CRS84", frame, 1e308, 0.5, None).unwrap();
    for reverse in [false, true] {
        let source = if reverse {
            [source[1], source[0]]
        } else {
            source
        };
        let curve = NormalDistanceCurve::new(frame, source).unwrap().unwrap();
        let zero = curve
            .sample_continuation(&metric, reverse, &ExactDyadic::zero())
            .unwrap();
        assert_eq!(zero.sample.point, Point::new_raw_xy(40.0, 90.0));
        approx::assert_abs_diff_eq!(zero.speed_per_axis, 2.0, epsilon = 1e-12);
        assert!(zero.curvature_times_axis.is_zero());
        let (east, north) = 120.0_f64.to_radians().sin_cos();
        let orientation = if reverse { -1.0 } else { 1.0 };
        approx::assert_abs_diff_eq!(zero.tangent[0], orientation * east, epsilon = 1e-12);
        approx::assert_abs_diff_eq!(zero.tangent[1], orientation * north, epsilon = 1e-12);
        for sign in [-1.0, 1.0] {
            let sample = curve
                .sample_continuation(&metric, reverse, &ExactDyadic::from_f64(sign * 1e-300))
                .unwrap();
            let longitude = if sign * orientation > 0.0 {
                100.0
            } else {
                -80.0
            };
            approx::assert_abs_diff_eq!(sample.sample.point.x, longitude, epsilon = 1e-12);
            assert_eq!(sample.sample.point.y, 90.0);
            assert!(sample.sample.point.z().is_none() && sample.sample.point.m().is_none());
            approx::assert_abs_diff_eq!(sample.speed_per_axis, 2.0, epsilon = 1e-12);
            assert!(sample.curvature_times_axis.is_zero());
            approx::assert_abs_diff_eq!(sample.tangent[0], 0.0, epsilon = 1e-12);
            approx::assert_abs_diff_eq!(sample.tangent[1], -sign, epsilon = 1e-12);
        }
    }
}

#[rstest::rstest]
fn normal_continuation_from_a_nonpolar_site_retains_the_meridian_plane(
    #[values(false, true)] from_end: bool,
) {
    let frame = GeographicFrame::crs84();
    let metric =
        crate::crs::GeodesicMetric::from_retained("OGC:CRS84", frame, 1.0, 0.5, None).unwrap();
    // The pole's written longitude is only its EN gauge. From the equator
    // this arc follows 100 degrees, with zero signed geodesic curvature.
    let equator = Point::new_raw_xy(100.0, 0.0);
    let pole = Point::new_raw_xy(40.0, 90.0);
    let source = if from_end {
        [pole, equator]
    } else {
        [equator, pole]
    };
    let curve = NormalDistanceCurve::new(frame, source).unwrap().unwrap();
    let orientation = if from_end { -1.0 } else { 1.0 };
    for phase in [-0.1, 0.1] {
        let sample = curve
            .sample_continuation(&metric, from_end, &ExactDyadic::from_f64(phase))
            .unwrap();
        assert!(sample.curvature_times_axis.is_zero());
        approx::assert_abs_diff_eq!(sample.sample.point.x, 100.0, epsilon = 1e-12);
        approx::assert_abs_diff_eq!(
            sample.sample.point.y,
            orientation * phase.to_degrees(),
            epsilon = 1e-12
        );
        approx::assert_abs_diff_eq!(sample.tangent[0], 0.0, epsilon = 1e-12);
        approx::assert_abs_diff_eq!(sample.tangent[1], orientation, epsilon = 1e-12);
    }
}

#[rstest::rstest]
fn normal_continuation_one_ulp_off_the_pole_reverses_signed_curvature(
    #[values(false, true)] from_end: bool,
) {
    let frame = GeographicFrame::crs84();
    let metric =
        crate::crs::GeodesicMetric::from_retained("OGC:CRS84", frame, 1.0, 0.5, None).unwrap();
    let equator = Point::new_raw_xy(100.0, 0.0);
    let other = Point::new_raw_xy(40.0, 90.0_f64.next_down());
    let source = if from_end {
        [other, equator]
    } else {
        [equator, other]
    };
    let curve = NormalDistanceCurve::new(frame, source).unwrap().unwrap();
    // At the same station south of the equator, n_z < 0. Departing the
    // equator towards the nearly polar endpoint heads west (p_z < 0).
    // Reversing the original source negates p_z and thus the curvature.
    let phase = if from_end { 0.1 } else { -0.1 };
    let sample = curve
        .sample_continuation(&metric, from_end, &ExactDyadic::from_f64(phase))
        .unwrap();
    assert_eq!(
        sample
            .curvature_times_axis
            .try_cmp(&ExactRational::zero())
            .unwrap(),
        (-phase).total_cmp(&0.0)
    );
}

#[test]
fn normal_continuation_signed_curvature_has_original_phase_and_axis_units() {
    let frame = GeographicFrame::crs84();
    for (extent, end_latitude) in [(90.0, 0.0), (f64::from_bits(1), 45.0)] {
        let source = [
            Point::new_raw_xy(0.0, 45.0),
            Point::new_raw_xy(extent, end_latitude),
        ];
        for reverse in [false, true] {
            let source = if reverse {
                [source[1], source[0]]
            } else {
                source
            };
            let curve = NormalDistanceCurve::new(frame, source).unwrap().unwrap();
            for axis in [f64::from_bits(1), 1.0, 1e308] {
                for flattening in [0.0, 0.5] {
                    let metric = crate::crs::GeodesicMetric::from_retained(
                        "OGC:CRS84",
                        frame,
                        axis,
                        flattening,
                        None,
                    )
                    .unwrap();
                    let sample = curve
                        .sample_continuation(&metric, reverse, &ExactDyadic::zero())
                        .unwrap();
                    let ratio = 1.0 - flattening;
                    let h = f64::midpoint(1.0, ratio * ratio);
                    // At 45 degrees with an eastward sphere tangent, speed/a=N/a.
                    // The northward acceleration is (N-M)tan(45), giving a*k.
                    let speed = 1.0 / h.sqrt();
                    let orientation = if reverse { -1.0 } else { 1.0 };
                    let curvature =
                        orientation * flattening * (2.0 - flattening) / (2.0 * h.sqrt());
                    approx::assert_abs_diff_eq!(sample.speed_per_axis, speed, epsilon = 1e-12);
                    approx::assert_abs_diff_eq!(
                        sample.curvature_times_axis.round().unwrap(),
                        curvature,
                        epsilon = 1e-12
                    );
                }
            }
        }
    }
}

#[test]
fn normal_continuation_curvature_matches_the_unit_quadric_section() {
    let frame = GeographicFrame::crs84();
    let curve = NormalDistanceCurve::new(frame, [
        Point::new_raw_xy(0.0, 45.0),
        Point::new_raw_xy(90.0, 0.0),
    ])
    .unwrap()
    .unwrap();
    let metric =
        crate::crs::GeodesicMetric::from_retained("OGC:CRS84", frame, 7.0, 0.5, None).unwrap();
    let station = 0.3_f64;
    let sample = curve
        .sample_continuation(&metric, false, &ExactDyadic::from_f64(station))
        .unwrap();
    let position = |angle: f64| {
        let normal = [
            std::f64::consts::FRAC_1_SQRT_2 * angle.cos(),
            angle.sin(),
            std::f64::consts::FRAC_1_SQRT_2 * angle.cos(),
        ];
        let denominator =
            (normal[0] * normal[0] + normal[1] * normal[1] + 0.25 * normal[2] * normal[2]).sqrt();
        [
            normal[0] / denominator,
            normal[1] / denominator,
            0.25 * normal[2] / denominator,
        ]
    };
    let step = 1e-4;
    let before = position(station - step);
    let center = position(station);
    let after = position(station + step);
    let velocity: [f64; 3] =
        std::array::from_fn(|axis| (after[axis] - before[axis]) / (2.0 * step));
    let acceleration: [f64; 3] = std::array::from_fn(|axis| {
        (after[axis] - 2.0 * center[axis] + before[axis]) / (step * step)
    });
    let [vx, vy, vz] = velocity;
    let [ax, ay, az] = acceleration;
    let cross = [vy * az - vz * ay, vz * ax - vx * az, vx * ay - vy * ax];
    let normal = [
        std::f64::consts::FRAC_1_SQRT_2 * station.cos(),
        station.sin(),
        std::f64::consts::FRAC_1_SQRT_2 * station.cos(),
    ];
    let speed = vx.hypot(vy).hypot(vz);
    let curvature = normal
        .into_iter()
        .zip(cross)
        .map(|(n, cross)| n * cross)
        .sum::<f64>()
        / (speed * speed * speed);
    // Central-difference errors scale as step² and epsilon/step² on this
    // smooth unit-axis section; 1e-6 covers both without using physical axis.
    approx::assert_abs_diff_eq!(sample.speed_per_axis, speed, epsilon = 1e-6);
    approx::assert_abs_diff_eq!(
        sample.curvature_times_axis.round().unwrap(),
        curvature,
        epsilon = 1e-6
    );
}

#[test]
fn normal_continuation_curvature_retains_vertical_scale_before_flattening() {
    let frame = GeographicFrame::crs84();
    let curve = NormalDistanceCurve::new(frame, [
        Point::new_raw_xy(0.0, f64::from_bits(1)),
        Point::new_raw_xy(1e-32, 1.0),
    ])
    .unwrap()
    .unwrap();
    let metric = crate::crs::GeodesicMetric::from_retained(
        "OGC:CRS84",
        frame,
        1.0,
        1.0 - f64::EPSILON,
        None,
    )
    .unwrap();
    let sample = curve
        .sample_continuation(&metric, false, &ExactDyadic::zero())
        .unwrap();
    assert!(sample.speed_per_axis > 0.0);
    // The native latitude's standalone radian value underflows, but the
    // selected flattening amplifies its curvature into the binary64 range.
    assert_eq!(f64::from_bits(1).to_radians(), 0.0);
    let curvature = sample.curvature_times_axis.round().unwrap();
    assert!(curvature.is_finite() && curvature > 0.0);
}

#[test]
fn long_original_projection_keeps_its_actual_local_footprint() {
    let frame = GeographicFrame::crs84();
    let width = 1e-322;
    let radius = crate::crs::SphereRadius::new(1e308).unwrap();
    for (source, probe, expected) in [
        (
            [Point::new_raw_xy(0.0, 0.0), Point::new_raw_xy(179.0, 0.0)],
            Point::new_raw_xy(width, width),
            Point::new_raw_xy(width, 0.0),
        ),
        (
            [Point::new_raw_xy(0.0, 0.0), Point::new_raw_xy(180.0, width)],
            Point::new_raw_xy(width, width),
            Point::new_raw_xy(0.0, width),
        ),
        (
            [Point::new_raw_xy(0.0, 0.0), Point::new_raw_xy(179.0, 1.0)],
            Point::new_raw_xy(width, 2.0 * width),
            Point::new_raw_xy(1.5 * width, 1.5 * width),
        ),
    ] {
        let curve = NormalDistanceCurve::new(frame, source).unwrap().unwrap();
        let (distance, foot) = curve.spherical_foot(radius, probe).unwrap().unwrap();
        assert!(distance > 0.0);
        assert_eq!(foot.sample.point, expected);
        let physical_approximation = foot
            .sample
            .approximation_angle
            .try_product(&ExactRational::from_f64(1e308))
            .unwrap()
            .round()
            .unwrap();
        // Source-relative planes retain their original small components,
        // including near antipodes. Only the actual probe/foot footprint
        // supplies local placement error.
        assert!(physical_approximation < distance * 1e-10);
        let physical_error = foot
            .sample
            .error_angle()
            .unwrap()
            .try_product(&ExactRational::from_f64(1e308))
            .unwrap()
            .round()
            .unwrap();
        // Native publication may move both coordinates by half a minimum
        // subnormal. That full spacing remains below a quarter of clearance.
        assert!(physical_error < distance * 0.25);
    }
}

#[test]
fn original_spherical_projection_respects_conditioning_and_native_position_scope() {
    let frame = GeographicFrame::crs84();
    let source = [
        Point::new_raw_xy(-45.0, 30.0),
        Point::new_raw_xy(45.0, 30.0),
    ];
    let curve = NormalDistanceCurve::new(frame, source).unwrap().unwrap();
    let unit = Geodesic::new(1.0, 0.0);
    let radius = crate::crs::SphereRadius::new(7.0).unwrap();
    let probe = Point::new_raw_xy(0.0, 90.0);
    let endpoints = |first, last| {
        [
            NormalSectionEndpoint::Known {
                node: 0,
                parameter: first,
            },
            NormalSectionEndpoint::Known {
                node: 1,
                parameter: last,
            },
        ]
    };
    let included =
        NormalDistanceSection::new(&curve, endpoints(0.25, 0.75), [0.0, 1.0], &unit).unwrap();
    let (_, foot) = included
        .original_spherical_foot(radius, probe, [0.0, 1.0])
        .unwrap()
        .unwrap();
    approx::assert_abs_diff_eq!(foot.parameter.round().unwrap(), 0.5, epsilon = 1e-13);
    assert!(
        included
            .original_spherical_foot(radius, probe, [0.0, 0.25])
            .unwrap()
            .is_none()
    );
    assert!(
        included
            .original_spherical_foot(radius, probe, [0.0, 0.125])
            .unwrap()
            .is_none()
    );
    let excluded =
        NormalDistanceSection::new(&curve, endpoints(0.125, 0.25), [0.0, 1.0], &unit).unwrap();
    assert!(
        excluded
            .original_spherical_foot(radius, probe, [0.0, 1.0])
            .unwrap()
            .is_none()
    );
    let native = NormalDistanceSection::native(
        &curve,
        endpoints(0.25, 0.75),
        [[1.0, 0.0, 0.0], [0.0, 1.0, 0.0]],
        &unit,
    )
    .unwrap();
    assert!(
        native
            .original_spherical_foot(radius, probe, [0.0, 1.0])
            .unwrap()
            .is_none()
    );
}

#[test]
fn normal_source_tangents_use_the_sample_longitude_frame_at_a_pole() {
    let frame = GeographicFrame::crs84();
    let geodesic = Geodesic::new(1.0, 0.0);
    for at_end in [false, true] {
        let mut source = [Point::new_raw_xy(40.0, 90.0), Point::new_raw_xy(100.0, 0.0)];
        if at_end {
            source.reverse();
        }
        let parameter = if at_end { 1.0 } else { 0.0 };
        let curve = NormalDistanceCurve::new(frame, source).unwrap().unwrap();
        let section = NormalDistanceSection::original(&curve, &geodesic).unwrap();
        let expected = if at_end { -60.0_f64 } else { 120.0_f64 }.to_radians();
        for differential in [
            curve.differential(parameter, &geodesic).unwrap(),
            section.differential(parameter, &geodesic).unwrap(),
        ] {
            approx::assert_abs_diff_eq!(differential.azimuth, expected, epsilon = 1e-12);
            approx::assert_relative_eq!(
                differential.speed,
                std::f64::consts::FRAC_PI_2,
                max_relative = 1e-12,
            );
        }
    }
}

#[test]
fn normal_short_arc_speed_scales_before_a_polar_radius_overflows() {
    let frame = GeographicFrame::crs84();
    let geodesic = Geodesic::new(1e308, 0.5);
    let near_pole = 90.0_f64.next_down();
    let source = [
        Point::new_raw_xy(0.0, near_pole),
        Point::new_raw_xy(0.0, 90.0),
    ];
    let curve = NormalDistanceCurve::new(frame, source).unwrap().unwrap();
    let differential = curve.differential(0.5, &geodesic).unwrap();
    let expected = ((90.0 - near_pole).to_radians() * 1e308) / 0.5;
    assert!(differential.speed.is_finite());
    approx::assert_relative_eq!(differential.speed, expected, max_relative = 1e-12);
}

#[test]
fn normal_arc_pole_query_finds_the_interior_latitude_maximum() {
    let frame = GeographicFrame::crs84();
    let metric = metric(&Geodesic::new(7.0, 0.0), frame);
    let source = [Point::new_raw_xy(0.0, 30.0), Point::new_raw_xy(90.0, 30.0)];
    let curve = NormalDistanceCurve::new(frame, source).unwrap().unwrap();
    let point = Point::new_raw_xy(0.0, 90.0);
    let expected = 7.0 * (std::f64::consts::FRAC_PI_2 - (2.0_f64 / 3.0).sqrt().atan());
    let mut scratch = PointEdgeScratch::new();
    let result = metric
        .point_normal_arc_query(
            point,
            &curve,
            PointEdgeQuery::Nearest {
                cutoff: f64::INFINITY,
            },
            &mut scratch,
        )
        .unwrap();
    let PointEdgeQueryResult::Minimum(minimum) = result else {
        panic!("a normal arc has an attained nearest point");
    };
    assert!((minimum.distance - expected).abs() < 1.0e-9);
    assert!((minimum.parameter - 0.5).abs() < 1.0e-7);
    let witness = curve.point_at_parameter(minimum.parameter).unwrap();
    assert!((witness.y - (2.0_f64 / 3.0).sqrt().atan().to_degrees()).abs() < 1.0e-7);
    assert!((witness.x - 45.0).abs() < 1.0e-5);
    let within = metric
        .point_normal_arc_query(
            point,
            &curve,
            PointEdgeQuery::Dwithin {
                limit: expected + 0.01,
            },
            &mut scratch,
        )
        .unwrap();
    assert!(matches!(within, PointEdgeQueryResult::Within { .. }));
}

#[rstest::rstest]
#[case::short_equatorial_interior("short equatorial interior", Point::new_raw_xy(0.0, 0.001), Point::new_raw_xy(-0.005, 0.0), Point::new_raw_xy(0.005, 0.0), 0.4..=0.6)]
#[case::start_endpoint("start endpoint", Point::new_raw_xy(-3.0, 1.0), Point::new_raw_xy(0.0, 0.0), Point::new_raw_xy(2.0, 0.0), 0.0..=0.0)]
#[case::end_endpoint("end endpoint", Point::new_raw_xy(3.0, 1.0), Point::new_raw_xy(0.0, 0.0), Point::new_raw_xy(2.0, 0.0), 1.0..=1.0)]
#[case::long_oblique_interior("long oblique interior", Point::new_raw_xy(30.0, 22.0), Point::new_raw_xy(-70.0, 10.0), Point::new_raw_xy(80.0, 55.0), 0.01..=0.99)]
#[case::seam_interior("seam interior", Point::new_raw_xy(180.0, 20.0), Point::new_raw_xy(175.0, 10.0), Point::new_raw_xy(-175.0, 10.0), 0.4..=0.6)]
fn point_edge_fixed_minima_agree_with_dense_karney_and_golden_oracle(
    #[case] name: &'static str,
    #[case] point: Point,
    #[case] start: Point,
    #[case] end: Point,
    #[case] parameter_range: std::ops::RangeInclusive<f64>,
) {
    let frame = GeographicFrame::crs84();
    let metric = metric(&Geodesic::wgs84(), frame);

    let edge = metric.chart_edge(start, end).expect("admitted fixed edge");
    let actual = point_edge_minimum(&metric, point, start, end);
    let expected = dense_oracle(&metric, point, &edge);
    let gap = 4.0e-11 * metric.geodesic.a;
    assert!(
        actual.distance >= expected - metric.geodesic_numerical_policy().evaluation_allowance(2.0),
        "{name}: attained {} below oracle {expected}",
        actual.distance
    );
    assert!(
        actual.distance <= expected + gap,
        "{name}: attained {} exceeds oracle {expected} by more than {gap}",
        actual.distance
    );
    assert!(
        parameter_range.contains(&actual.parameter),
        "{name}: t={}",
        actual.parameter
    );
    assert!(
        !actual.budget_exhausted,
        "{name}: exhausted the 128-evaluation minimum budget"
    );
}
#[test]
fn near_antipodal_short_edge_uses_the_lipschitz_fallback() {
    let frame = GeographicFrame::crs84();
    let metric = metric(&Geodesic::wgs84(), frame);
    let point = Point::new_raw_xy(179.999, 0.001);
    let start = Point::new_raw_xy(0.0, 0.0);
    let end = Point::new_raw_xy(1.0e-10, 0.0);
    let edge = metric.chart_edge(start, end).unwrap();
    let minimum = point_edge_minimum(&metric, point, start, end);
    assert!(
        curvature_hessian_bound(&metric.geodesic, minimum.distance, minimum.distance).is_infinite()
    );
    let oracle = dense_oracle(&metric, point, &edge);
    assert!((minimum.distance - oracle).abs() <= 4.0e-11 * metric.geodesic.a);
    assert!(!minimum.budget_exhausted);
    assert!(minimum.evaluations <= MAX_POINT_EDGE_MINIMUM_EVALUATIONS);
}
#[test]
fn chart_parameter_trial_closes_the_near_edge_station_counterexample() {
    let frame = GeographicFrame::crs84();
    let metric = metric(&Geodesic::wgs84(), frame);
    let start = Point::new_raw_xy(0.0, 10.0);
    let end = Point::new_raw_xy(120.0, 60.0);
    // Independent 60-digit mpmath arclength inversion of the WGS 84 chart
    // edge gives station 6,004,860.750429569 m at this represented query.
    let point = Point::new_raw_xy(53.074_630_350_026_74, 32.114_429_312_511_14);
    let target_station = 6_004_860.750_429_569;

    let edge = metric.chart_edge(start, end).expect("admitted chart edge");
    let PointEdgeQueryResult::Minimum(minimum) = metric
        .point_edge_query(
            point,
            &edge,
            0.0,
            PointEdgeQuery::Locate {
                cutoff: f64::INFINITY,
            },
            &mut PointEdgeScratch::default(),
        )
        .expect("station minimum")
    else {
        panic!("unbounded station query must return a minimum");
    };
    let with_station = metric
        .chart_edge_length_to(&edge, minimum.parameter)
        .expect("trial station");

    // The precomputed allowance is 30.704 ns: two 4-epsilon length
    // inversions, a four-ULP physical coordinate envelope, four ULPs of
    // parameter propagated by the sampled edge speed, and two station ULPs.
    assert!((with_station - target_station).abs() <= 30.71e-9);
    assert!(minimum.distance <= metric.geodesic_numerical_policy().backend_floor());
    assert!(minimum.evaluations <= 3);
    assert!(minimum.lower_bound <= minimum.distance);
    assert_eq!(minimum.origin, PointEdgeSampleOrigin::Interior);
}
#[rstest::rstest]
#[case::interior("interior", [-1.0, 1.0], [1.0, 1.0], [0.0, 0.0])]
#[case::endpoint("endpoint", [0.0, 1.0], [1.0, 2.0], [0.0, 0.0])]
#[case::flat("flat", [-1e-10, 1.0], [1e-10, 1.0], [0.0, 0.0])]
#[case::seam("seam", [175.0, 10.0], [-175.0, 10.0], [180.0, 20.0])]
#[case::polar("polar", [-45.0, 80.0], [45.0, 80.0], [0.0, 89.999_999_999])]
#[case::pole("pole", [-45.0, 60.0], [45.0, 60.0], [0.0, 90.0])]
#[case::degenerate("degenerate", [0.0, 1.0], [0.0, 1.0], [0.0, 0.0])]
#[case::contact("contact", [-1.0, 0.0], [1.0, 0.0], [0.0, 0.0])]
fn chart_witness_role_nearest_preserves_minimum_measurements(
    #[case] name: &'static str,
    #[case] start: [f64; 2],
    #[case] end: [f64; 2],
    #[case] point: [f64; 2],
) {
    let metric = metric(&Geodesic::wgs84(), GeographicFrame::crs84());

    let point = Point::new_raw_xy(point[0], point[1]);
    let edge = metric
        .chart_edge(
            Point::new_raw_xy(start[0], start[1]),
            Point::new_raw_xy(end[0], end[1]),
        )
        .unwrap();
    let query = |query| {
        metric
            .point_edge_query(point, &edge, 0.0, query, &mut PointEdgeScratch::default())
            .unwrap()
    };
    let PointEdgeQueryResult::Minimum(reference) = query(PointEdgeQuery::Minimum {
        cutoff: f64::INFINITY,
    }) else {
        panic!("{name}: unbounded minimum");
    };
    let allowance = metric.geodesic_numerical_policy().evaluation_allowance(2.0);
    for cutoff in [f64::INFINITY, reference.distance + allowance] {
        let PointEdgeQueryResult::Minimum(minimum) = query(PointEdgeQuery::Minimum { cutoff })
        else {
            panic!("{name}: admitted minimum");
        };
        let PointEdgeQueryResult::Minimum(nearest) = query(PointEdgeQuery::Nearest { cutoff })
        else {
            panic!("{name}: admitted nearest");
        };
        approx::assert_abs_diff_eq!(minimum.distance, nearest.distance, epsilon = allowance,);
        approx::assert_abs_diff_eq!(
            minimum.lower_bound,
            nearest.lower_bound,
            epsilon = allowance,
        );
        assert!(
            minimum.evaluations <= MAX_POINT_EDGE_MINIMUM_EVALUATIONS,
            "{name}"
        );
        assert!(
            nearest.evaluations <= MAX_POINT_EDGE_MINIMUM_EVALUATIONS,
            "{name}"
        );
        if name == "contact" {
            assert!(!minimum.budget_exhausted && !nearest.budget_exhausted);
            assert_eq!(minimum.distance, 0.0);
            assert_eq!(minimum.parameter, 0.5);
            assert_eq!(
                edge.witness_role(nearest.parameter),
                crate::geometry::WitnessRole::Interior
            );
            let PointEdgeQueryResult::Minimum(locate) = query(PointEdgeQuery::Locate { cutoff })
            else {
                panic!("contact: admitted locate");
            };
            assert_eq!(locate.distance, 0.0);
            assert_eq!(locate.parameter, 0.5);
            assert_eq!(locate.evaluations, 3);
        }
    }
}
#[test]
fn chart_edge_minimum_matches_independent_ellipsoid_quadrature() {
    let frame = GeographicFrame::crs84();
    let metric = metric(&Geodesic::wgs84(), frame);
    let start = Point::new_raw_xy(-70.0, 30.3);
    let end = Point::new_raw_xy(-68.0, 31.3);
    let point = Point::new_raw_xy(-68.0, 31.0);
    // Independent 70-digit auxiliary-sphere geodesic quadrature and
    // stationary-point shooting: no chart-edge search or length code.
    let expected_distance = 28_757.993_325_000_867;
    let minimum = point_edge_minimum(&metric, point, start, end);
    // Four-epsilon ellipsoid-scale arithmetic and four coordinate ULPs
    // propagated through WGS 84's local longitude/latitude scales.
    assert!(
        (minimum.distance - expected_distance).abs() <= 13.0e-9,
        "distance {} differs from the independent minimum",
        minimum.distance
    );
}
#[test]
fn point_edge_exact_degenerate_pole_sphere_and_prolate_families() {
    let frame = GeographicFrame::crs84();
    let wgs84 = metric(&Geodesic::wgs84(), frame);
    let point = Point::new_raw_xy(0.0, 30.0);
    let degenerate = point_edge_minimum(&wgs84, Point::new_raw_xy(2.0, 31.0), point, point);
    assert_eq!(degenerate.evaluations, 1);
    assert_eq!(degenerate.parameter, 0.0);

    let parallel_start = Point::new_raw_xy(-45.0, 80.0);
    let parallel_end = Point::new_raw_xy(45.0, 80.0);
    let pole = Point::new_raw_xy(0.0, 90.0);
    let pole_minimum = point_edge_minimum(&wgs84, pole, parallel_start, parallel_end);
    assert_eq!(pole_minimum.evaluations, 1);
    assert!(
        (pole_minimum.distance
            - oracle_distance(
                &wgs84,
                pole,
                &wgs84.chart_edge(parallel_start, parallel_end).unwrap(),
                0.0,
            ))
        .abs()
            <= wgs84.geodesic_numerical_policy().evaluation_allowance(2.0)
    );

    for (name, flattening, point, start, end) in [
        (
            "sphere long oblique edge",
            0.0,
            Point::new_raw_xy(30.0, 22.0),
            Point::new_raw_xy(-70.0, 10.0),
            Point::new_raw_xy(80.0, 55.0),
        ),
        (
            "sphere polar seam",
            0.0,
            Point::new_raw_xy(-179.0, 89.0),
            Point::new_raw_xy(170.0, 88.0),
            Point::new_raw_xy(-100.0, 87.0),
        ),
        (
            "prolate long oblique edge",
            -0.01,
            Point::new_raw_xy(30.0, 22.0),
            Point::new_raw_xy(-70.0, 10.0),
            Point::new_raw_xy(80.0, 55.0),
        ),
        (
            "prolate polar seam",
            -0.01,
            Point::new_raw_xy(-179.0, 89.0),
            Point::new_raw_xy(170.0, 88.0),
            Point::new_raw_xy(-100.0, 87.0),
        ),
    ] {
        let metric = metric(&Geodesic::new(6_371_000.0, flattening), frame);
        let edge = metric.chart_edge(start, end).unwrap();
        let minimum = point_edge_minimum(&metric, point, start, end);
        let oracle = dense_oracle(&metric, point, &edge);
        let gap = 4.0e-11 * metric.geodesic.a;
        assert!(
            (minimum.distance - oracle).abs() <= gap,
            "{name}: attained={} at t={} oracle={oracle} gap={gap}",
            minimum.distance,
            minimum.parameter
        );
    }
}

#[test]
fn original_chart_contact_clock() {
    let metric = metric(&Geodesic::wgs84(), GeographicFrame::crs84());
    let point = Point::new_raw_xy(0.0, 0.0);
    for (a, b) in [(0.0, 0.0), (-0.5, 1.0)] {
        let edge = metric
            .chart_edge(Point::new_raw_xy(-1.0, a), Point::new_raw_xy(2.0, b))
            .unwrap();
        let qs = [
            PointEdgeQuery::Minimum {
                cutoff: f64::INFINITY,
            },
            PointEdgeQuery::Nearest {
                cutoff: f64::INFINITY,
            },
            PointEdgeQuery::Locate {
                cutoff: f64::INFINITY,
            },
        ];
        for query in qs {
            let PointEdgeQueryResult::Minimum(value) = metric
                .point_edge_query(point, &edge, 0.0, query, &mut PointEdgeScratch::default())
                .unwrap()
            else {
                panic!("missing contact");
            };
            assert_eq!(value.distance.to_bits(), 0);
            assert_eq!(value.lower_bound.to_bits(), 0);
            assert_eq!(value.parameter.to_bits(), (1.0_f64 / 3.0).to_bits());
            assert_eq!(value.origin, PointEdgeSampleOrigin::Interior);
            assert!(!value.budget_exhausted);
            assert!(value.evaluations <= MAX_POINT_EDGE_MINIMUM_EVALUATIONS);
        }
    }
}
