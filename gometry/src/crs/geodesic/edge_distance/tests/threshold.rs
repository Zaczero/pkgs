use super::*;

#[test]
fn retained_normal_endpoints_prove_zero_threshold_contact() {
    let frame = GeographicFrame::crs84();
    let curve = NormalDistanceCurve::new(frame, [
        Point::new_raw_xy(0.0, 0.0),
        Point::new_raw_xy(1.0, 1.0),
    ])
    .unwrap()
    .unwrap();
    let geodesic = Geodesic::new(1.0, 0.0);
    let original = point_normal_arc_query(
        &geodesic,
        Point::new_raw_xy(360.0, 0.0),
        &curve,
        PointEdgeQuery::Dwithin { limit: 0.0 },
        GeodesicNumericalPolicy::new(geodesic.a),
        &mut PointEdgeScratch::new(),
    )
    .unwrap();
    assert!(matches!(original, PointEdgeQueryResult::Contact));
    let original_section = NormalDistanceSection::original(&curve, &geodesic).unwrap();
    let result = point_normal_section_query(
        &geodesic,
        Point::new_raw_xy(360.0, 0.0),
        &original_section,
        PointEdgeQuery::Dwithin { limit: 0.0 },
        GeodesicNumericalPolicy::new(geodesic.a),
        &mut PointEdgeScratch::new(),
    )
    .unwrap();
    assert!(matches!(result, PointEdgeQueryResult::Contact));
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
        &geodesic,
    )
    .unwrap();
    assert_eq!(
        section.original_control(PointEdgeSampleOrigin::Start),
        Some((0, curve.source()[0]))
    );
    assert!(
        section
            .original_control(PointEdgeSampleOrigin::Interior)
            .is_none()
    );
    let result = point_normal_section_query(
        &geodesic,
        Point::new_raw_xy(361.0, 1.0),
        &section,
        PointEdgeQuery::Dwithin { limit: 0.0 },
        GeodesicNumericalPolicy::new(geodesic.a),
        &mut PointEdgeScratch::new(),
    )
    .unwrap();
    assert!(matches!(result, PointEdgeQueryResult::Contact));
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
        [[0.0, 1.0, 0.0], [0.0, 0.0, 1.0]],
        &geodesic,
    )
    .unwrap();
    assert!(
        native
            .original_control(PointEdgeSampleOrigin::Start)
            .is_none()
    );
    assert!(
        native
            .original_control(PointEdgeSampleOrigin::End)
            .is_none()
    );
    let conditioned = NormalDistanceSection::new(
        &curve,
        [
            NormalSectionEndpoint::Known {
                node: 2,
                parameter: 0.25,
            },
            NormalSectionEndpoint::Known {
                node: 3,
                parameter: 0.75,
            },
        ],
        [0.0, 1.0],
        &geodesic,
    )
    .unwrap();
    assert!(
        conditioned
            .original_control(PointEdgeSampleOrigin::Start)
            .is_none()
    );
    assert!(
        conditioned
            .original_control(PointEdgeSampleOrigin::End)
            .is_none()
    );

    let norm = 1.0002_f64.sqrt();
    let projected = NormalDistanceSection::new(
        &curve,
        [
            NormalSectionEndpoint::Known {
                node: 0,
                parameter: 0.0,
            },
            NormalSectionEndpoint::Projected {
                node: 1,
                ray: [1.0 / norm, 0.01 / norm, 0.01 / norm],
            },
        ],
        [0.0, 1.0],
        &geodesic,
    )
    .unwrap();
    let result = point_normal_section_query(
        &geodesic,
        Point::new_raw_xy(360.0, 0.0),
        &projected,
        PointEdgeQuery::Dwithin { limit: 0.0 },
        GeodesicNumericalPolicy::new(geodesic.a),
        &mut PointEdgeScratch::new(),
    )
    .unwrap();
    assert!(matches!(result, PointEdgeQueryResult::Contact));
}

#[test]
fn native_normal_carrier_metadata_does_not_prove_original_endpoint_contact() {
    let frame = GeographicFrame::crs84();
    let curve = NormalDistanceCurve::new(frame, [
        Point::new_raw_xy(0.0, 0.0),
        Point::new_raw_xy(1.0, 1.0),
    ])
    .unwrap()
    .unwrap();
    let geodesic = Geodesic::new(1.0, 0.0);
    // This retained quarter-circle lies in the YZ plane, ninety degrees from
    // the queried X ray. Original parameters identify recipients, not its rays.
    let section = NormalDistanceSection::native(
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
        [[0.0, 1.0, 0.0], [0.0, 0.0, 1.0]],
        &geodesic,
    )
    .unwrap();
    let result = point_normal_section_query(
        &geodesic,
        Point::new_raw_xy(0.0, 0.0),
        &section,
        PointEdgeQuery::Dwithin { limit: 0.0 },
        GeodesicNumericalPolicy::new(geodesic.a),
        &mut PointEdgeScratch::new(),
    )
    .unwrap();
    assert!(
        matches!(result, PointEdgeQueryResult::Outside { lower_bound, .. } if lower_bound > 0.0),
        "native geometry must determine noncontact: {result:?}"
    );
}

#[test]
fn direct_chart_zero_threshold_keeps_underflow_noncontact() {
    let frame = GeographicFrame::crs84();
    let metric = metric(&Geodesic::new(1.0, 0.0), frame);
    let edge = metric
        .chart_edge(Point::new_raw_xy(0.0, 0.0), Point::new_raw_xy(1.0, 0.0))
        .unwrap();
    let result = point_edge_query(
        &metric.geodesic,
        frame,
        Point::new_raw_xy(0.0, 1e-322),
        &edge,
        0.0,
        PointEdgeQuery::Dwithin { limit: 0.0 },
        GeodesicNumericalPolicy::new(metric.geodesic.a),
        &mut PointEdgeScratch::new(),
    )
    .unwrap();
    assert!(matches!(result, PointEdgeQueryResult::OutsideZero { .. }));
}

#[test]
fn original_chart_endpoints_prove_zero_threshold_contact() {
    let frame = GeographicFrame::crs84();
    let metric = metric(&Geodesic::new(1.0, 0.0), frame);
    for (start, end, point) in [
        ((0.0, 0.0), (1.0, 1.0), (361.0, 1.0)),
        ((0.0, 89.0), (0.0, 90.0), (123.0, 90.0)),
    ] {
        let edge = metric
            .chart_edge(
                Point::new_raw_xy(start.0, start.1),
                Point::new_raw_xy(end.0, end.1),
            )
            .unwrap();
        let result = point_edge_query(
            &metric.geodesic,
            frame,
            Point::new_raw_xy(point.0, point.1),
            &edge,
            0.0,
            PointEdgeQuery::Dwithin { limit: 0.0 },
            GeodesicNumericalPolicy::new(metric.geodesic.a),
            &mut PointEdgeScratch::default(),
        )
        .unwrap();
        assert!(matches!(result, PointEdgeQueryResult::Contact));
    }
}

#[test]
fn original_chart_interior_proves_contact_without_rounded_distance() {
    let frame = GeographicFrame::crs84();
    let metric = metric(&Geodesic::new(1.0, 0.0), frame);
    let edge = metric
        .chart_edge(Point::new_raw_xy(0.0, 0.0), Point::new_raw_xy(1.0, 1.0))
        .unwrap();
    let result = point_edge_query(
        &metric.geodesic,
        frame,
        Point::new_raw_xy(360.5, 0.5),
        &edge,
        0.0,
        PointEdgeQuery::Dwithin { limit: 0.0 },
        GeodesicNumericalPolicy::new(metric.geodesic.a),
        &mut PointEdgeScratch::new(),
    )
    .unwrap();
    assert!(matches!(result, PointEdgeQueryResult::Contact));

    let seam = metric
        .chart_edge(
            Point::new_raw_xy(179.0, 0.0),
            Point::new_raw_xy(-179.0, 0.0),
        )
        .unwrap();
    let result = point_edge_query(
        &metric.geodesic,
        frame,
        Point::new_raw_xy(-180.0, 0.0),
        &seam,
        0.0,
        PointEdgeQuery::Dwithin { limit: 0.0 },
        GeodesicNumericalPolicy::new(metric.geodesic.a),
        &mut PointEdgeScratch::new(),
    )
    .unwrap();
    assert!(matches!(result, PointEdgeQueryResult::Contact));

    let horizontal = metric
        .chart_edge(Point::new_raw_xy(0.0, 0.0), Point::new_raw_xy(1.0, 0.0))
        .unwrap();
    let result = point_edge_query(
        &metric.geodesic,
        frame,
        Point::new_raw_xy(360.5, 0.0),
        &horizontal,
        0.0,
        PointEdgeQuery::Dwithin { limit: 0.0 },
        GeodesicNumericalPolicy::new(metric.geodesic.a),
        &mut PointEdgeScratch::new(),
    )
    .unwrap();
    assert!(matches!(result, PointEdgeQueryResult::Contact));
    let outside = point_edge_query(
        &metric.geodesic,
        frame,
        Point::new_raw_xy(2.0, 0.0),
        &horizontal,
        0.0,
        PointEdgeQuery::Dwithin { limit: 0.0 },
        GeodesicNumericalPolicy::new(metric.geodesic.a),
        &mut PointEdgeScratch::new(),
    )
    .unwrap();
    assert!(matches!(outside, PointEdgeQueryResult::OutsideZero { .. }));

    let reversed = metric
        .chart_edge(Point::new_raw_xy(1.0, 0.0), Point::new_raw_xy(0.0, 0.0))
        .unwrap();
    let result = point_edge_query(
        &metric.geodesic,
        frame,
        Point::new_raw_xy(-359.5, 0.0),
        &reversed,
        0.0,
        PointEdgeQuery::Dwithin { limit: 0.0 },
        GeodesicNumericalPolicy::new(metric.geodesic.a),
        &mut PointEdgeScratch::new(),
    )
    .unwrap();
    assert!(matches!(result, PointEdgeQueryResult::Contact));
}

#[test]
fn positive_underflow_is_not_zero_threshold_contact() {
    let frame = GeographicFrame::crs84();
    let metric = metric(&Geodesic::new(1.0, 0.0), frame);
    let target = Point::new_raw_xy(0.0, 0.0);
    let edge = metric.chart_edge(target, target).unwrap();
    let point = Point::new_raw_xy(0.0, 1e-322);
    let result = point_edge_query(
        &metric.geodesic,
        frame,
        point,
        &edge,
        0.0,
        PointEdgeQuery::Dwithin { limit: 0.0 },
        GeodesicNumericalPolicy::new(metric.geodesic.a),
        &mut PointEdgeScratch::default(),
    )
    .unwrap();
    assert!(matches!(result, PointEdgeQueryResult::OutsideZero { .. }));
    let minimum = point_edge_query(
        &metric.geodesic,
        frame,
        point,
        &edge,
        0.0,
        PointEdgeQuery::Minimum {
            cutoff: f64::INFINITY,
        },
        GeodesicNumericalPolicy::new(metric.geodesic.a),
        &mut PointEdgeScratch::default(),
    )
    .unwrap();
    assert!(matches!(
        minimum,
        PointEdgeQueryResult::Minimum(PointEdgeMinimum {
            lower_bound,
            budget_exhausted: true,
            ..
        }) if lower_bound == 0.0
    ));
    let contact = point_edge_query(
        &metric.geodesic,
        frame,
        target,
        &edge,
        0.0,
        PointEdgeQuery::Dwithin { limit: 0.0 },
        GeodesicNumericalPolicy::new(metric.geodesic.a),
        &mut PointEdgeScratch::default(),
    )
    .unwrap();
    assert!(matches!(contact, PointEdgeQueryResult::Contact));
    let alias = point_edge_query(
        &metric.geodesic,
        frame,
        Point::new_raw_xy(360.0, 0.0),
        &edge,
        0.0,
        PointEdgeQuery::Dwithin { limit: 0.0 },
        GeodesicNumericalPolicy::new(metric.geodesic.a),
        &mut PointEdgeScratch::default(),
    )
    .unwrap();
    assert!(matches!(alias, PointEdgeQueryResult::Contact));
}

#[test]
fn original_normal_chord_side_refutes_collapsed_ray_zero_contact() {
    let frame = GeographicFrame::crs84();
    let curve = NormalDistanceCurve::new(frame, [
        Point::new_raw_xy(0.0, 0.0),
        Point::new_raw_xy(1e-322, 1e-322),
    ])
    .unwrap()
    .unwrap();
    let geodesic = Geodesic::new(1.0, 0.0);
    // This affine coordinate midpoint is strictly below the northern
    // great-circle arc, even though both position and distance codecs erase it.
    let result = point_curve_query(
        &geodesic,
        frame,
        Point::new_raw_xy(5e-323, 5e-323),
        &curve,
        0.0,
        PointEdgeQuery::Dwithin { limit: 0.0 },
        GeodesicNumericalPolicy::new(1.0),
        None,
        &mut PointEdgeScratch::new(),
    )
    .unwrap();
    assert!(matches!(result, PointEdgeQueryResult::OutsideZero { .. }));
}

#[test]
fn nonstationary_edges_do_not_turn_rounded_zero_into_contact() {
    let frame = GeographicFrame::crs84();
    let metric = metric(&Geodesic::new(1.0, 0.0), frame);
    let point = Point::new_raw_xy(0.0, 1e-322);
    for end in [1.0, 1e-322] {
        let edge = metric
            .chart_edge(Point::new_raw_xy(0.0, 0.0), Point::new_raw_xy(end, 0.0))
            .unwrap();
        let result = point_edge_query(
            &metric.geodesic,
            frame,
            point,
            &edge,
            0.0,
            PointEdgeQuery::Dwithin { limit: 0.0 },
            GeodesicNumericalPolicy::new(metric.geodesic.a),
            &mut PointEdgeScratch::default(),
        )
        .unwrap();
        assert!(matches!(result, PointEdgeQueryResult::OutsideZero { .. }));
        let positive = point_edge_query(
            &metric.geodesic,
            frame,
            point,
            &edge,
            0.0,
            PointEdgeQuery::Dwithin {
                limit: f64::from_bits(1),
            },
            GeodesicNumericalPolicy::new(metric.geodesic.a),
            &mut PointEdgeScratch::default(),
        )
        .unwrap();
        assert!(matches!(positive, PointEdgeQueryResult::Within { .. }));
    }
}

#[test]
fn nonstationary_minimum_keeps_underflow_uncertain_and_positive_limits_work() {
    let frame = GeographicFrame::crs84();
    let metric = metric(&Geodesic::new(1.0, 0.0), frame);
    let edge = metric
        .chart_edge(
            Point::new_raw_xy(1e-322, 0.0),
            Point::new_raw_xy(1e-322, 1e-322),
        )
        .unwrap();
    let point = Point::new_raw_xy(0.0, 1e-322);
    let query = |query| {
        point_edge_query(
            &metric.geodesic,
            frame,
            point,
            &edge,
            0.0,
            query,
            GeodesicNumericalPolicy::new(metric.geodesic.a),
            &mut PointEdgeScratch::default(),
        )
        .unwrap()
    };
    assert!(matches!(
        query(PointEdgeQuery::Dwithin { limit: 0.0 }),
        PointEdgeQueryResult::OutsideZero { .. }
    ));
    assert!(matches!(
        query(PointEdgeQuery::Dwithin {
            limit: f64::from_bits(1),
        }),
        PointEdgeQueryResult::Within { .. }
    ));
    assert!(matches!(
        query(PointEdgeQuery::Minimum {
            cutoff: f64::INFINITY,
        }),
        PointEdgeQueryResult::Minimum(PointEdgeMinimum {
            lower_bound,
            budget_exhausted: true,
            ..
        }) if lower_bound == 0.0
    ));
}

#[test]
fn nonstationary_minimum_keeps_a_rounded_zero_endpoint_uncertain() {
    let frame = GeographicFrame::crs84();
    let metric = metric(&Geodesic::new(1.0, 0.0), frame);
    let edge = metric
        .chart_edge(Point::new_raw_xy(0.0, 0.0), Point::new_raw_xy(1.0, 0.0))
        .unwrap();
    let result = point_edge_query(
        &metric.geodesic,
        frame,
        Point::new_raw_xy(0.0, 1e-322),
        &edge,
        0.0,
        PointEdgeQuery::Minimum {
            cutoff: f64::INFINITY,
        },
        GeodesicNumericalPolicy::new(metric.geodesic.a),
        &mut PointEdgeScratch::default(),
    )
    .unwrap();
    assert!(matches!(
        result,
        PointEdgeQueryResult::Minimum(PointEdgeMinimum {
            lower_bound,
            budget_exhausted: true,
            ..
        }) if lower_bound == 0.0
    ));
}

#[test]
fn rounded_section_endpoint_is_not_promoted_to_original_contact() {
    let frame = GeographicFrame::crs84();
    let geodesic = Geodesic::new(1.0, 0.0);
    let edge = ChartEdge::new(
        Point::new_raw_xy(0.0, 0.0),
        Point::new_raw_xy(1.0, 0.0),
        frame,
    )
    .unwrap();
    let section = ChartDistanceSection {
        edge: &edge,
        start: 0.0,
        end: 1.0,
        extent: 1.0,
    };
    let result = point_curve_query(
        &geodesic,
        frame,
        Point::new_raw_xy(0.0, 0.0),
        &section,
        0.0,
        PointEdgeQuery::Dwithin { limit: 0.0 },
        GeodesicNumericalPolicy::new(geodesic.a),
        None,
        &mut PointEdgeScratch::default(),
    )
    .unwrap();
    assert!(matches!(result, PointEdgeQueryResult::Unresolved { .. }));
}

#[test]
fn nearest_sample_origin_distinguishes_retained_endpoint_from_interior() {
    let frame = GeographicFrame::crs84();
    let metric = metric(&Geodesic::wgs84(), frame);
    let edge = metric
        .chart_edge(Point::new_raw_xy(0.0, 0.0), Point::new_raw_xy(1.0, 0.0))
        .unwrap();
    for (point, expected) in [
        (Point::new_raw_xy(-1.0, -1.0), PointEdgeSampleOrigin::Start),
        (Point::new_raw_xy(0.5, 1.0), PointEdgeSampleOrigin::Interior),
    ] {
        let result = point_edge_query(
            &metric.geodesic,
            frame,
            point,
            &edge,
            0.0,
            PointEdgeQuery::Nearest {
                cutoff: f64::INFINITY,
            },
            GeodesicNumericalPolicy::new(metric.geodesic.a),
            &mut PointEdgeScratch::default(),
        )
        .unwrap();
        let PointEdgeQueryResult::Minimum(minimum) = result else {
            panic!("nearest query must return a sampled minimum");
        };
        assert_eq!(minimum.origin, expected);
    }
}

#[test]
fn point_edge_cutoff_is_strict_and_threshold_is_inclusive() {
    let frame = GeographicFrame::crs84();
    let metric = metric(&Geodesic::wgs84(), frame);
    let point = Point::new_raw_xy(1.0, 0.0);
    let target = Point::new_raw_xy(0.0, 0.0);
    let edge = metric.chart_edge(target, target).unwrap();
    let minimum = point_edge_minimum(&metric, point, target, target);
    assert!((minimum.distance - 111_319.490_793_273_57).abs() <= 1.0e-9);
    let distance = minimum.distance;
    for (name, cutoff, expected_attainment) in [
        ("below", distance.next_down(), false),
        ("equal", distance, false),
        ("above", distance.next_up(), true),
    ] {
        let result = point_edge_query(
            &metric.geodesic,
            frame,
            point,
            &edge,
            0.0,
            PointEdgeQuery::Minimum { cutoff },
            GeodesicNumericalPolicy::new(metric.geodesic.a),
            &mut PointEdgeScratch::default(),
        )
        .unwrap();
        match result {
            PointEdgeQueryResult::Minimum(actual) => {
                assert!(expected_attainment, "{name}");
                assert_eq!(actual.distance, distance);
            },
            PointEdgeQueryResult::Excluded => assert!(!expected_attainment, "{name}"),
            other @ (PointEdgeQueryResult::Within { .. }
            | PointEdgeQueryResult::Contact
            | PointEdgeQueryResult::Outside { .. }
            | PointEdgeQueryResult::OutsideZero { .. }
            | PointEdgeQueryResult::Unresolved { .. }) => {
                panic!("{name}: unexpected cutoff result {other:?}")
            },
        }
    }
    for (name, limit, expected_within) in [
        ("negative infinity", f64::NEG_INFINITY, false),
        ("negative", -1.0, false),
        ("below", distance.next_down(), false),
        ("equal", distance, true),
        ("above", distance.next_up(), true),
        ("positive infinity", f64::INFINITY, true),
    ] {
        let result = point_edge_query(
            &metric.geodesic,
            frame,
            point,
            &edge,
            0.0,
            PointEdgeQuery::Dwithin { limit },
            GeodesicNumericalPolicy::new(metric.geodesic.a),
            &mut PointEdgeScratch::default(),
        )
        .unwrap();
        assert_eq!(
            matches!(result, PointEdgeQueryResult::Within { .. }),
            expected_within,
            "{name}"
        );
    }
    let error = point_edge_query(
        &metric.geodesic,
        frame,
        point,
        &edge,
        0.0,
        PointEdgeQuery::Dwithin { limit: f64::NAN },
        GeodesicNumericalPolicy::new(metric.geodesic.a),
        &mut PointEdgeScratch::default(),
    )
    .expect_err("NaN is not an admitted threshold");
    assert!(
        error
            .to_string()
            .contains("geodesic dwithin limit is not finite")
    );
}
#[rstest::rstest]
#[case::delta_1_0e_12(1.0e-12)]
#[case::delta_1_0e_11(1.0e-11)]
#[case::delta_1_0e_9(1.0e-9)]
fn threshold_search_certifies_near_endpoint_minima_from_derivative_sign(#[case] delta: f64) {
    let frame = GeographicFrame::crs84();
    let metric = metric(&Geodesic::wgs84(), frame);
    let start = Point::new_raw_xy(0.0, 0.0);
    let end = Point::new_raw_xy(5.0, 0.0);
    let edge = metric.chart_edge(start, end).unwrap();

    let point = Point::new_raw_xy(5.0 + delta, 0.0);
    let endpoint_distance = metric.segment_length(point, end);
    assert!(endpoint_distance > 0.0, "{delta}");

    let outside = metric
        .point_edge_query(
            point,
            &edge,
            0.0,
            PointEdgeQuery::Dwithin {
                limit: endpoint_distance.next_down(),
            },
            &mut PointEdgeScratch::default(),
        )
        .unwrap();
    assert!(
        matches!(
            outside,
            PointEdgeQueryResult::Outside {
                lower_bound,
                evaluations: 2,
            } if lower_bound > endpoint_distance.next_down()
        ),
        "{delta}: {outside:?}"
    );

    let within = metric
        .point_edge_query(
            point,
            &edge,
            0.0,
            PointEdgeQuery::Dwithin {
                limit: endpoint_distance,
            },
            &mut PointEdgeScratch::default(),
        )
        .unwrap();
    assert!(
        matches!(within, PointEdgeQueryResult::Within { .. }),
        "{delta}: {within:?}"
    );
}
#[test]
fn exhausted_threshold_and_cutoff_straddles_preserve_unresolved_bounds() {
    let exhausted = || PointEdgeMinimum {
        chart_contact: None,
        distance: 2.0,
        parameter: 0.5,
        origin: PointEdgeSampleOrigin::Interior,
        lower_bound: 0.0,
        evaluations: MAX_POINT_EDGE_MINIMUM_EVALUATIONS,
        budget_exhausted: true,
    };
    let threshold = finalize_query(exhausted(), f64::INFINITY, Some(1.0));
    assert!(
        matches!(threshold, PointEdgeQueryResult::Unresolved {
            lower_bound: 0.0,
            evaluations: MAX_POINT_EDGE_MINIMUM_EVALUATIONS,
        }),
        "lower=0, limit=1, best=2 must remain unresolved: {threshold:?}"
    );

    let minimum = finalize_query(exhausted(), 1.0, None);
    assert!(
        matches!(
            minimum,
            PointEdgeQueryResult::Minimum(PointEdgeMinimum {
                distance: 2.0,
                lower_bound: 0.0,
                budget_exhausted: true,
                ..
            })
        ),
        "a sampled value above cutoff cannot exclude lower=0: {minimum:?}"
    );

    let outside = finalize_query(
        PointEdgeMinimum {
            lower_bound: 1.25,
            ..exhausted()
        },
        f64::INFINITY,
        Some(1.0),
    );
    assert!(
        matches!(outside, PointEdgeQueryResult::Outside { lower_bound, .. } if lower_bound > 1.0)
    );

    let within = finalize_query(
        PointEdgeMinimum {
            distance: 0.5,
            lower_bound: 0.0,
            ..exhausted()
        },
        f64::INFINITY,
        Some(1.0),
    );
    assert!(matches!(within, PointEdgeQueryResult::Within { .. }));

    let rounded_zero = finalize_query(
        PointEdgeMinimum {
            distance: 0.0,
            lower_bound: 0.0,
            ..exhausted()
        },
        f64::INFINITY,
        Some(0.0),
    );
    assert!(matches!(
        rounded_zero,
        PointEdgeQueryResult::Unresolved { .. }
    ));
}
