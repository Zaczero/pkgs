use super::*;

#[test]
fn oblate_normal_section_certifies_disjoint_equatorial_endpoint() {
    let frame = GeographicFrame::crs84();
    let geodesic = Geodesic::new(6_378_137.0, 0.02);
    let unit = Geodesic::new(1.0, 0.02);
    let probe = Point::new_raw_xy(0.0, 0.0);
    let expected = geodesic.a * 20.0_f64.to_radians();
    for (source, origin) in [
        (
            [Point::new_raw_xy(20.0, 0.0), Point::new_raw_xy(30.0, 0.0)],
            PointEdgeSampleOrigin::Start,
        ),
        (
            [Point::new_raw_xy(30.0, 0.0), Point::new_raw_xy(20.0, 0.0)],
            PointEdgeSampleOrigin::End,
        ),
    ] {
        // The generic oblate bounds allow speed < 0.364a and covariant
        // acceleration < 0.262a in this source parameter. At depth three,
        // the certified distance second derivative is < 0.67a, so its margin
        // is < 0.006a, well below the 1.25-degree endpoint difference.
        // A complete midpoint tree through that depth needs nine samples.
        const MAX_SAMPLES: usize = (1 << 3) + 1;

        let curve = NormalDistanceCurve::new(frame, source).unwrap().unwrap();
        let section = NormalDistanceSection::original(&curve, &unit).unwrap();
        let policy = GeodesicNumericalPolicy::new(geodesic.a);
        let result = point_normal_section_bounds::<true>(
            &geodesic,
            probe,
            &section,
            f64::INFINITY,
            1e-3,
            policy,
            &mut PointEdgeScratch::new(),
        )
        .unwrap();
        let PointEdgeQueryResult::Minimum(minimum) = result else {
            panic!("the equatorial endpoint attains the minimum");
        };
        assert_eq!(minimum.origin, origin);
        assert!((minimum.distance - expected).abs() < 1e-6);
        assert!(minimum.lower_bound <= expected);
        assert!(minimum.distance - minimum.lower_bound <= policy.minimum_gap());
        assert!(!minimum.budget_exhausted);
        assert!(minimum.evaluations <= MAX_SAMPLES);
    }
}

#[test]
fn oblate_normal_section_keeps_a_distinct_interior_minimum() {
    let frame = GeographicFrame::crs84();
    let geodesic = Geodesic::new(6_378_137.0, 0.02);
    let unit = Geodesic::new(1.0, 0.02);
    let source = [Point::new_raw_xy(-10.0, 0.0), Point::new_raw_xy(10.0, 0.0)];
    let curve = NormalDistanceCurve::new(frame, source).unwrap().unwrap();
    let section = NormalDistanceSection::original(&curve, &unit).unwrap();
    let probe = Point::new_raw_xy(0.0, 5.0);
    let expected = inverse_distance_azimuths(&geodesic, 0.0, 5.0, 0.0, 0.0).0;
    let result = point_normal_section_bounds::<true>(
        &geodesic,
        probe,
        &section,
        f64::INFINITY,
        1e-3,
        GeodesicNumericalPolicy::new(geodesic.a),
        &mut PointEdgeScratch::new(),
    )
    .unwrap();
    let PointEdgeQueryResult::Minimum(minimum) = result else {
        panic!("the equatorial interior attains the minimum");
    };
    assert_eq!(minimum.origin, PointEdgeSampleOrigin::Interior);
    assert!((minimum.distance - expected).abs() < 1e-3);
    assert!(minimum.lower_bound <= expected);
}

#[rstest::rstest]
#[case::exact_north_pole("exact north pole", Point::new_raw_xy(0.0, 90.0), Point::new_raw_xy(-45.0, 60.0), Point::new_raw_xy(45.0, 60.0))]
#[case::near_north_pole_plateau("near north pole plateau", Point::new_raw_xy(0.0, 89.999_999_999), Point::new_raw_xy(-45.0, 80.0), Point::new_raw_xy(45.0, 80.0))]
#[case::north_pole_plateau_transition("north pole plateau transition", Point::new_raw_xy(0.0, 89.9), Point::new_raw_xy(-45.0, 89.0), Point::new_raw_xy(45.0, 89.0))]
#[case::near_south_pole_plateau("near south pole plateau", Point::new_raw_xy(0.0, -89.999_999), Point::new_raw_xy(-45.0, -70.0), Point::new_raw_xy(45.0, -70.0))]
fn point_edge_pole_plateaus_close_within_the_budget(
    #[case] name: &'static str,
    #[case] point: Point,
    #[case] start: Point,
    #[case] end: Point,
) {
    let frame = GeographicFrame::crs84();
    let metric = metric(&Geodesic::wgs84(), frame);

    let edge = metric.chart_edge(start, end).unwrap();
    let minimum = point_edge_minimum(&metric, point, start, end);
    let oracle = dense_oracle(&metric, point, &edge);
    assert!(
        (minimum.distance - oracle).abs() <= 1.0e-4,
        "{name}: {} vs {oracle}",
        minimum.distance
    );
    assert!(minimum.evaluations <= 128, "{name}");
}

#[rstest::rstest]
#[case::zero(0.0)]
#[case::below_backend(1e-8)]
fn requested_minimum_gap_stops_at_useful_fidelity_with_an_honest_interval(#[case] requested: f64) {
    let geodesic = Geodesic::wgs84();
    let frame = GeographicFrame::crs84();
    let metric = metric(&geodesic, frame);
    let query = Point::new_raw_xy(11.25, 60.0);
    let edge = ChartEdge::new(
        Point::new_raw_xy(10.0, 60.01),
        Point::new_raw_xy(12.5, 60.01),
        frame,
    )
    .unwrap();
    // The shared meridian attains the latitude-displacement lower bound.
    let expected = oracle_distance(&metric, query, &edge, 0.5);
    let policy = GeodesicNumericalPolicy::new(geodesic.a);
    test_counters::reset();
    test_counters::set_sample_limit(MAX_POINT_EDGE_MINIMUM_EVALUATIONS as u64);
    let result = point_curve_query(
        &geodesic,
        frame,
        query,
        &edge,
        0.0,
        PointEdgeQuery::Minimum {
            cutoff: f64::INFINITY,
        },
        policy,
        Some(requested),
        &mut PointEdgeScratch::new(),
    );
    let samples = test_counters::samples();
    test_counters::reset();
    let PointEdgeQueryResult::Minimum(minimum) = result.unwrap() else {
        panic!("the parallel has an attained finite minimum");
    };
    assert!((minimum.distance - expected).abs() <= policy.minimum_gap());
    assert!(minimum.lower_bound <= expected);
    assert!(minimum.distance - minimum.lower_bound <= policy.minimum_gap());
    assert!(minimum.distance - minimum.lower_bound > requested);
    assert!(!minimum.budget_exhausted);
    assert!(samples <= MAX_POINT_EDGE_MINIMUM_EVALUATIONS as u64);
}

#[rstest::rstest]
#[case::chart(false)]
#[case::normal(true)]
fn ordinary_spherical_cap_edge_closes_a_requested_gap_within_the_minimum_budget(
    #[case] normal: bool,
) {
    use geographiclib_rs::DirectGeodesic as _;

    let sphere = Geodesic::new(1.0, 0.0);
    let frame = GeographicFrame::crs84();
    let center = Point::new_raw_xy(-80.0, 20.0);
    let source = [44.0, 46.0].map(|azimuth| {
        let (latitude, longitude): (f64, f64) = sphere.direct(center.y, center.x, azimuth, 0.1);
        Point::new_raw_xy(longitude, latitude)
    });
    let chart = ChartEdge::new(source[0], source[1], frame).unwrap();
    let curve = NormalDistanceCurve::new(frame, source).unwrap().unwrap();
    let section = NormalDistanceSection::original(&curve, &sphere).unwrap();
    let oracle = if normal {
        spherical_point_arc_distance(
            frame,
            crate::crs::SphereRadius::new(1.0).unwrap(),
            center,
            source,
        )
        .unwrap()
    } else {
        dense_oracle(&metric(&sphere, frame), center, &chart)
    };
    // One quarter of a 0.5m request on a million-metre sphere, in working units.
    let error = 0.5 / 1e6 * 0.25;
    test_counters::reset();
    test_counters::set_sample_limit(MAX_POINT_EDGE_MINIMUM_EVALUATIONS as u64);
    let result = if normal {
        point_normal_section_bounds::<false>(
            &sphere,
            center,
            &section,
            f64::INFINITY,
            error,
            GeodesicNumericalPolicy::new(1.0),
            &mut PointEdgeScratch::new(),
        )
    } else {
        point_curve_query(
            &sphere,
            frame,
            center,
            &chart,
            0.0,
            PointEdgeQuery::Minimum {
                cutoff: f64::INFINITY,
            },
            GeodesicNumericalPolicy::new(1.0),
            Some(error),
            &mut PointEdgeScratch::new(),
        )
    };
    let samples = test_counters::samples();
    test_counters::reset();
    let PointEdgeQueryResult::Minimum(minimum) = result.unwrap() else {
        panic!("the ordinary cap edge has a finite minimum");
    };
    assert!(minimum.lower_bound <= oracle + 1e-12);
    assert!(minimum.distance >= oracle - 1e-12);
    assert!(minimum.distance - minimum.lower_bound <= error);
    assert!(!minimum.budget_exhausted);
    assert!(samples <= MAX_POINT_EDGE_MINIMUM_EVALUATIONS as u64);
}
