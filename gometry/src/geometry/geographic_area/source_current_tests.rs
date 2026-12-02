#[rstest::rstest]
#[case::half_period(180.0)]
#[case::two_periods(720.0)]
#[case::unbounded_period_count(360.0 * 2.0_f64.powi(900))]
fn literal_source_integrals_retain_longitude_extent_in_both_directions(#[case] width: f64) {
    use crate::geometry::Point;

    let frame = GeographicFrame::crs84();
    let mut coordinates = [
        (0.0, 0.0),
        (width, 0.0),
        (width, 4.0),
        (0.0, 4.0),
        (0.0, 0.0),
    ];
    for reverse in [false, true] {
        if reverse {
            coordinates.reverse();
        }
        let polygon = Polygon::new(
            Ring::closed(
                coordinates
                    .iter()
                    .map(|&(x, y)| Point::new_raw_xy(x, y))
                    .collect(),
            )
            .unwrap(),
            Vec::new(),
        );
        let mut fast_ring = [BoundedSum::default()];
        let mut fast_polygon = [BoundedSum::default()];
        let fast = accumulate_fast(
            &polygon,
            GeographicAreaCurve::Planar,
            AreaSelection::Stored,
            FastAreaChart {
                frame,
                origin: [0.0, 0.0],
                scale: [
                    Bounded::exact(frame.longitude().radians_per_unit()),
                    Bounded::exact(frame.latitude_radians_per_unit() * LATITUDE_SCALE),
                ],
            },
            &[AreaCoefficient {
                value: 1.0,
                error: 0.0,
            }],
            &mut fast_ring,
            &mut fast_polygon,
        )
        .unwrap();
        let mut exact_ring = [ExactDyadic::zero()];
        let mut exact_polygon = [ExactDyadic::zero()];
        let (exact, ..) = accumulate_exact(
            &polygon,
            frame,
            GeographicAreaCurve::Planar,
            AreaSelection::Stored,
            0.0,
            0.0,
            1.0,
            &[ExactDyadic::one()],
            &mut exact_ring,
            &mut exact_polygon,
        )
        .unwrap();
        // A constant density integrates over the original rectangular source
        // domain, irrespective of how often its longitude covers the surface.
        let expected = width.to_radians() * 4.0_f64.to_radians() * LATITUDE_SCALE;
        for actual in [
            fast.integral.value,
            exact.scaled_round(&ExactDyadic::one()).unwrap(),
        ] {
            approx::assert_relative_eq!(
                actual,
                expected,
                epsilon = 0.0,
                max_relative = 32.0 * f64::EPSILON,
            );
        }
    }
}

#[rstest::rstest]
#[case::ordinary(&[(0.0, 0.0), (10.0, 0.0), (0.0, 10.0)])]
#[case::equator_crossing(&[(-135.0, -20.0), (-45.0, 10.0), (45.0, -20.0), (135.0, 10.0)])]
fn chart_area_preserves_selected_side(#[case] coordinates: &[(f64, f64)]) {
    use crate::geometry::Point;
    use crate::geometry::types::{SurfaceRing, SurfaceSide};

    let frame = GeographicFrame::crs84();
    let sphere = geographiclib_rs::Geodesic::new(1.0, 0.0);
    let metric = crate::crs::EllipsoidMetric::for_geodesic_at_frame(&sphere, 0, frame);
    let ring = Ring::closed(
        coordinates
            .iter()
            .map(|&(x, y)| Point::new_raw_xy(x, y))
            .collect(),
    )
    .unwrap();
    let measure = |side| {
        let polygon = Polygon::surface(SurfaceRing::new(ring.clone(), side), Vec::new());
        polygon_area(&metric, &polygon, frame, GeographicAreaCurve::Chart).unwrap()
    };
    let left = measure(SurfaceSide::Left);
    let right = measure(SurfaceSide::Right);
    assert!(left > 0.0 && right > 0.0);
    approx::assert_relative_eq!(
        left + right,
        4.0 * std::f64::consts::PI,
        max_relative = 1e-12
    );
}

#[test]
fn chart_area_cancels_coincident_complementary_shell_and_hole() {
    use crate::geometry::Point;
    use crate::geometry::types::{SurfaceRing, SurfaceSide};

    let frame = GeographicFrame::crs84();
    let sphere = geographiclib_rs::Geodesic::new(1.0, 0.0);
    let metric = crate::crs::EllipsoidMetric::for_geodesic_at_frame(&sphere, 0, frame);
    let ring = Ring::closed(
        [(0.0, 0.0), (10.0, 0.0), (0.0, 10.0)]
            .into_iter()
            .map(|(x, y)| Point::new_raw_xy(x, y))
            .collect(),
    )
    .unwrap();
    let cancelled = Polygon::surface(SurfaceRing::new(ring.clone(), SurfaceSide::Right), vec![
        SurfaceRing::new(ring, SurfaceSide::Left),
    ]);
    assert_eq!(
        polygon_area(&metric, &cancelled, frame, GeographicAreaCurve::Chart)
            .unwrap()
            .to_bits(),
        0
    );
}

#[test]
fn chart_invalid_repeated_southern_ring_keeps_bounded_pole_arithmetic() {
    use crate::geometry::Point;
    use crate::geometry::types::{SurfaceRing, SurfaceSide};

    let frame = GeographicFrame::crs84();
    let sphere = geographiclib_rs::Geodesic::new(1.0, 0.0);
    let metric = crate::crs::EllipsoidMetric::for_geodesic_at_frame(&sphere, 0, frame);
    let ring = Ring::closed(
        [
            (-135.0, -60.0),
            (-45.0, -60.0),
            (45.0, -60.0),
            (135.0, -60.0),
            (-135.0, -60.0),
            (-45.0, -60.0),
            (45.0, -60.0),
            (135.0, -60.0),
        ]
        .into_iter()
        .map(|(x, y)| Point::new_raw_xy(x, y))
        .collect(),
    )
    .unwrap();
    let expected = 4.0 * std::f64::consts::PI * (1.0 - 60.0_f64.to_radians().sin());
    for side in [SurfaceSide::Left, SurfaceSide::Right] {
        let polygon = Polygon::surface(SurfaceRing::new(ring.clone(), side), Vec::new());
        let area = polygon_area(&metric, &polygon, frame, GeographicAreaCurve::Chart).unwrap();
        approx::assert_relative_eq!(area, expected, max_relative = 1e-12);
    }
}

#[test]
fn chart_area_selected_side_survives_reversed_native_axes() {
    use crate::geographic::{AngularFactor, GeographicAxisOrientation};
    use crate::geometry::Point;
    use crate::geometry::types::{SurfaceRing, SurfaceSide};

    let grad = AngularFactor::try_new("grad", std::f64::consts::PI / 200.0).unwrap();
    let frame = GeographicFrame::try_new_with_orientation(
        grad,
        grad,
        0.25,
        GeographicAxisOrientation::from_axis_directions(false, false),
    )
    .unwrap();
    let sphere = geographiclib_rs::Geodesic::new(1.0, 0.0);
    let metric = crate::crs::EllipsoidMetric::for_geodesic_at_frame(&sphere, 0, frame);
    let ring = Ring::closed(
        [(0.0, 0.0), (10.0, 0.0), (0.0, 10.0)]
            .into_iter()
            .map(|(x, y)| frame.point_from_geodesic(Point::new_raw_xy(x, y)).unwrap())
            .collect(),
    )
    .unwrap();
    let measure = |side| {
        let polygon = Polygon::surface(SurfaceRing::new(ring.clone(), side), Vec::new());
        polygon_area(&metric, &polygon, frame, GeographicAreaCurve::Chart).unwrap()
    };
    let left = measure(SurfaceSide::Left);
    let right = measure(SurfaceSide::Right);
    assert!(left > 0.0 && left < 2.0 * std::f64::consts::PI);
    assert!(right > 2.0 * std::f64::consts::PI);
    approx::assert_relative_eq!(
        left + right,
        4.0 * std::f64::consts::PI,
        max_relative = 1e-12
    );
}

#[test]
fn source_current_certificate_requires_every_edge_to_be_reversed() {
    use crate::geometry::Point;

    let frame = GeographicFrame::crs84();
    let reversed = Polygon::new(
        Ring::closed(
            [
                (0.0, 0.0),
                (4.0, 0.0),
                (4.0, 4.0),
                (0.0, 4.0),
                (0.0, 0.0),
                (0.0, 4.0),
                (4.0, 4.0),
                (4.0, 0.0),
                (0.0, 0.0),
            ]
            .into_iter()
            .map(|(x, y)| Point::new_raw_xy(x, y))
            .collect(),
        )
        .unwrap(),
        Vec::new(),
    );
    assert!(reversed_source_zero(
        &reversed,
        frame,
        GeographicAreaCurve::Planar
    ));

    let mut fifth_moment_lobes = vec![(0.0, 0.0)];
    for (index, weight) in [1.0, 4.0, 6.0, 4.0, 1.0].into_iter().enumerate() {
        let low = index as f64 / 8.0;
        let high = low + 1.0 / 256.0;
        let width = weight / 256.0;
        let mut rectangle = vec![
            (0.0, low),
            (width, low),
            (width, high),
            (0.0, high),
            (0.0, low),
        ];
        if index % 2 != 0 {
            rectangle.reverse();
        }
        fifth_moment_lobes.extend(rectangle);
        fifth_moment_lobes.push((0.0, 0.0));
    }
    let nonzero_after_prefix = Polygon::new(
        Ring::closed(
            fifth_moment_lobes
                .into_iter()
                .map(|(x, y)| Point::new_raw_xy(x, y))
                .collect(),
        )
        .unwrap(),
        Vec::new(),
    );
    assert!(!reversed_source_zero(
        &nonzero_after_prefix,
        frame,
        GeographicAreaCurve::Planar
    ));

    let half_period = Polygon::new(
        Ring::closed(
            [(0.0, 0.0), (180.0, 0.0), (180.0, 4.0), (0.0, 4.0)]
                .into_iter()
                .map(|(x, y)| Point::new_raw_xy(x, y))
                .collect(),
        )
        .unwrap(),
        Vec::new(),
    );
    assert!(!reversed_source_zero(
        &half_period,
        frame,
        GeographicAreaCurve::Planar
    ));

    let reversed_shell_open_hole = Polygon::new(reversed.shell().unwrap().clone(), vec![
        Ring::closed(
            [(1.0, 1.0), (3.0, 1.0), (3.0, 3.0), (1.0, 3.0)]
                .into_iter()
                .map(|(x, y)| Point::new_raw_xy(x, y))
                .collect(),
        )
        .unwrap(),
    ]);
    assert!(!reversed_source_zero(
        &reversed_shell_open_hole,
        frame,
        GeographicAreaCurve::Planar
    ));
}
