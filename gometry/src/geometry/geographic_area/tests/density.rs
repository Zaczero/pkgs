#[test]
fn taylor_tail_bounds_an_independent_single_harmonic_remainder() {
    let mut coefficients = [0.0; MAX_AUTHALIC_HARMONICS];
    coefficients[0] = 1.0;
    let density = GeographicAreaDensity::new(coefficients, 1, 1.0, 0.0, GeodeticPole::North);
    let order = 4;
    let latitude = 1.0 / 16.0;
    let mut polynomial = Vec::new();
    density.fill_coefficients(order, &mut polynomial).unwrap();
    let mut approximation = 0.0;
    let mut power = 1.0;
    for coefficient in &polynomial {
        approximation += coefficient.value * power;
        power *= latitude;
    }
    let exact_field = -0.5 * (8.0 * latitude).sin();
    let independently_evaluated_remainder = (exact_field - approximation).abs();
    let mut tail = TaylorTail::new(
        &density,
        PositiveBound::from_f64(1.0).unwrap(),
        PositiveBound::from_f64(latitude).unwrap(),
    )
    .unwrap();
    let upper = tail.bound_at(order + 1).unwrap().to_exact().unwrap();
    assert!(
        upper
            .cmp(&ExactDyadic::from_f64(independently_evaluated_remainder))
            .is_ge()
    );
}

#[test]
fn local_normal_area_scale_matches_ellipsoid_curvature() {
    let frame = GeographicFrame::crs84();
    let geodesic = geographiclib_rs::Geodesic::wgs84();
    let metric = crate::crs::EllipsoidMetric::for_geodesic_at_frame(&geodesic, 0, frame);
    let density = metric.chart_area_density(0.0, GeodeticPole::North);
    let eccentricity_squared = geodesic.f * (2.0 - geodesic.f);
    for z in [-1.0, -0.5, 0.0, 0.5, 1.0] {
        let expected = geodesic.a.powi(2) * (1.0 - eccentricity_squared)
            / (1.0 - eccentricity_squared * z * z).powi(2);
        let actual = density
            .normal_local_area_scale(z, &mut crate::work::Unmetered)
            .unwrap();
        let actual = crate::geometry::ExactRational::from_dyadic(actual)
            .round()
            .unwrap();
        approx::assert_relative_eq!(actual, expected, max_relative = 2e-13);
    }
}

#[test]
fn normal_arc_boundary_integral_retains_direction_and_polar_gauge() {
    let mut coefficients = [0.0; MAX_AUTHALIC_HARMONICS];
    coefficients[0] = 1.0;
    let density = GeographicAreaDensity::new(coefficients, 1, 1.0, 0.0, GeodeticPole::North);
    let east = [1.0, 0.0, 0.0];
    let north = [0.0, 1.0, 0.0];
    let quarter = std::f64::consts::FRAC_PI_4;
    for (start, end, pole, expected) in [
        (east, north, GeodeticPole::North, quarter),
        (north, east, GeodeticPole::North, -quarter),
        (east, north, GeodeticPole::South, -quarter),
    ] {
        let actual =
            normal_arc_boundary_integral(&density, start, end, pole, &mut crate::work::Unmetered)
                .unwrap();
        approx::assert_relative_eq!(actual, expected, max_relative = 64.0 * f64::EPSILON);
    }
    let meridian = normal_arc_boundary_integral(
        &density,
        [1.0, 0.0, 0.0],
        [0.0, 0.0, 1.0],
        GeodeticPole::North,
        &mut crate::work::Unmetered,
    )
    .unwrap();
    assert_eq!(meridian, 0.0);
}

#[test]
fn authalic_correction_is_regular_at_both_poles_and_matches_reference_arc() {
    let frame = GeographicFrame::crs84();
    let geodesic = geographiclib_rs::Geodesic::wgs84();
    let metric = crate::crs::EllipsoidMetric::for_geodesic_at_frame(&geodesic, 0, frame);
    let density = metric.chart_area_density(0.0, GeodeticPole::North);
    approx::assert_relative_eq!(
        crate::geometry::ExactRational::from_dyadic(
            density
                .normal_authalic_radius_squared(&mut crate::work::Unmetered)
                .unwrap()
        )
        .round()
        .unwrap(),
        40_589_732_499_314.76,
        max_relative = 1e-14
    );
    let north = density.normal_authalic_correction_potential(1.0);
    let south = density.normal_authalic_correction_potential(-1.0);
    assert!(north.is_finite() && south.is_finite());
    approx::assert_relative_eq!(north, -south, max_relative = 1e-14);

    let (slon, clon) = 80.0_f64.to_radians().sin_cos();
    let (slat, clat) = 20.0_f64.to_radians().sin_cos();
    let start = [1.0, 0.0, 0.0];
    let end = [clat * clon, clat * slon, slat];
    let forward =
        normal_arc_authalic_correction(&density, start, end, &mut crate::work::Unmetered).unwrap();
    let reverse =
        normal_arc_authalic_correction(&density, end, start, &mut crate::work::Unmetered).unwrap();
    // Independent 60-digit integral of the ellipsoid and authalic-sphere
    // area-density difference along the unit-normal minor arc.
    approx::assert_relative_eq!(forward, 49_391_083_804.865_27, max_relative = 2e-13);
    approx::assert_relative_eq!(reverse, -forward, max_relative = 2e-13);

    let (slon, clon) = 45.0_f64.to_radians().sin_cos();
    let (slat, clat) = 30.0_f64.to_radians().sin_cos();
    let symmetric = normal_arc_authalic_correction(
        &density,
        [clat * clon, -clat * slon, -slat],
        [clat * clon, clat * slon, slat],
        &mut crate::work::Unmetered,
    )
    .unwrap();
    // Reflection through the equator negates the correction integrand;
    // allow a small binary64 accumulation residual at the surface scale.
    assert!(symmetric.abs() <= 16.0 * f64::EPSILON * geodesic.a * geodesic.a);
}

include!("../coefficient_certificate_tests.rs");
