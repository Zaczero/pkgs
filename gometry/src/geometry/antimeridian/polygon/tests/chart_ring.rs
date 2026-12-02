#[test]
fn chart_ring_keeps_authored_full_turn_stations_without_synthetic_fields() {
    let xy = [
        (0.0, -30.0),
        (120.0, -30.0),
        (240.0, -30.0),
        (360.0, -30.0),
        (360.0, 30.0),
        (240.0, 30.0),
        (120.0, 30.0),
        (0.0, 30.0),
        (0.0, -30.0),
    ];
    let z = [0.0, 120.0, 240.0, 0.0, 720.0, 840.0, 960.0, 720.0, 0.0];
    let m = [10.0, 13.0, 24.0, 10.0, 73.0, 85.0, 97.0, 73.0, 10.0];
    let coordinates = xy
        .into_iter()
        .zip(z)
        .zip(m)
        .map(|(((x, y), z), m)| (x, y, z, m))
        .collect::<Vec<_>>();
    let chart = super::chart_ring::<crate::crs::GeodesicMetric>(
        &xyzm_ring(&coordinates),
        GeographicFrame::crs84(),
        1.0,
        1.0,
        None,
    )
    .unwrap();
    let actual = chart.coords().iter().collect::<Vec<_>>();
    let expected = coordinates
        .into_iter()
        .map(|(x, y, z, m)| {
            Point::new_axes(x - 180.0, y, ZOrdinate(Some(z)), MOrdinate(Some(m))).unwrap()
        })
        .collect::<Vec<_>>();
    assert_eq!(actual, expected);
}

#[test]
fn chart_ring_keeps_a_non_band_explicit_lap() {
    let ring = closed_ring(&[0.0, 120.0, 240.0, 360.0, 300.0, 0.0], &[
        60.0, 60.0, 60.0, 60.0, 65.0, 60.0,
    ]);

    let chart = super::chart_ring::<crate::crs::GeodesicMetric>(
        &ring,
        GeographicFrame::crs84(),
        1.0,
        1.0,
        None,
    )
    .unwrap();

    assert!(chart.coords().coord_count() >= 6);
    assert_eq!(
        chart.coords().first_coord(),
        Some(Point::new_raw_xy(0.0, 60.0))
    );
    assert_eq!(
        chart.coords().last_coord(),
        Some(Point::new_raw_xy(0.0, 60.0))
    );
}
