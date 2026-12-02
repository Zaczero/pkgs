//! Canonical native geodesic routes and degree-angle normalization.

use geographiclib_rs::{DirectGeodesic as _, Geodesic};

use super::ellipsoid_metric::inverse_distance_azimuths;
use crate::crs::CrsError;
use crate::error::Result;
use crate::geographic::GeodeticPole;
use crate::geometry::Point;

/// One selected native inverse route, expressed at the caller's starting point.
#[derive(Clone, Copy, Debug)]
pub(crate) struct GeodesicRoute {
    /// Distance in the geodesic model's radius units.
    pub(crate) length: f64,
    /// Departure degrees clockwise from north in the starting longitude gauge.
    pub(crate) azimuth: f64,
}

/// Select a reversible native inverse route with canonical pole and antipodal ties.
#[expect(
    clippy::float_cmp,
    reason = "pole and antipodal route ties are exact coordinate identities"
)]
pub(crate) fn checked_geodesic_route(
    geodesic: &Geodesic,
    start: Point,
    end: Point,
) -> Result<GeodesicRoute> {
    crate::crs::ensure_geographic_lonlat(start.x, start.y)?;
    crate::crs::ensure_geographic_lonlat(end.x, end.y)?;
    let canonical = |point: Point| {
        Point::new_raw_xy(
            if GeodeticPole::at_degrees(point.y).is_some() {
                0.0
            } else {
                remainder(point.x, 360.0)
            },
            point.y,
        )
    };
    let a = canonical(start);
    let b = canonical(end);
    let reversed =
        a.y.total_cmp(&b.y)
            .then_with(|| a.x.total_cmp(&b.x))
            .is_gt();
    let (first, last) = if reversed { (b, a) } else { (a, b) };
    let (mut length, mut departure, mut arrival) =
        inverse_distance_azimuths(geodesic, first.x, first.y, last.x, last.y);
    if !(length.is_finite() && departure.is_finite() && arrival.is_finite()) {
        return Err(CrsError::message(
            "geodesic segment construction produced a non-finite inverse",
        ));
    }
    if length == 0.0 {
        return Ok(GeodesicRoute {
            length,
            azimuth: 0.0,
        });
    }
    let (delta, correction) = angle_difference(first.x, last.x);
    let antipodal = first.y == -last.y && delta.abs() == 180.0 && correction == 0.0;
    let opposite_poles = matches!(GeodeticPole::at_degrees(first.y), Some(GeodeticPole::South))
        && matches!(GeodeticPole::at_degrees(last.y), Some(GeodeticPole::North));
    if opposite_poles {
        // Both canonical poles use longitude zero. The north-going prime
        // meridian therefore has zero azimuth at each end in those gauges.
        // Direct's terminal pole may use another longitude; its azimuth alone
        // cannot be transferred back to this canonical destination.
        departure = 0.0;
        arrival = 0.0;
    } else if geodesic.f == 0.0 && antipodal {
        // The canonical first point chooses the north-going meridian.
        departure = 0.0;
        let (_, _, final_azimuth): (f64, f64, f64) =
            geodesic.direct(first.y, first.x, departure, length);
        arrival = final_azimuth;
    } else if let Some((meridian_length, meridian_azimuth)) =
        spherical_meridional_route(geodesic, first, last)
    {
        length = meridian_length;
        departure = meridian_azimuth;
        arrival = 180.0 - meridian_azimuth;
    } else if geodesic.f > 0.0
        && first.y == -last.y
        && first.y.abs() < 90.0
        && arrival.to_radians().cos() < departure.to_radians().cos()
    {
        // The other tied oblate branch exchanges the endpoint azimuths.
        std::mem::swap(&mut departure, &mut arrival);
    }
    let mut azimuth = if reversed { arrival + 180.0 } else { departure };
    // At a pole, express the selected prime-meridian route in the caller's
    // longitude gauge rather than changing the physical meridian.
    if start.y == -90.0 {
        azimuth -= remainder(start.x, 360.0);
    } else if start.y == 90.0 {
        azimuth += remainder(start.x, 360.0);
    }
    Ok(GeodesicRoute { length, azimuth })
}

fn spherical_meridional_route(geodesic: &Geodesic, start: Point, end: Point) -> Option<(f64, f64)> {
    if geodesic.f != 0.0 {
        return None;
    }
    let (angular_length, azimuth) = spherical_meridional_route_parameters(start, end)?;
    let length = geodesic.a * angular_length;
    if !(length.is_finite() && length > 0.0) {
        return None;
    }
    Some((length, azimuth))
}

#[expect(
    clippy::float_cmp,
    reason = "exact represented antipodal branch conditions are structural, not tolerances"
)]
fn spherical_meridional_route_parameters(start: Point, end: Point) -> Option<(f64, f64)> {
    if start.y + end.y == 0.0 {
        return None;
    }
    let (longitude, correction) = angle_difference(start.x, end.x);
    if longitude.abs() != 180.0 || correction != 0.0 {
        return None;
    }
    let latitude_sum = start.y + end.y;
    let angular_length = std::f64::consts::PI - latitude_sum.abs().to_radians();
    if !(angular_length > 0.0 && angular_length.is_finite()) {
        return None;
    }
    Some((angular_length, if latitude_sum > 0.0 { 0.0 } else { 180.0 }))
}

#[expect(
    clippy::float_cmp,
    reason = "exact represented antipodal branch conditions are structural, not tolerances"
)]
fn angle_difference(first: f64, second: f64) -> (f64, f64) {
    let (sum, error) = exact_sum(remainder(-first, 360.0), remainder(second, 360.0));
    let (difference, error) = exact_sum(remainder(sum, 360.0), error);
    if difference == 180.0 && error > 0.0 {
        exact_sum(-180.0, error)
    } else {
        let sign = if difference == 0.0 || difference.abs() == 180.0 {
            if error == 0.0 { second - first } else { -error }
        } else {
            difference
        };
        (difference.copysign(sign), error)
    }
}

fn exact_sum(first: f64, second: f64) -> (f64, f64) {
    let sum = first + second;
    let first_part = sum - second;
    let second_part = sum - first_part;
    let error = -((first_part - first) + (second_part - second));
    (sum, error)
}

fn remainder(value: f64, period: f64) -> f64 {
    let reduced = value % period;
    if reduced < -period / 2.0 {
        reduced + period
    } else if reduced < period / 2.0 {
        reduced
    } else {
        reduced - period
    }
}

fn angle_round(value: f64) -> f64 {
    let threshold = 1.0 / 16.0;
    let mut magnitude = value.abs();
    if magnitude < threshold {
        magnitude = threshold - (threshold - magnitude);
    }
    magnitude.copysign(value)
}

#[expect(
    clippy::float_cmp,
    reason = "a pole or antimeridian is one specific representable coordinate; a tolerance would admit vertices merely near it"
)]
pub(crate) fn sincos_degrees(value: f64, correction: f64) -> (f64, f64) {
    let reduced_turn = value.rem_euclid(360.0);
    let quadrant = ((reduced_turn / 90.0) + 0.5).floor() as i32;
    let reduced = angle_round(reduced_turn - f64::from(quadrant) * 90.0 + correction);
    let (mut sine, mut cosine) = reduced.to_radians().sin_cos();
    if 2.0 * reduced.abs() == 90.0 {
        cosine = std::f64::consts::FRAC_1_SQRT_2;
        sine = cosine.copysign(reduced);
    } else if 3.0 * reduced.abs() == 90.0 {
        cosine = 3.0_f64.sqrt() / 2.0;
        sine = 0.5_f64.copysign(reduced);
    }
    match quadrant.rem_euclid(4) {
        0 => {},
        1 => (sine, cosine) = (cosine, -sine),
        2 => (sine, cosine) = (-sine, -cosine),
        _ => (sine, cosine) = (-cosine, sine),
    }
    cosine += 0.0;
    if sine == 0.0 {
        sine = sine.copysign(value);
    }
    (sine, cosine)
}

#[cfg(test)]
mod tests {
    use geographiclib_rs::{DirectGeodesic as _, Geodesic, InverseGeodesic as _};

    use super::checked_geodesic_route;
    use crate::geometry::Point;

    #[test]
    fn adjacent_prolate_latitudes_select_an_oblique_inverse_in_both_directions() {
        // Independent, 72-decimal Clairaut quadrature on these binary64 inputs.
        // This exercises the native metric, not PROJ's public CRS admission.
        let g = Geodesic::new(6_378_137.0, -0.01);
        let a = Point::new_raw_xy(0.0, -f64::from_bits(0x4024_0000_0000_0011));
        let b = Point::new_raw_xy(180.0, f64::from_bits(0x4024_0000_0000_0010));
        for (start, end, azimuth) in [(a, b, 89.846_114_725_522), (b, a, 90.153_885_274_478)] {
            let route = checked_geodesic_route(&g, start, end).unwrap();
            approx::assert_abs_diff_eq!(route.length, 20_040_588.573_421_493, epsilon = 1e-6);
            approx::assert_abs_diff_eq!(
                super::remainder(route.azimuth, 360.0).abs(),
                azimuth,
                epsilon = 1e-8
            );
        }
    }

    #[rstest::rstest]
    #[case::spherical_tie(0.0, -10.0, 10.0, 180.0, 20_037_508.342_789_244, 0.0)]
    #[case::spherical_unique(0.0, -10.0, 10.0, 179.999_999, 20_037_508.233_160_947, 90.0)]
    #[case::oblate_cusp(geographiclib_rs::Geodesic::wgs84().f, -10.0, 10.0, 179.405_617_664_621_76, 19_971_334.339_591_23, 90.0)]
    fn antipodal_inverse_preserves_distance_and_route_family(
        #[case] flattening: f64,
        #[case] lat1: f64,
        #[case] lat2: f64,
        #[case] lon: f64,
        #[case] length: f64,
        #[case] departure: f64,
    ) {
        let g = Geodesic::new(6_378_137.0, flattening);
        let route = checked_geodesic_route(
            &g,
            Point::new_raw_xy(0.0, lat1),
            Point::new_raw_xy(lon, lat2),
        )
        .unwrap();
        approx::assert_abs_diff_eq!(route.length, length, epsilon = 1e-6);
        // Select the correct family without pinning an ill-conditioned cusp azimuth.
        approx::assert_abs_diff_eq!(
            super::remainder(route.azimuth, 360.0).abs(),
            departure,
            epsilon = 1e-4
        );
    }

    #[rstest::rstest]
    #[case::geodesic_wgs84(Geodesic::wgs84(), (0.0, 90.0), (0.0, -90.0))]
    #[case::geodesic_wgs84_f397cf7c(Geodesic::wgs84(), (0.0, 0.0), (180.0, 0.0))]
    #[case::geodesic_new_6_378_137_0_0_0(Geodesic::new(6_378_137.0, 0.0), (0.0, 10.0), (180.0, -10.0))]
    #[case::geodesic_new_6_378_137_0_0_01(Geodesic::new(6_378_137.0, -0.01), (0.0, 10.0), (180.0, -10.0))]
    fn geodesic_route_selects_the_same_path_in_both_directions(
        #[case] geodesic: Geodesic,
        #[case] start: (f64, f64),
        #[case] end: (f64, f64),
    ) {
        let a = Point::new_raw_xy(start.0, start.1);
        let b = Point::new_raw_xy(end.0, end.1);
        let forward = checked_geodesic_route(&geodesic, a, b).unwrap();
        let reverse = checked_geodesic_route(&geodesic, b, a).unwrap();
        for fraction in [0.25, 0.5, 0.75] {
            let (lat_a, lon_a): (f64, f64) =
                geodesic.direct(a.y, a.x, forward.azimuth, forward.length * fraction);
            let (lat_b, lon_b): (f64, f64) =
                geodesic.direct(b.y, b.x, reverse.azimuth, reverse.length * (1.0 - fraction));
            // Longitude is a gauge at the poles. Compare physical positions,
            // including off-pole stations which distinguish tied branches.
            let separation: f64 = geodesic.inverse(lat_a, lon_a, lat_b, lon_b);
            assert!(separation < 1e-5, "station {fraction}: {separation}");
        }
    }

    #[rstest::rstest]
    #[case::oblate(Geodesic::wgs84(), 90.0, -45.0)]
    #[case::sphere(Geodesic::new(7.0, 0.0), -180.0, 540.0)]
    #[case::prolate(Geodesic::new(6_378_137.0, -0.01), 370.0, -725.0)]
    fn opposite_pole_navigation_keeps_the_prime_meridian_in_each_longitude_gauge(
        #[case] geodesic: Geodesic,
        #[case] north_longitude: f64,
        #[case] south_longitude: f64,
    ) {
        // Navigation converts native spellings before calling degree-lane kernels.
        let frame = crate::geographic::GeographicFrame::crs84();
        let north = frame
            .to_geodesic_point(Point::new_raw_xy(north_longitude, 90.0))
            .unwrap();
        let south = frame
            .to_geodesic_point(Point::new_raw_xy(south_longitude, -90.0))
            .unwrap();
        // Ten micrometres allows native inverse/direct roundoff while
        // distinguishing another physical meridian at every interior station.
        let position_tolerance = 1e-5;
        for (start, end) in [(north, south), (south, north)] {
            let route = checked_geodesic_route(&geodesic, start, end).unwrap();
            let bearing =
                super::super::bearing::geodesic_bearing(&geodesic, start.x, start.y, end.x, end.y)
                    .unwrap();
            for fraction in [0.25, 0.5, 0.75] {
                let (latitude, longitude): (f64, f64) =
                    geodesic.direct(start.y, start.x, bearing, route.length * fraction);
                let separation: f64 = geodesic.inverse(latitude, longitude, latitude, 0.0);
                assert!(
                    separation < position_tolerance,
                    "bearing from {start:?}, station {fraction}: {separation}"
                );
                let (longitude, latitude, _) = super::super::bearing::geodesic_point_between(
                    &geodesic, start.x, start.y, end.x, end.y, fraction, true,
                )
                .unwrap();
                let separation: f64 = geodesic.inverse(latitude, longitude, latitude, 0.0);
                assert!(
                    separation < position_tolerance,
                    "interpolation from {start:?}, station {fraction}: {separation}"
                );
            }
        }
    }

    #[rstest::rstest]
    #[case::negative_latitude_1e_18(-1e-18, 180.0_f64)]
    #[case::latitude_1e_18(1e-18, 0.0_f64)]
    fn spherical_antipodal_latitude_sign_selects_the_original_meridian_branch(
        #[case] latitude: f64,
        #[case] expected_azimuth: f64,
    ) {
        let sphere = Geodesic::new(6_378_137.0, 0.0);

        let route = checked_geodesic_route(
            &sphere,
            Point::new_raw_xy(0.0, 0.0),
            Point::new_raw_xy(180.0, latitude),
        )
        .expect("signed antipodal perturbation is unique");
        assert_eq!(route.azimuth.to_bits(), expected_azimuth.to_bits());
        let (middle_latitude, _): (f64, f64) =
            sphere.direct(0.0, 0.0, route.azimuth, route.length / 2.0);
        assert_eq!(
            middle_latitude.is_sign_negative(),
            latitude.is_sign_negative()
        );
    }

    #[test]
    fn navigation_and_resampling_share_the_antipodal_route() {
        let sphere = Geodesic::new(7.0, 0.0);
        let start = Point::new_raw_xy(0.0, -30.0);
        let end = Point::new_raw_xy(180.0, 30.0);
        let route = checked_geodesic_route(&sphere, start, end).unwrap();
        let bearing =
            super::super::bearing::geodesic_bearing(&sphere, start.x, start.y, end.x, end.y)
                .unwrap();
        let (longitude, latitude, _) = super::super::bearing::geodesic_point_between(
            &sphere, start.x, start.y, end.x, end.y, 0.5, true,
        )
        .unwrap();
        let (route_latitude, route_longitude): (f64, f64) =
            sphere.direct(start.y, start.x, route.azimuth, route.length / 2.0);
        approx::assert_abs_diff_eq!(bearing, route.azimuth.rem_euclid(360.0), epsilon = 1e-12);
        approx::assert_abs_diff_eq!(longitude, route_longitude, epsilon = 1e-12);
        approx::assert_abs_diff_eq!(latitude, route_latitude, epsilon = 1e-12);
    }
}
