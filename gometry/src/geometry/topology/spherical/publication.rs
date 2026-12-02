//! Native angular coordinate publication and its actual admitted direction.

use gometry_spherical_sys::Site;

use crate::error::Result;
use crate::geographic::GeographicFrame;
use crate::geometry::Point;

/// Encode one admitted angular record without another rounded normalization.
///
/// Both original input sites and generated publications use this codec. Source
/// curve evaluation retains its own original angular parameters separately.
pub(crate) fn site(frame: GeographicFrame, point: Point) -> Result<Site> {
    Ok(Site {
        coordinates: [point.x, point.y],
        ray: frame.spherical_direction(point)?,
    })
}

/// Publish a generated direction in native coordinates before re-admitting it.
pub(super) fn generated(frame: GeographicFrame, [x, y, z]: [f64; 3]) -> Result<Site> {
    let native = frame.point_from_spherical_direction([x, y, z])?;
    site(frame, native)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn represented_radian_seam_sides_are_actual_distinct_native_rays() {
        let radians = crate::geographic::AngularFactor::try_new("radian", 1.0).unwrap();
        let frame = GeographicFrame::try_new(radians, radians, 0.0).unwrap();
        for sign in [-1.0, 1.0] {
            let point = Point::new_raw_xy(sign * std::f64::consts::PI, 0.0);
            let actual = site(frame, point).unwrap();
            assert_eq!(actual.coordinates, [point.x, point.y]);
            assert_eq!(actual.ray[0], -1.0);
            assert_eq!(actual.ray[2], 0.0);
            // sin(the stored binary64 pi), independently evaluated from
            // mathematical pi by a 100-digit Machin-series calculation.
            let expected = sign * 1.224_646_799_147_353_2e-16;
            assert!((actual.ray[1] - expected).abs() <= expected.abs() * 8.0 * f64::EPSILON);
            let written = generated(frame, actual.ray).unwrap();
            assert_eq!(
                written.ray,
                site(
                    frame,
                    Point::new_raw_xy(written.coordinates[0], written.coordinates[1])
                )
                .unwrap()
                .ray
            );
            assert_eq!(written.ray[1].is_sign_positive(), sign.is_sign_positive());
        }
    }

    #[rstest::rstest]
    #[case::degree(std::f64::consts::PI / 180.0, 90.0)]
    #[case::grad(std::f64::consts::PI / 200.0, 100.0)]
    fn conventional_native_quarters_keep_exact_rays(#[case] factor: f64, #[case] quarter: f64) {
        let unit = crate::geographic::AngularFactor::try_new("conventional", factor).unwrap();
        let frame = GeographicFrame::try_new(unit, unit, 0.0).unwrap();
        for (multiple, ray) in [
            (-2.0, [-1.0, 0.0, 0.0]),
            (-1.0, [0.0, -1.0, 0.0]),
            (0.0, [1.0, 0.0, 0.0]),
            (1.0, [0.0, 1.0, 0.0]),
            (2.0, [-1.0, 0.0, 0.0]),
        ] {
            let actual = site(frame, Point::new_raw_xy(multiple * quarter, 0.0)).unwrap();
            assert_eq!(actual.ray, ray);
        }
    }

    #[test]
    fn arbitrary_unit_pole_neighbor_retains_its_held_factor_direction() {
        let unit = crate::geographic::AngularFactor::try_new("custom", 0.11).unwrap();
        let frame = GeographicFrame::try_new(unit, unit, 0.0).unwrap();
        let actual = site(frame, Point::new_raw_xy(0.0, frame.pole().next_down())).unwrap();
        // pi/2 - RN(native_pole).next_down() * the held binary64 0.11,
        // independently evaluated with 100-digit decimal arithmetic.
        let expected = 1.598_867_764_622_721_6e-16;
        assert!((actual.ray[0] - expected).abs() <= expected * 16.0 * f64::EPSILON);
        assert_eq!(actual.ray[1], 0.0);
        assert_eq!(
            site(frame, Point::new_raw_xy(0.0, frame.pole()))
                .unwrap()
                .ray,
            [0.0, 0.0, 1.0]
        );
    }

    #[test]
    fn pole_rays_follow_native_frame_identity_in_custom_angular_units() {
        let unit = crate::geographic::AngularFactor::try_new("custom", 0.007).unwrap();
        let frame = GeographicFrame::try_new(unit, unit, 13.25).unwrap();
        for sign in [-1.0, 1.0] {
            for longitude in [
                0.0,
                frame.longitude().half_period(),
                -frame.longitude().period(),
            ] {
                let point = Point::new_raw_xy(longitude, sign * frame.pole());
                let site = site(frame, point).unwrap();
                assert_eq!(site.coordinates, [point.x, point.y]);
                assert_eq!(site.ray, [0.0, 0.0, sign]);
            }
            let published = generated(frame, [0.0, 0.0, sign]).unwrap();
            assert_eq!(published.ray, [0.0, 0.0, sign]);
        }
    }
}
