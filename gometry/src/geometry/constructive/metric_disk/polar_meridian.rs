//! Native-coordinate publication for locally conditioned polar meridians.

use crate::error::Result;
use crate::geographic::GeographicFrame;
use crate::geometry::{ExactDyadic, ExactRational};

/// Move an interior latitude toward its native pole while retaining its scale.
///
/// Spherical meridian travel is linear in angle. On an ellipsoid the native
/// pole gap times its angular unit must be below `4*EPSILON*(1-f)`: for
/// `0 <= f <= 0.5`, meridional-radius variation is then below binary64
/// working precision. The distance, axis and native ordinate are combined
/// before final coordinate rounding. Travel beyond the pole saturates there;
/// `None` leaves other travel to its owner.
pub(super) fn toward_pole(
    frame: GeographicFrame,
    latitude: f64,
    flattening: f64,
    distance: f64,
    measuring_axis: f64,
) -> Result<Option<f64>> {
    let pole = frame.pole();
    if latitude.abs() >= pole || !(0.0..=0.5).contains(&flattening) {
        return Ok(None);
    }
    let gap = pole - latitude.abs();
    let axis_ratio = 1.0 - flattening;
    let angular_gap = gap * frame.latitude_radians_per_unit();
    let local_limit = 4.0 * f64::EPSILON * axis_ratio;
    if flattening != 0.0 && angular_gap.partial_cmp(&local_limit) != Some(std::cmp::Ordering::Less)
    {
        return Ok(None);
    }

    let axis_ratio = ExactDyadic::one().try_subtract(ExactDyadic::from_f64(flattening))?;
    let displacement = ExactRational::new(
        ExactDyadic::from_f64(distance).try_product(&axis_ratio)?,
        ExactDyadic::from_f64(measuring_axis),
    )?;
    let native_displacement = if frame.latitude_unit().recognized_period().is_some() {
        // Conventional axes express the pole as an exact quarter turn. Keep
        // the quarter-turn tail through the native displacement.
        let quarter_turn = ExactDyadic::from_f64(std::f64::consts::FRAC_PI_2)
            .try_add(ExactDyadic::from_f64(6.123_233_995_736_766e-17))?
            .try_add(ExactDyadic::from_f64(-1.497_384_904_859_169_8e-33))?;
        displacement
            .try_product(&ExactRational::from_f64(pole))?
            .try_quotient(&ExactRational::from_dyadic(quarter_turn))?
    } else {
        displacement.try_quotient(&ExactRational::from_f64(frame.latitude_radians_per_unit()))?
    };
    let target = ExactRational::from_f64(latitude.abs()).try_add(&native_displacement)?;
    let target = if target.try_cmp(&ExactRational::from_f64(pole))?.is_ge() {
        pole
    } else {
        target.round()?
    };
    Ok(Some(latitude.signum() * target))
}

#[cfg(test)]
mod tests {
    use super::super::{DiskRadius, GeographicTravel};
    use super::*;
    use crate::crs::GeodesicMetric;
    use crate::geographic::AngularFactor;
    use crate::geometry::Point;
    use crate::geometry::space::GeometryModel;

    fn travel(
        frame: GeographicFrame,
        latitude: f64,
        flattening: f64,
        distance: f64,
        axis: f64,
    ) -> f64 {
        let metric =
            GeodesicMetric::from_retained("native angle", frame, axis, flattening, None).unwrap();
        let working = metric.unit_surface();
        let travel = GeographicTravel::new(&working, GeometryModel::Chart, "buffer");
        let radius = DiskRadius::from_parts(distance, 0)
            .unwrap()
            .quotient(axis)
            .unwrap();
        travel
            .polar_meridian_toward_pole(
                Point::new_raw_xy(0.0, latitude),
                radius,
                distance,
                axis,
                latitude.signum() * frame.pole(),
            )
            .unwrap()
            .expect("the admitted local polar meridian resolves the native latitude")
    }

    #[rstest::rstest]
    #[case::north(1.0)]
    #[case::south(-1.0)]
    fn retains_opposite_native_cells_for_equal_rounded_ratios(#[case] sign: f64) {
        let unit = AngularFactor::try_new("test angle", 0.11).unwrap();
        let frame = GeographicFrame::try_new(unit, unit, 0.0).unwrap();
        let latitude = sign * frame.pole().next_down();
        let inputs: [(f64, f64, f64); 2] = [
            (9.969_349_608_878_957e-17, 1.0, latitude),
            (
                9.969_349_608_878_959e-17,
                1.0_f64.next_up(),
                sign * frame.pole(),
            ),
        ];
        assert_eq!(
            (inputs[0].0 / inputs[0].1).to_bits(),
            (inputs[1].0 / inputs[1].1).to_bits()
        );
        for (distance, axis, expected) in inputs {
            assert_eq!(travel(frame, latitude, 0.02, distance, axis), expected);
        }
    }

    #[rstest::rstest]
    #[case::north(1.0)]
    #[case::south(-1.0)]
    fn conventional_degree_pole_cells_keep_the_native_anchor(#[case] sign: f64) {
        let frame = GeographicFrame::crs84();
        let latitude = sign * frame.pole().next_down();
        let gap_radians = (frame.pole() - latitude.abs()).to_radians();
        let axis_ratio = 1.0 - 1.0 / 298.257_223_563;
        for (fraction, expected) in [(0.25, latitude), (0.75, sign * frame.pole())] {
            let distance = gap_radians * fraction / axis_ratio;
            assert_eq!(
                travel(frame, latitude, 1.0 / 298.257_223_563, distance, 1.0),
                expected
            );
        }
    }

    #[rstest::rstest]
    #[case::north(1.0)]
    #[case::south(-1.0)]
    fn spherical_meridian_rounds_its_final_native_pole_cell(#[case] sign: f64) {
        let frame = GeographicFrame::crs84();
        let axis = 1_000_000.0;
        let radius = std::f64::consts::FRAC_PI_4;
        assert_eq!(
            travel(frame, sign * 45.0, 0.0, radius * axis, axis),
            sign * frame.pole()
        );
        let before = travel(frame, sign * 45.0, 0.0, (radius - 1e-8) * axis, axis);
        assert!(before.abs() < frame.pole());
        let expected = sign * (90.0 - 1e-8_f64.to_degrees());
        assert!((before - expected).abs() <= 32.0 * f64::EPSILON * frame.pole());
    }

    #[test]
    fn leaves_nonlocal_meridians_to_the_existing_travel_owner() {
        let unit = AngularFactor::try_new("test angle", 0.11).unwrap();
        let frame = GeographicFrame::try_new(unit, unit, 0.0).unwrap();
        let latitude = (0..16).fold(frame.pole(), |value, _| value.next_down());
        assert_eq!(
            toward_pole(frame, latitude, 0.02, 1e-16, 1.0).unwrap(),
            None
        );
    }
}
