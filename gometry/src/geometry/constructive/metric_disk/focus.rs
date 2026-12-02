//! Source-conditioned spherical normal travel near the first focal distance.
//!
//! Original source stations and tangents remain the caller's authority. This
//! owner retains the physical distance/axis ratio through its small cosine and
//! publishes the resulting numerical image in the original geographic frame.

use super::radius::DiskRadius;
use super::tangent::retained_direction;
use crate::error::Result;
use crate::geographic::GeographicFrame;
use crate::geometry::interval::{HALF_PI_LOWER, HALF_PI_UPPER};
use crate::geometry::{ExactDyadic, ExactRational, Point};

/// Selected-sphere travel with an unrounded physical distance/axis ratio.
pub(in crate::geometry::constructive) struct SphericalFocus {
    sine: ExactRational,
    cosine: ExactRational,
}

/// Working-resolution classification in the first spherical-focus neighborhood.
pub(in crate::geometry::constructive) enum SphericalFocusPhase {
    /// The retained distance is before the focus and supplies a normal image.
    Before(SphericalFocus),
    /// The retained distance is beyond the focus.
    Beyond,
    /// The cosine sign is not resolved at working precision.
    Unresolved,
}

impl SphericalFocus {
    /// Classify the first-focus neighborhood before narrowing the input ratio.
    /// Other distances keep their usual owner.
    pub(in crate::geometry::constructive) fn classify(
        distance: f64,
        axis: f64,
    ) -> Result<Option<SphericalFocusPhase>> {
        // π/2 = lower + tail + correction. Adjacent binary64 corrections
        // bracket the remaining mathematical constant, while retaining its
        // small difference from the original distance/axis ratio.
        const TAIL: f64 = 6.123_233_995_736_766e-17;
        const CORRECTION: f64 = -1.497_384_904_859_169_8e-33;

        let ratio = ExactRational::new(
            ExactDyadic::from_f64(distance.abs()),
            ExactDyadic::from_f64(axis),
        )?;
        let lower = HALF_PI_LOWER;
        if ratio
            .try_cmp(&ExactRational::from_f64(lower - 32.0 * f64::EPSILON))?
            .is_lt()
        {
            return Ok(None);
        }
        if ratio
            .try_cmp(&ExactRational::from_f64(HALF_PI_UPPER))?
            .is_gt()
        {
            return Ok(Some(SphericalFocusPhase::Beyond));
        }
        let base = ExactRational::from_f64(lower).try_add(&ExactRational::from_f64(TAIL))?;
        let phase = base
            .try_add(&ExactRational::from_f64(CORRECTION))?
            .try_subtract(&ratio)?;
        let phase_lower = base
            .try_add(&ExactRational::from_f64(CORRECTION.next_down()))?
            .try_subtract(&ratio)?;
        let phase_upper = base
            .try_add(&ExactRational::from_f64(CORRECTION.next_up()))?
            .try_subtract(&ratio)?;
        if phase_upper.try_cmp(&ExactRational::zero())?.is_lt() {
            return Ok(Some(SphericalFocusPhase::Beyond));
        }
        let error =
            DiskRadius::from_parts((CORRECTION.next_up() - CORRECTION).abs(), 0)?.product(32.0)?;
        if !phase_lower.try_cmp(&ExactRational::zero())?.is_gt()
            || !DiskRadius::from_rational_magnitude(&phase)?
                .compare(error)
                .is_gt()
        {
            return Ok(Some(SphericalFocusPhase::Unresolved));
        }
        // Retain the leading corrections as well: a later source/tangent
        // cancellation can expose them even though phase is very small.
        let square = phase.try_product(&phase)?;
        let sine = ExactRational::one()
            .try_subtract(&square.try_product(&ExactRational::from_f64(0.5))?)?;
        let cubic = phase.try_product(&square)?;
        let six = ExactRational::from_f64(6.0);
        let cosine = phase.try_subtract(&cubic.try_quotient(&six)?)?;
        Ok(Some(SphericalFocusPhase::Before(Self { sine, cosine })))
    }

    /// Publish the selected normal at one actual original station.
    ///
    /// `direction` is the unit physical east/north normal at `center`; it
    /// grants no source-parameter, field or endpoint authority. When native
    /// publication rounds an interior source station to a pole,
    /// `source_direction` retains its numerical normal-sphere direction.
    pub(in crate::geometry::constructive) fn at(
        &self,
        frame: GeographicFrame,
        center: Point,
        direction: [f64; 2],
        source_direction: Option<[f64; 3]>,
    ) -> Result<Point> {
        let (sine_latitude, cosine_latitude) = if let Some([x, y, z]) = source_direction {
            (
                ExactRational::from_f64(z),
                ExactRational::from_f64(x.hypot(y)),
            )
        } else {
            latitude_components(frame, center.y)?
        };
        let east = ExactRational::from_f64(direction[0]);
        let north = ExactRational::from_f64(direction[1]);
        let horizontal = cosine_latitude
            .try_product(&self.cosine)?
            .try_subtract(&sine_latitude.try_product(&north)?.try_product(&self.sine)?)?;
        let transverse = east.try_product(&self.sine)?;
        let vertical = sine_latitude.try_product(&self.cosine)?.try_add(
            &cosine_latitude
                .try_product(&north)?
                .try_product(&self.sine)?,
        )?;
        let (turn, horizontal_magnitude) =
            retained_direction(&transverse, &horizontal, direction[0])?;
        let longitude = native_longitude(
            frame,
            center.x,
            &turn,
            &horizontal,
            &transverse,
            direction[0],
        )?;
        let vertical_magnitude = DiskRadius::from_rational_magnitude(&vertical)?;
        let (latitude_angle, from_pole) = if vertical_magnitude
            .compare(horizontal_magnitude)
            .is_gt()
        {
            let horizontal = ExactRational::from_dyadic(horizontal_magnitude.temporary_dyadic());
            let vertical_abs = ExactRational::from_dyadic(vertical_magnitude.temporary_dyadic());
            let (colatitude, _) = retained_direction(&horizontal, &vertical_abs, 1.0)?;
            let native = ExactRational::from_f64(frame.pole()).try_subtract(
                &colatitude
                    .try_quotient(&ExactRational::from_f64(frame.latitude_radians_per_unit()))?,
            )?;
            (native, true)
        } else {
            let horizontal = ExactRational::from_dyadic(horizontal_magnitude.temporary_dyadic());
            let (angle, _) = retained_direction(&vertical, &horizontal, center.y)?;
            (
                angle.try_quotient(&ExactRational::from_f64(frame.latitude_radians_per_unit()))?,
                false,
            )
        };
        let sign = if from_pole {
            if vertical.try_cmp(&ExactRational::zero())?.is_lt() {
                -frame.latitude_orientation_sign()
            } else {
                frame.latitude_orientation_sign()
            }
        } else {
            frame.latitude_orientation_sign()
        };
        let latitude = latitude_angle
            .try_product(&ExactRational::from_f64(sign))?
            .round()?;
        Ok(Point::new_raw_xy(longitude, latitude))
    }
}

/// Trigonometric latitude components retaining small native angular factors.
fn latitude_components(
    frame: GeographicFrame,
    latitude: f64,
) -> Result<(ExactRational, ExactRational)> {
    let unit = ExactDyadic::from_f64(frame.latitude_radians_per_unit());
    let angle = ExactDyadic::from_f64(latitude)
        .try_product(&unit)?
        .try_product(&ExactDyadic::from_f64(frame.latitude_orientation_sign()))?;
    let gap = ExactDyadic::from_f64(frame.pole())
        .try_subtract(ExactDyadic::from_f64(latitude.abs()))?
        .try_product(&unit)?;
    let small = ExactDyadic::from_f64(f64::EPSILON.sqrt());
    if angle.clone().abs().cmp(&small).is_lt() {
        return Ok((ExactRational::from_dyadic(angle), ExactRational::one()));
    }
    if gap.cmp(&small).is_lt() {
        let sign = latitude.signum() * frame.latitude_orientation_sign();
        return Ok((
            ExactRational::from_f64(sign),
            ExactRational::from_dyadic(gap),
        ));
    }
    let (sine, cosine) = ExactRational::from_dyadic(angle).round()?.sin_cos();
    Ok((
        ExactRational::from_f64(sine),
        ExactRational::from_f64(cosine),
    ))
}

/// Add a physical longitude turn before reducing and rounding native units.
///
/// Close to a cardinal direction, form the native quarter- or half-turn and
/// the small source-conditioned residual separately. Rounding `atan2` first
/// can erase that residual before it cancels the original native longitude.
fn native_longitude(
    frame: GeographicFrame,
    source: f64,
    turn: &ExactRational,
    horizontal: &ExactRational,
    transverse: &ExactRational,
    zero_sign: f64,
) -> Result<f64> {
    let source = frame
        .longitude()
        .canonicalize(source)
        .map_err(|error| crate::crs::CrsError::invalid(error.to_string()))?
        .get();
    let axis = frame.longitude();
    let unit = ExactRational::from_f64(axis.radians_per_unit());
    let east = DiskRadius::from_rational_magnitude(transverse)?;
    let forward = DiskRadius::from_rational_magnitude(horizontal)?;
    let small = f64::EPSILON.sqrt();
    let zero = ExactRational::zero();
    let turn_native = if !east.is_zero() && forward.compare(east.product(small)?).is_lt() {
        // atan2(y,x) = sign(y)*π/2 - atan(x/y).
        let quarter = ExactRational::from_f64(axis.half_period())
            .try_product(&ExactRational::from_f64(0.5))?;
        let sign = if transverse.try_cmp(&zero)?.is_lt() {
            -1.0
        } else {
            1.0
        };
        quarter
            .try_product(&ExactRational::from_f64(sign))?
            .try_subtract(&horizontal.try_quotient(transverse)?.try_quotient(&unit)?)?
    } else if !forward.is_zero() && east.compare(forward.product(small)?).is_lt() {
        // atan2(y,x) is y/x near zero, with a signed half-turn for x < 0.
        let correction = transverse.try_quotient(horizontal)?.try_quotient(&unit)?;
        if horizontal.try_cmp(&zero)?.is_lt() {
            let sign = if transverse.is_zero() {
                zero_sign.signum()
            } else if transverse.try_cmp(&zero)?.is_lt() {
                -1.0
            } else {
                1.0
            };
            ExactRational::from_f64(axis.half_period())
                .try_product(&ExactRational::from_f64(sign))?
                .try_add(&correction)?
        } else {
            correction
        }
    } else {
        turn.try_quotient(&unit)?
    };
    let native = turn_native
        .try_product(&ExactRational::from_f64(frame.longitude_orientation_sign()))?
        .try_add(&ExactRational::from_f64(source))?;
    let half = ExactRational::from_f64(frame.longitude().half_period());
    let negative_half = ExactRational::zero().try_subtract(&half)?;
    let period = ExactRational::from_f64(frame.longitude().period());
    let native = if native.try_cmp(&half)?.is_ge() {
        native.try_subtract(&period)?
    } else if native.try_cmp(&negative_half)?.is_lt() {
        native.try_add(&period)?
    } else {
        native
    };
    Ok(frame
        .longitude()
        .canonicalize(native.round()?)
        .map_err(|error| crate::crs::CrsError::invalid(error.to_string()))?
        .get())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[rstest::rstest]
    #[case::west(90.0, -0.3, 1.0)]
    #[case::east(-90.0, 0.3, -1.0)]
    fn near_focus_quarter_turn_retains_the_native_longitude_residual(
        #[case] source: f64,
        #[case] east: f64,
        #[case] sign: f64,
    ) {
        let Some(SphericalFocusPhase::Before(focus)) =
            SphericalFocus::classify(6_134_899_525_417_045.0, 3_905_598_339_368_982.0).unwrap()
        else {
            panic!("the retained radius is before the focus")
        };
        let point = focus
            .at(
                GeographicFrame::crs84(),
                Point::new_raw_xy(source, 0.0),
                [east, (1.0_f64 - east * east).sqrt()],
                None,
            )
            .unwrap();
        // The independently calculated phase is about 2.43e-32 radians.
        assert!(sign * point.x > 1e-30 && sign * point.x < 1e-29);
    }

    #[test]
    fn near_focus_half_turn_keeps_its_native_longitude_residual() {
        let Some(SphericalFocusPhase::Before(focus)) =
            SphericalFocus::classify(6_134_899_525_417_045.0, 3_905_598_339_368_982.0).unwrap()
        else {
            panic!("the retained radius is before the focus")
        };
        let point = focus
            .at(
                GeographicFrame::crs84(),
                Point::new_raw_xy(180.0, 10.0),
                [1e-32, 1.0],
                None,
            )
            .unwrap();
        assert!(point.x < 0.0 && point.x > -1e-28);
    }
}
