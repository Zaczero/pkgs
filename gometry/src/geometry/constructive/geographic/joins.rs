//! Local spherical inside contacts on the actual directed normal curves.
//!
//! The original normal provider evaluates the resulting source-foot displacement;
//! this owner chooses the Euclidean-continuous contact branch and its joint domain.

use super::super::metric_disk::DiskRadius;
use crate::error::Result;
use crate::geometry::{ExactDyadic, GeometryErrorKind};

/// Source-foot travel backwards from the incoming corner, forwards from outgoing.
///
/// Both directions refer to the original forward carrier. The local contact
/// exists only below the corner's joint critical distance; its displacement
/// never exceeds a quarter turn. No source-extent quotient is formed here.
pub(super) fn inside_trim(
    before: [f64; 2],
    after: [f64; 2],
    radius: DiskRadius,
) -> Result<DiskRadius> {
    let [sine_half, cosine_half] = half_turn(before, after)?;
    let dot = before[0] * after[0] + before[1] * after[1];
    let critical = critical_radius(sine_half, cosine_half, dot)?;
    // This fixed binary64 computation has a working-precision transition band,
    // not an exact geodesic certificate. Do not label an unresolved tangency as
    // a proved missing contact or select its distant branch.
    let roundoff = 32.0 * f64::EPSILON;
    if radius.compare(critical.product(1.0 + roundoff)?).is_gt() {
        return Err(missing_contact());
    }
    if !radius.compare(critical.product(1.0 - roundoff)?).is_lt() {
        return Err(unresolved_contact());
    }
    // Factor whichever subtraction is well scaled. Near a reversal, both
    // cosine_half and sin(radius) can be below binary64. Near a straight
    // continuation, sin(radius) can round to one while cos(radius) remains useful.
    let (numerator, height) = if dot < 0.0 {
        let ratio = sine(radius)?.quotient_radius(cosine_half)?;
        let value = ratio.scaled(1.0);
        let height = ((1.0 - value) * (1.0 + value)).sqrt();
        (ratio.product_radius(sine_half)?, height)
    } else {
        let cosine = radius.scaled(1.0).cos();
        let half = sine_half.scaled(1.0);
        let height = ((cosine - half) * (cosine + half)).sqrt();
        (sine(radius)?.product_radius(sine_half)?, height)
    };
    if !height.is_finite() || height <= 0.0 {
        return Err(unresolved_contact());
    }
    let tangent = numerator.quotient(height)?;
    let value = tangent.scaled(1.0);
    if value < f64::EPSILON.sqrt() {
        Ok(tangent)
    } else {
        DiskRadius::from_parts(value.atan(), 0)
    }
}

/// Whether a spherical inside corner is strictly beyond its local contact.
pub(super) fn inside_contact_missing(
    before: [f64; 2],
    after: [f64; 2],
    radius: DiskRadius,
) -> Result<bool> {
    let [sine_half, cosine_half] = half_turn(before, after)?;
    let dot = before[0] * after[0] + before[1] * after[1];
    let critical = critical_radius(sine_half, cosine_half, dot)?;
    Ok(radius
        .compare(critical.product(1.0 + 32.0 * f64::EPSILON)?)
        .is_gt())
}

/// Error for a proven missing local inside contact.
pub(super) fn missing_contact() -> crate::error::Error {
    GeometryErrorKind::message(
        "offset_curve: incident normals have no admissible local inside contact",
    )
}

/// Local radius at which the spherical inside-contact branches meet.
fn critical_radius(sine_half: DiskRadius, cosine_half: DiskRadius, dot: f64) -> Result<DiskRadius> {
    let critical = if dot < 0.0 {
        let ratio = cosine_half.quotient_radius(sine_half)?;
        let value = ratio.scaled(1.0);
        if value < f64::EPSILON.sqrt() {
            ratio
        } else {
            DiskRadius::from_parts(value.atan(), 0)?
        }
    } else {
        DiskRadius::from_parts(cosine_half.scaled(1.0).atan2(sine_half.scaled(1.0)), 0)?
    };
    Ok(critical)
}

/// Retained sine and cosine of half a nonzero, nonreversing physical turn.
pub(super) fn half_turn(before: [f64; 2], after: [f64; 2]) -> Result<[DiskRadius; 2]> {
    let cross = tangent_cross(before, after)?;
    let dot = before[0] * after[0] + before[1] * after[1];
    let norm = before[0].hypot(before[1]) * after[0].hypot(after[1]);
    if dot < 0.0 {
        Ok([
            DiskRadius::from_parts(((norm - dot) / (2.0 * norm)).clamp(0.0, 1.0).sqrt(), 0)?,
            cross.quotient((2.0 * norm * (norm - dot)).sqrt())?,
        ])
    } else {
        Ok([
            cross.quotient((2.0 * norm * (norm + dot)).sqrt())?,
            DiskRadius::from_parts(((norm + dot) / (2.0 * norm)).clamp(0.0, 1.0).sqrt(), 0)?,
        ])
    }
}

fn unresolved_contact() -> crate::error::Error {
    GeometryErrorKind::message(
        "offset_curve: local inside contact is unresolved at working precision",
    )
}

/// Sine of a positive retained local angle without erasing a subnormal phase.
fn sine(angle: DiskRadius) -> Result<DiskRadius> {
    let value = angle.scaled(1.0);
    if value < f64::EPSILON.sqrt() {
        Ok(angle)
    } else {
        angle.product(value.sin() / value)
    }
}

/// Absolute determinant magnitude, retaining cancellation and exponent range.
fn tangent_cross(before: [f64; 2], after: [f64; 2]) -> Result<DiskRadius> {
    let first = before[0] * after[1];
    let second = before[1] * after[0];
    let difference = (first - second).abs();
    // A sign filter alone would allow a badly conditioned magnitude. Use the
    // float magnitude only when cancellation costs at most two binary digits.
    if difference > 0.25 * (first.abs() + second.abs()) {
        return DiskRadius::from_parts(difference, 0);
    }
    let exact = ExactDyadic::from_f64(before[0])
        .try_product(&ExactDyadic::from_f64(after[1]))?
        .try_subtract(
            ExactDyadic::from_f64(before[1]).try_product(&ExactDyadic::from_f64(after[0]))?,
        )?
        .abs();
    debug_assert!(!exact.is_zero(), "inside corners have a nonzero turn");
    DiskRadius::from_dyadic_magnitude(exact)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn tiny_inside_turn_keeps_its_half_angle_before_native_scaling() {
        let small = f64::from_bits(1);
        let radius = DiskRadius::from_parts(1.0, -1100).unwrap();
        let trim = inside_trim([1.0, 0.0], [1.0, small], radius).unwrap();
        // 2^-1100 times the half turn 2^-1075.
        let expected = DiskRadius::from_parts(1.0, -2175).unwrap();
        assert!(!trim.is_zero());
        // The half angle uses numerical tangent norms; compare the retained
        // magnitudes before either is rounded to a binary64 distance.
        assert!((trim.ratio(expected) - 1.0).abs() <= 8.0 * f64::EPSILON);
    }

    #[test]
    fn underflowing_radius_and_near_reversal_have_an_ordinary_local_contact() {
        let small = f64::from_bits(1);
        let radius = DiskRadius::from_parts(small, 0)
            .unwrap()
            .product(0.25)
            .unwrap();
        assert_eq!(radius.scaled(1.0), 0.0);
        let trim = inside_trim([1.0, 0.0], [-1.0, small], radius).unwrap();
        assert!((trim.scaled(1.0) - std::f64::consts::FRAC_PI_6).abs() < 4.0 * f64::EPSILON);
    }
}
