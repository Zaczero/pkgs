//! Binary64 spellings of attained source sites inside retained longitude intervals.
//!
//! This selects an equivalent source position, not a different metric minimum.
//! A binade's representable longitudes form a power-of-two lattice. Intersect
//! that lattice with the existing exact period class without enumerating turns.

use super::{
    ExactDyadic, ExactRational, GeographicFrame, Result, Work, split_rational_native_site_with_work,
};
use crate::geographic::retained_exact::sites::first_period_multiple_with_work;
use crate::geometry::numerics::product::exact_power_of_two;

/// Round a pole's longitude while retaining its actual source interval.
///
/// All longitudes are physically equivalent at a pole, but their original
/// source spellings and fields still belong to the selected interval.
pub(super) fn represented_pole_member(
    position: &ExactRational,
    lower: &ExactRational,
    upper: &ExactRational,
    work: &mut impl Work,
) -> Result<Option<f64>> {
    let mut point = position.round_with_work(work)?;
    if ExactRational::from_f64(point)
        .try_cmp_with_work(lower, work)?
        .is_lt()
    {
        point = lower.round_with_work(work)?;
        if ExactRational::from_f64(point)
            .try_cmp_with_work(lower, work)?
            .is_lt()
        {
            point = point.next_up();
        }
    } else if ExactRational::from_f64(point)
        .try_cmp_with_work(upper, work)?
        .is_gt()
    {
        point = upper.round_with_work(work)?;
        if ExactRational::from_f64(point)
            .try_cmp_with_work(upper, work)?
            .is_gt()
        {
            point = point.next_down();
        }
    }
    if !point.is_finite() {
        return Ok(None);
    }
    let represented = ExactRational::from_f64(point);
    Ok((represented.try_cmp_with_work(lower, work)?.is_ge()
        && represented.try_cmp_with_work(upper, work)?.is_le())
    .then_some(point))
}

/// Find a representable alias in the closed original longitude interval.
pub(super) fn represented_alias(
    frame: GeographicFrame,
    position: &ExactRational,
    lower: &ExactRational,
    upper: &ExactRational,
    work: &mut impl Work,
) -> Result<Option<f64>> {
    let axis = frame.longitude();
    let (phase, _) =
        split_rational_native_site_with_work(position, axis.period(), axis.half_period(), work)?;
    let zero = ExactRational::zero();
    let mut best = if upper.try_cmp_with_work(&zero, work)?.is_ge() {
        let lower = if lower.try_cmp_with_work(&zero, work)?.is_gt() {
            lower
        } else {
            &zero
        };
        positive_alias(&phase, lower, upper, frame, work)?
    } else {
        None
    };
    if lower.try_cmp_with_work(&zero, work)?.is_lt() {
        let negative_lower = if upper.try_cmp_with_work(&zero, work)?.is_lt() {
            zero.try_subtract_with_work(upper, work)?
        } else {
            ExactRational::zero()
        };
        let negative_upper = zero.try_subtract_with_work(lower, work)?;
        let negative_phase = zero.try_subtract_with_work(&phase, work)?;
        if let Some(candidate) = positive_alias(
            &negative_phase,
            &negative_lower,
            &negative_upper,
            frame,
            work,
        )? {
            let candidate = -candidate;
            if best.is_none_or(|best| candidate.abs() < best.abs()) {
                best = Some(candidate);
            }
        }
    }
    Ok(best)
}

/// Smallest nonnegative represented alias in an admitted nonnegative interval.
#[expect(
    clippy::arithmetic_side_effects,
    reason = "binary64 exponents fit i32, and the positive period's at-most-53-bit significand bounds every integer product to 106 bits"
)]
fn positive_alias(
    phase: &ExactRational,
    lower: &ExactRational,
    upper: &ExactRational,
    frame: GeographicFrame,
    work: &mut impl Work,
) -> Result<Option<f64>> {
    let axis = frame.longitude();
    let period = ExactDyadic::from_f64(axis.period());
    let odd = period
        .small_magnitude()
        .expect("a binary64 significand fits u128");
    let period_unit = ExactRational::from_f64(exact_power_of_two(
        i32::try_from(period.exponent).expect("a binary64 period exponent fits i32"),
    ));
    let mut lower = lower.try_clone_with_work(work)?;
    loop {
        let mut first = lower.round_with_work(work)?;
        if ExactRational::from_f64(first)
            .try_cmp_with_work(&lower, work)?
            .is_lt()
        {
            first = first.next_up();
        }
        if !first.is_finite()
            || ExactRational::from_f64(first)
                .try_cmp_with_work(upper, work)?
                .is_gt()
        {
            return Ok(None);
        }
        let smallest_grid = i64::from(f64::MIN_EXP) - i64::from(f64::MANTISSA_DIGITS);
        let grid_exponent = if first == 0.0 {
            smallest_grid
        } else {
            let value = ExactDyadic::from_f64(first);
            let significand = value
                .small_magnitude()
                .expect("a binary64 significand fits u128");
            let top = value.exponent + i64::from(significand.bit_width()) - 1;
            (top - i64::from(f64::MANTISSA_DIGITS - 1)).max(smallest_grid)
        };
        let grid = exact_power_of_two(
            i32::try_from(grid_exponent).expect("a binary64 grid exponent fits i32"),
        );
        let (base, step, half) = if grid_exponent <= period.exponent {
            if !phase
                .try_quotient_with_work(&ExactRational::from_f64(grid), work)?
                .is_integer()
            {
                return Ok(None);
            }
            (
                phase.try_clone_with_work(work)?,
                axis.period(),
                axis.half_period(),
            )
        } else {
            let scaled = phase.try_quotient_with_work(&period_unit, work)?;
            if !scaled.is_integer() {
                return Ok(None);
            }
            // The canonical phase is at most half a period, so this exact
            // integer has at most 53 bits. The odd period significand is also
            // at most 53 bits; modular products therefore fit in u128.
            let numerator = scaled.round_with_work(work)? as i64;
            let residue = i128::from(numerator).rem_euclid(odd as i128) as u128;
            let power = u32::try_from(grid_exponent - period.exponent)
                .expect("binary64 exponent differences fit u32");
            let inverse = modular_power(odd.div_ceil(2), power, odd);
            let index = residue * inverse % odd;
            let step = odd as f64 * grid;
            (
                ExactRational::from_f64(index as f64 * grid),
                step,
                step * 0.5,
            )
        };
        let low = lower.try_subtract_with_work(&base, work)?;
        let high = upper.try_subtract_with_work(&base, work)?;
        let Some(shift) = first_period_multiple_with_work(&low, &high, step, half, work)? else {
            return Ok(None);
        };
        let candidate = base.try_add_with_work(&shift, work)?;
        let rounded = candidate.round_with_work(work)?;
        let represented = ExactRational::from_f64(rounded);
        if represented.try_cmp_with_work(&candidate, work)?.is_eq() {
            return Ok(Some(rounded));
        }
        let next = if represented.try_cmp_with_work(&candidate, work)?.is_lt() {
            rounded.next_up()
        } else {
            rounded
        };
        if !next.is_finite() {
            return Ok(None);
        }
        // An alias within the current binade is already represented by its
        // grid. Failure to narrow exactly advances to a coarser binade.
        debug_assert!(next > first);
        lower = ExactRational::from_f64(next);
    }
}

/// Modular powers with a positive at-most-53-bit modulus.
#[expect(
    clippy::arithmetic_side_effects,
    reason = "the positive binary64-period modulus is at most 53 bits, so residue products fit u128 and remainder divisors are nonzero"
)]
const fn modular_power(mut base: u128, mut power: u32, modulus: u128) -> u128 {
    let mut value = 1 % modulus;
    while power != 0 {
        if power & 1 != 0 {
            value = value * base % modulus;
        }
        power >>= 1;
        base = base * base % modulus;
    }
    value
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::geometry::Point;
    use crate::work::Unmetered;

    #[rstest::rstest]
    #[case::degrees(std::f64::consts::PI / 180.0)]
    #[case::grads(std::f64::consts::PI / 200.0)]
    #[case::radians(1.0)]
    fn represented_alias_keeps_the_actual_interval_and_physical_site(
        #[case] radians_per_unit: f64,
    ) {
        let unit = crate::geographic::AngularFactor::try_new("angle", radians_per_unit).unwrap();
        let frame = GeographicFrame::try_new(unit, unit, 0.0).unwrap();
        for (lower, upper) in [(2.5e17, 7.5e17), (-7.5e17, -2.5e17)] {
            let value = represented_alias(
                frame,
                &ExactRational::from_f64(48.0),
                &ExactRational::from_f64(lower),
                &ExactRational::from_f64(upper),
                &mut Unmetered,
            )
            .unwrap()
            .unwrap();
            assert!((lower..=upper).contains(&value));
            assert!(
                frame
                    .same_physical_site(Point::new_raw_xy(value, 0.0), Point::new_raw_xy(48.0, 0.0))
                    .unwrap()
            );
        }
    }

    #[test]
    fn represented_alias_advances_when_the_first_alias_crosses_a_binade() {
        let boundary = 2.0_f64.powi(58);
        let frame = GeographicFrame::crs84();
        let value = represented_alias(
            frame,
            &ExactRational::from_f64(64.0),
            &ExactRational::from_f64(boundary - 256.0),
            &ExactRational::from_f64(boundary + 4096.0),
            &mut Unmetered,
        )
        .unwrap()
        .unwrap();
        assert!((boundary - 256.0..=boundary + 4096.0).contains(&value));
        assert!(
            frame
                .same_physical_site(Point::new_raw_xy(value, 0.0), Point::new_raw_xy(64.0, 0.0))
                .unwrap()
        );
    }

    #[test]
    fn represented_alias_does_not_leave_a_window_with_no_matching_binary64_site() {
        assert!(
            represented_alias(
                GeographicFrame::crs84(),
                &ExactRational::from_f64(48.0),
                &ExactRational::from_f64(1e18 - 512.0),
                &ExactRational::from_f64(1e18),
                &mut Unmetered,
            )
            .unwrap()
            .is_none()
        );
    }
}
