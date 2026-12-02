//! Simultaneous sine and cosine on the first nomination grid. The short
//! alternating series consumes directed integer endpoints, not native trig.
//! General phases and precision refinements stay with the dyadic evaluator.

use super::{Bounds, ExactDyadic, ExactRational, ExactSign, Fixed, Result};
use crate::work::Work;

const BITS: u32 = 80;
const UNIT: u128 = 1 << BITS;

/// Recover an integer endpoint only when its original bits fit in a signed word.
fn integer(value: &ExactDyadic) -> Option<i128> {
    if value.is_zero() {
        return Some(0);
    }
    let shift = u32::try_from(value.exponent).ok()?;
    let mag = value.small_magnitude()?;
    if shift >= mag.leading_zeros() {
        return None;
    }
    let mag = (mag << shift) as i128;
    Some(if value.sign() == ExactSign::Negative {
        mag.wrapping_neg()
    } else {
        mag
    })
}

/// Outward product of two nonnegative grid ordinates. Each factor is at
/// most 2 units; the shifted 256-bit product fits without truncation.
fn product(a: u128, b: u128, ceil: bool) -> u128 {
    let (lo, hi) = a.carrying_mul(b, 0);
    let floor = (hi << (128 - BITS)) | (lo >> BITS);
    floor.wrapping_add(u128::from(ceil && lo & (UNIT - 1) != 0))
}

/// Both Taylor recurrences use the same enclosed z². For |z|≤1 cosine
/// and sinc stay positive, the first negative term is at most 1/2, and all
/// subsequent terms decrease. At one grid tick the remaining alternating
/// tail is at most that tick, exactly as in the unbounded recurrence.
fn series(square: [u128; 2], sinc: bool, work: &mut impl Work) -> Result<Bounds> {
    let mut term = [UNIT; 2];
    let mut sum = [UNIT; 2];
    let mut even = 2_u128;
    let mut subtract = true;
    loop {
        work.charge_into_error(2)?; // the 80-bit grid occupies two u64 limbs
        let divisor = even.wrapping_mul(if sinc {
            even.wrapping_add(1)
        } else {
            even.wrapping_sub(1)
        });
        #[expect(
            clippy::arithmetic_side_effects,
            reason = "the divisor is n(n±1) for even n >= 2; at |z| <= 1 the term reaches one grid tick before n=32"
        )]
        let lower = product(term[0], square[0], false) / divisor;
        let upper = product(term[1], square[1], true).div_ceil(divisor);
        term = [lower, upper];
        sum = if subtract {
            [sum[0].wrapping_sub(upper), sum[1].wrapping_sub(lower)]
        } else {
            [sum[0].wrapping_add(lower), sum[1].wrapping_add(upper)]
        };
        if upper <= 1 {
            return Ok(Bounds {
                lower: ExactDyadic::try_from_u128(false, sum[0].wrapping_sub(upper), 0)?,
                upper: ExactDyadic::try_from_u128(false, sum[1].wrapping_add(upper), 0)?,
            });
        }
        even = even.wrapping_add(2);
        subtract = !subtract;
    }
}

fn negated(value: Bounds) -> Bounds {
    Bounds {
        lower: value.upper.neg(),
        upper: value.lower.neg(),
    }
}

impl Fixed {
    /// A finite source angle expressed *only* in conventional quarter turns.
    /// Range reduction subtracts one exact quarter before multiplying by the
    /// existing pi enclosure. No contract is inferred from a rounded ray.
    pub(super) fn quarter_pair(
        &self,
        quarters: &ExactRational,
        work: &mut impl Work,
    ) -> Result<Option<[Bounds; 2]>> {
        if self.bits != i64::from(BITS) {
            return Ok(None);
        }
        let (numerator, denominator) = quarters.components();
        if numerator
            .cmp_magnitude_scaled_with_work(denominator, 1, work)?
            .is_gt()
        {
            return Ok(None);
        }
        let estimate = quarters.round_with_work(work)?;
        let quadrant = estimate.round_ties_even() as i32;
        // Either branch at a half-quarter would enclose the true result, but
        // the general evaluator owns ties in its own winding normalization.
        if (estimate - f64::from(quadrant)).abs() >= 0.5 {
            return Ok(None);
        }
        let residual =
            quarters.try_subtract_with_work(&ExactRational::from_f64(f64::from(quadrant)), work)?;
        let radians = self.multiply(
            &self.pi,
            &self
                .rational(&residual.try_product_with_work(&ExactRational::from_f64(0.5), work)?)?,
        )?;
        let (Some(a), Some(b)) = (integer(&radians.lower), integer(&radians.upper)) else {
            return Ok(None);
        };
        let hi = a.unsigned_abs().max(b.unsigned_abs());
        if hi > UNIT {
            return Ok(None);
        }
        let lo = if a <= 0 && b >= 0 {
            0
        } else {
            a.unsigned_abs().min(b.unsigned_abs())
        };
        let square = [product(lo, lo, false), product(hi, hi, true)];
        let sine = self.multiply(&radians, &series(square, true, work)?)?;
        let cosine = series(square, false, work)?;
        Ok(Some(match quadrant.rem_euclid(4) {
            0 => [sine, cosine],
            1 => [cosine, negated(sine)],
            2 => [negated(sine), negated(cosine)],
            _ => [negated(cosine), sine],
        }))
    }
}
