//! Exact sums of products of finite binary64 coordinates.

use std::cmp::Ordering;

const LIMB_BITS: usize = u64::BITS as usize;
const ADDRESS_BITS: usize = usize::BITS as usize;
const BINARY64_SIGNIFICAND_BITS: usize = 53;
const BINARY64_MIN_EXPONENT: i32 = -1074;
const BINARY64_MAX_DECOMPOSED_EXPONENT: i32 = 971;
pub(crate) const PRODUCT_MIN_EXP: i32 = 2 * BINARY64_MIN_EXPONENT;
const CUBIC_MIN_EXP: i32 = 3 * BINARY64_MIN_EXPONENT;
const PAIR_PRODUCTS_PER_EDGE: usize = 2;
const MOMENT_PRODUCTS_PER_EDGE: usize = 4;
const CUBIC_POST_SUM_CARRY_BITS: usize = 2;

const fn max_product_shift(factors: usize, min_exponent: i32) -> usize {
    let factor_count = factors as i32;
    let exponent_span = factor_count
        .checked_mul(BINARY64_MAX_DECOMPOSED_EXPONENT)
        .expect("binary64 product exponent span fits i32");
    let exponent_span = exponent_span
        .checked_sub(min_exponent)
        .expect("binary64 product exponent span fits i32");
    assert!(exponent_span >= 0);
    exponent_span as usize
}

const fn max_product_bits(factors: usize, min_exponent: i32) -> usize {
    let significand_bits = factors
        .checked_mul(BINARY64_SIGNIFICAND_BITS)
        .expect("binary64 product significand width fits usize");
    max_product_shift(factors, min_exponent)
        .checked_add(significand_bits)
        .expect("binary64 product width fits usize")
}

const PAIR_PRODUCT_BITS: usize = max_product_bits(2, PRODUCT_MIN_EXP);
const CUBIC_PRODUCT_BITS: usize = max_product_bits(3, CUBIC_MIN_EXP);
const PAIR_MAX_PRODUCT_SHIFT: usize = max_product_shift(2, PRODUCT_MIN_EXP);
const CUBIC_MAX_PRODUCT_SHIFT: usize = max_product_shift(3, CUBIC_MIN_EXP);

const fn power_of_two_bits(value: usize) -> usize {
    assert!(value.is_power_of_two());
    value.trailing_zeros() as usize
}

const fn required_limbs(
    product_bits: usize,
    address_bits: usize,
    products_per_edge: usize,
    extra_bits: usize,
) -> usize {
    let bits = product_bits
        .checked_add(address_bits)
        .expect("exact product-sum capacity arithmetic fits usize");
    let bits = bits
        .checked_add(power_of_two_bits(products_per_edge))
        .expect("exact product-sum capacity arithmetic fits usize");
    let bits = bits
        .checked_add(extra_bits)
        .expect("exact product-sum capacity arithmetic fits usize");
    bits.checked_add(LIMB_BITS - 1)
        .expect("exact product-sum limb rounding fits usize")
        / LIMB_BITS
}

macro_rules! signed_accumulator_methods {
    ($limbs:ident $(, $visibility:vis)?) => {
        $($visibility)? fn ordering(&self) -> Ordering {
            cmp_magnitude(&self.positive, &self.negative)
        }

        $($visibility)? fn signed_magnitude(&self) -> (Ordering, [u64; $limbs]) {
            match self.ordering() {
                Ordering::Equal => (Ordering::Equal, [0; $limbs]),
                Ordering::Greater => (
                    Ordering::Greater,
                    subtract_magnitude(&self.positive, &self.negative),
                ),
                Ordering::Less => (
                    Ordering::Less,
                    subtract_magnitude(&self.negative, &self.positive),
                ),
            }
        }

        $($visibility)? fn merge_signed(&mut self, source: &Self, negate: bool) {
            if negate {
                add_words(&mut self.positive, &source.negative);
                add_words(&mut self.negative, &source.positive);
            } else {
                add_words(&mut self.positive, &source.positive);
                add_words(&mut self.negative, &source.negative);
            }
        }
    };
}

const _: () = assert!(ADDRESS_BITS == 32 || ADDRESS_BITS == 64);

pub(crate) const LIMBS: usize =
    required_limbs(PAIR_PRODUCT_BITS, ADDRESS_BITS, PAIR_PRODUCTS_PER_EDGE, 64);
const CUBIC_LIMBS: usize = required_limbs(
    CUBIC_PRODUCT_BITS,
    ADDRESS_BITS,
    MOMENT_PRODUCTS_PER_EDGE,
    CUBIC_POST_SUM_CARRY_BITS,
);

/// Finite binary64 pair products share quantum 2^-2148 and have integer
/// magnitude below 2^4196. A `usize`-addressable edge population has fewer
/// than 2^ADDRESS_BITS edges; two products per edge therefore need
/// `4196 + ADDRESS_BITS + 1` bits. The additional 64 bits cover signed-i64
/// chart-lift multipliers and four products per edge in lifted ring area signs.
#[derive(Clone)]
pub(crate) struct ExactSum {
    positive: [u64; LIMBS],
    negative: [u64; LIMBS],
}

impl ExactSum {
    pub(crate) const fn negate(&mut self) {
        std::mem::swap(&mut self.positive, &mut self.negative);
    }

    pub(crate) fn compare_positive_magnitude(&self, magnitude: &[u64; LIMBS]) -> Ordering {
        cmp_magnitude(magnitude, &self.positive)
    }

    pub(crate) const fn zero() -> Self {
        Self {
            positive: [0; LIMBS],
            negative: [0; LIMBS],
        }
    }

    pub(crate) fn add_product(&mut self, lhs: f64, rhs: f64) {
        self.accumulate_product(false, lhs, rhs);
    }

    pub(crate) fn subtract_product(&mut self, lhs: f64, rhs: f64) {
        self.accumulate_product(true, lhs, rhs);
    }

    fn accumulate_product(&mut self, subtract: bool, lhs: f64, rhs: f64) {
        debug_assert!(lhs.is_finite() && rhs.is_finite());
        let (lhs_negative, lhs_mantissa, lhs_exponent) = decompose(lhs);
        let (rhs_negative, rhs_mantissa, rhs_exponent) = decompose(rhs);
        if lhs_mantissa == 0 || rhs_mantissa == 0 {
            return;
        }
        let negative = subtract ^ lhs_negative ^ rhs_negative;
        // Each binary64 significand has at most 53 bits, so this product fits
        // in the 128-bit temporary without discarding any significant bit.
        let product = u128::from(lhs_mantissa).wrapping_mul(u128::from(rhs_mantissa));
        let shift = usize::try_from(
            lhs_exponent
                .wrapping_add(rhs_exponent)
                .wrapping_sub(PRODUCT_MIN_EXP),
        )
        .expect("finite f64 product fits the fixed exact accumulator");
        add_shifted_product(
            if negative {
                &mut self.negative
            } else {
                &mut self.positive
            },
            product,
            shift,
        );
    }

    pub(crate) fn add_cross(&mut self, x0: f64, y0: f64, x1: f64, y1: f64) {
        self.add_product(x0, y1);
        self.subtract_product(x1, y0);
    }

    pub(crate) fn add_scaled_product(&mut self, lhs: f64, rhs: f64, scale: i64, subtract: bool) {
        let (lhs_negative, lhs_mantissa, lhs_exponent) = decompose(lhs);
        let (rhs_negative, rhs_mantissa, rhs_exponent) = decompose(rhs);
        let magnitude = u128::from(scale.unsigned_abs());
        if lhs_mantissa == 0 || rhs_mantissa == 0 || magnitude == 0 {
            return;
        }
        let negative = subtract ^ lhs_negative ^ rhs_negative ^ (scale < 0);
        let product = u128::from(lhs_mantissa).wrapping_mul(u128::from(rhs_mantissa));
        let shift = usize::try_from(
            lhs_exponent
                .wrapping_add(rhs_exponent)
                .wrapping_sub(PRODUCT_MIN_EXP),
        )
        .expect("finite scaled product fits the exact accumulator");
        let target = if negative {
            &mut self.negative
        } else {
            &mut self.positive
        };
        add_shifted_product(
            target,
            (product & u128::from(u64::MAX)).wrapping_mul(magnitude),
            shift,
        );
        add_shifted_product(
            target,
            (product >> 64).wrapping_mul(magnitude),
            shift.wrapping_add(64),
        );
    }

    /// Round doubled area `/ 2` to binary64, ties-to-even. Exact zero and
    /// either-signed underflow become `+0.0`; overflow becomes `±∞`.
    pub(crate) fn round_to_area(&self) -> f64 {
        let (sign, magnitude) = self.signed_magnitude();
        if sign == Ordering::Equal {
            return 0.0;
        }
        let value = round_nonnegative(&magnitude, PRODUCT_MIN_EXP - 1);
        if value == 0.0 {
            0.0
        } else if sign == Ordering::Less {
            -value
        } else {
            value
        }
    }

    /// Round this exact product sum to binary64, ties-to-even. Exact zero is
    /// canonical `+0.0`; a nonzero negative result that underflows keeps its
    /// `-0.0` sign. The caller owns finite-coordinate admission for infinity.
    pub(crate) fn round_to_binary64(&self) -> f64 {
        self.round_scaled_to_binary64(0)
    }

    /// Round after multiplying by `2^shift`, without rounding the unscaled sum first.
    /// `shift` is a binary64 normalization shift (or the sum of two such shifts),
    /// in `-2046..=2044`.
    #[expect(
        clippy::arithmetic_side_effects,
        reason = "two binary64 normalization shifts added to the product quantum fit i32"
    )]
    pub(in crate::geometry) fn round_scaled_to_binary64(&self, shift: i32) -> f64 {
        let (sign, magnitude) = self.signed_magnitude();
        if sign == Ordering::Equal {
            return 0.0;
        }
        let value = round_nonnegative(&magnitude, PRODUCT_MIN_EXP + shift);
        if sign == Ordering::Less {
            -value
        } else {
            value
        }
    }

    signed_accumulator_methods!(LIMBS, pub(crate));
}

/// Exact signed centroid sums over stored binary64 coordinates.  Area is a
/// degree-two dyadic sum; each moment is degree three and is rounded only by
/// [`Self::finish`].
#[derive(Clone)]
pub(crate) struct ExactCentroidSums {
    area: ExactSum,
    x: ExactCubicSum,
    y: ExactCubicSum,
}

impl ExactCentroidSums {
    pub(crate) const fn zero() -> Self {
        Self {
            area: ExactSum::zero(),
            x: ExactCubicSum::zero(),
            y: ExactCubicSum::zero(),
        }
    }

    pub(crate) fn add_edge(&mut self, x0: f64, y0: f64, x1: f64, y1: f64) {
        self.area.add_product(x0, y1);
        self.area.subtract_product(x1, y0);
        // (x0*y1 - x1*y0) * (x0 + x1)
        self.x.add_product(x0, x0, y1);
        self.x.add_product(x0, x1, y1);
        self.x.subtract_product(x0, x1, y0);
        self.x.subtract_product(x1, x1, y0);
        // (x0*y1 - x1*y0) * (y0 + y1)
        self.y.add_product(x0, y0, y1);
        self.y.add_product(x0, y1, y1);
        self.y.subtract_product(x1, y0, y0);
        self.y.subtract_product(x1, y0, y1);
    }

    /// Shells contribute positive area and holes negative area, irrespective
    /// of their input winding.  The raw exact area is the orientation owner.
    pub(crate) fn merge_ring(&mut self, ring: &Self, hole: bool) {
        let ordering = ring.area.ordering();
        if ordering == Ordering::Equal {
            return;
        }
        let negate = (ordering == Ordering::Less) ^ hole;
        self.area.merge_signed(&ring.area, negate);
        self.x.merge_signed(&ring.x, negate);
        self.y.merge_signed(&ring.y, negate);
    }

    pub(crate) fn finish(&self) -> Option<(f64, f64)> {
        let (area_sign, area) = self.area.signed_magnitude();
        if area_sign == Ordering::Equal {
            return None;
        }
        Some((
            exact_centroid_quotient(&self.x, &area, area_sign)?,
            exact_centroid_quotient(&self.y, &area, area_sign)?,
        ))
    }

    /// Finish the centroid together with the rounded absolute area used as
    /// its component weight. Both values come from this one accumulation.
    pub(crate) fn finish_with_area(&self) -> Option<(f64, f64, f64)> {
        let (x, y) = self.finish()?;
        Some((self.area.round_to_area().abs(), x, y))
    }
}

/// Triple products share quantum 2^-3222 and have integer magnitude below
/// 2^6294. Four terms per `usize`-addressable edge, plus one carry bit for
/// each later doubling and adjacent-candidate boundary, are included in
/// [`CUBIC_LIMBS`].
#[derive(Clone)]
struct ExactCubicSum {
    positive: [u64; CUBIC_LIMBS],
    negative: [u64; CUBIC_LIMBS],
}

impl ExactCubicSum {
    const fn zero() -> Self {
        Self {
            positive: [0; CUBIC_LIMBS],
            negative: [0; CUBIC_LIMBS],
        }
    }

    fn add_product(&mut self, a: f64, b: f64, c: f64) {
        self.accumulate_product(false, a, b, c);
    }

    fn subtract_product(&mut self, a: f64, b: f64, c: f64) {
        self.accumulate_product(true, a, b, c);
    }

    fn accumulate_product(&mut self, subtract: bool, a: f64, b: f64, c: f64) {
        debug_assert!(a.is_finite() && b.is_finite() && c.is_finite());
        let (an, am, ae) = decompose(a);
        let (bn, bm, be) = decompose(b);
        let (cn, cm, ce) = decompose(c);
        if am == 0 || bm == 0 || cm == 0 {
            return;
        }
        let shift = usize::try_from(
            ae.wrapping_add(be)
                .wrapping_add(ce)
                .wrapping_sub(CUBIC_MIN_EXP),
        )
        .expect("finite cubic product fits");
        debug_assert!(shift <= CUBIC_MAX_PRODUCT_SHIFT);
        let product = multiply_three(am, bm, cm);
        let negative = subtract ^ an ^ bn ^ cn;
        add_shifted_words(
            if negative {
                &mut self.negative
            } else {
                &mut self.positive
            },
            &product,
            shift,
        );
    }

    signed_accumulator_methods!(CUBIC_LIMBS);
}

fn multiply_three(a: u64, b: u64, c: u64) -> [u64; 3] {
    // Inputs are 53-bit binary64 significands. Every partial product below is
    // less than 2^128; the split limbs retain the full 159-bit triple product.
    let first = u128::from(a).wrapping_mul(u128::from(b));
    let low = u128::from(first as u64).wrapping_mul(u128::from(c));
    let high = u128::from((first >> 64) as u64).wrapping_mul(u128::from(c));
    let (middle, carry) = ((low >> 64) as u64).overflowing_add(high as u64);
    [
        low as u64,
        middle,
        ((high >> 64) as u64).wrapping_add(u64::from(carry)),
    ]
}

fn exact_centroid_quotient(
    moment: &ExactCubicSum,
    area: &[u64; LIMBS],
    area_sign: Ordering,
) -> Option<f64> {
    let (moment_sign, magnitude) = moment.signed_magnitude();
    if moment_sign == Ordering::Equal {
        return Some(0.0);
    }
    let negative = (moment_sign == Ordering::Less) ^ (area_sign == Ordering::Less);
    let max_bits = f64::MAX.to_bits();
    let max_product = area_candidate_product(area, f64::MAX);
    let bits = match cmp_magnitude(&magnitude, &max_product) {
        Ordering::Less | Ordering::Equal => {
            let mut low = 0_u64;
            let mut high = max_bits;
            while high.wrapping_sub(low) > 1 {
                let middle = low.wrapping_add(high.wrapping_sub(low) / 2);
                if cmp_magnitude(
                    &magnitude,
                    &area_candidate_product(area, f64::from_bits(middle)),
                ) == Ordering::Less
                {
                    high = middle;
                } else {
                    low = middle;
                }
            }
            nearest_candidate(&magnitude, area, low, high)
        },
        Ordering::Greater => {
            let virtual_product = area_scaled_product(area, 1, 1024);
            let mut twice = [0_u64; CUBIC_LIMBS];
            add_words(&mut twice, &magnitude);
            add_words(&mut twice, &magnitude);
            let mut boundary = max_product;
            add_words(&mut boundary, &virtual_product);
            if !cmp_magnitude(&twice, &boundary).is_lt() {
                return None;
            }
            max_bits
        },
    };
    let value = f64::from_bits(bits);
    Some(if value == 0.0 {
        0.0
    } else if negative {
        -value
    } else {
        value
    })
}

fn nearest_candidate(
    magnitude: &[u64; CUBIC_LIMBS],
    area: &[u64; LIMBS],
    low: u64,
    high: u64,
) -> u64 {
    let mut twice = [0_u64; CUBIC_LIMBS];
    add_words(&mut twice, magnitude);
    add_words(&mut twice, magnitude);
    let mut boundary = area_candidate_product(area, f64::from_bits(low));
    let upper = area_candidate_product(area, f64::from_bits(high));
    add_words(&mut boundary, &upper);
    match cmp_magnitude(&twice, &boundary) {
        Ordering::Less => low,
        Ordering::Greater => high,
        Ordering::Equal => {
            if low & 1 == 0 {
                low
            } else {
                high
            }
        },
    }
}

fn area_candidate_product(area: &[u64; LIMBS], candidate: f64) -> [u64; CUBIC_LIMBS] {
    let (_, mantissa, exponent) = decompose(candidate);
    area_scaled_product(area, mantissa, exponent)
}

fn area_scaled_product(area: &[u64; LIMBS], mantissa: u64, exponent: i32) -> [u64; CUBIC_LIMBS] {
    let mut result = [0_u64; CUBIC_LIMBS];
    if mantissa == 0 {
        return result;
    }
    let shift =
        usize::try_from(exponent.wrapping_add(1074)).expect("candidate aligns to cubic quantum");
    let factor = mantissa.wrapping_mul(3);
    for (index, &word) in area.iter().enumerate() {
        // `factor` is below 3 * 2^53, so this limb product fits in u128.
        let product = u128::from(word).wrapping_mul(u128::from(factor));
        add_shifted_words(
            &mut result,
            &[product as u64, (product >> 64) as u64],
            shift.wrapping_add(index.wrapping_mul(LIMB_BITS)),
        );
    }
    result
}

const fn decompose(value: f64) -> (bool, u64, i32) {
    let bits = value.to_bits();
    let negative = bits >> 63 != 0;
    let stored = ((bits >> 52) & 0x7FF) as i32;
    let fraction = bits & ((1_u64 << 52) - 1);
    if stored == 0 {
        (negative, fraction, BINARY64_MIN_EXPONENT)
    } else {
        (
            negative,
            (1_u64 << 52) | fraction,
            stored.wrapping_sub(1075),
        )
    }
}

fn add_shifted_words<const N: usize>(target: &mut [u64; N], words: &[u64], shift: usize) {
    let word = shift / 64;
    let bits = u32::try_from(shift % 64).expect("limb offset is below 64");
    for (offset, &value) in words.iter().enumerate() {
        let index = word.wrapping_add(offset);
        add_word(target, index, value.wrapping_shl(bits));
        if bits != 0 {
            add_word(
                target,
                index.wrapping_add(1),
                value.wrapping_shr(64_u32.wrapping_sub(bits)),
            );
        }
    }
}

/// Place a product at bit `shift` of the degree-2 accumulator.
///
/// A scaled product's high half starts up to one limb beyond the largest
/// binary64 pair-product shift. Its window and carry fit in [`LIMBS`] under
/// the term-count and scale bounds above.
fn add_shifted_product(target: &mut [u64; LIMBS], product: u128, shift: usize) {
    debug_assert!(shift <= PAIR_MAX_PRODUCT_SHIFT.wrapping_add(LIMB_BITS));
    let word = shift / 64;
    let bits = u32::try_from(shift % 64).expect("limb offset is below 64");
    let lo = product as u64;
    let hi = (product >> 64) as u64;
    let (low, mid, high) = if bits == 0 {
        (lo, hi, 0_u64)
    } else {
        (
            lo.wrapping_shl(bits),
            (lo.wrapping_shr(64_u32.wrapping_sub(bits))) | hi.wrapping_shl(bits),
            hi.wrapping_shr(64_u32.wrapping_sub(bits)),
        )
    };
    let (_, target) = target.split_at_mut(word);
    let (low_target, target) = target
        .split_first_mut()
        .expect("finite product shift selects a limb");
    let mut acc = u128::from(*low_target).wrapping_add(u128::from(low));
    *low_target = acc as u64;
    acc >>= 64;
    if mid == 0 && high == 0 && acc == 0 {
        return;
    }
    let (mid_target, target) = target
        .split_first_mut()
        .expect("finite product shift leaves room for the middle limb");
    acc = acc
        .wrapping_add(u128::from(*mid_target))
        .wrapping_add(u128::from(mid));
    *mid_target = acc as u64;
    acc >>= 64;
    if high == 0 && acc == 0 {
        return;
    }
    let (high_target, mut target) = target
        .split_first_mut()
        .expect("finite product shift leaves room for the high limb");
    acc = acc
        .wrapping_add(u128::from(*high_target))
        .wrapping_add(u128::from(high));
    *high_target = acc as u64;
    acc >>= 64;
    while acc != 0 {
        let (limb, remaining) = target
            .split_first_mut()
            .expect("exact product carry fits the fixed accumulator");
        acc = acc.wrapping_add(u128::from(*limb));
        *limb = acc as u64;
        acc >>= 64;
        target = remaining;
    }
}

fn add_word<const N: usize>(target: &mut [u64; N], index: usize, mut value: u64) {
    if value == 0 {
        return;
    }
    let (_, mut target) = target.split_at_mut(index);
    loop {
        let (limb, remaining) = target
            .split_first_mut()
            .expect("exact accumulator carry fits its limb array");
        let (sum, carry) = limb.overflowing_add(value);
        *limb = sum;
        value = u64::from(carry);
        if value == 0 {
            return;
        }
        target = remaining;
    }
}

fn add_words<const N: usize>(target: &mut [u64; N], source: &[u64; N]) {
    for (index, &word) in source.iter().enumerate() {
        add_word(target, index, word);
    }
}

pub(crate) fn cmp_magnitude<const N: usize>(left: &[u64; N], right: &[u64; N]) -> Ordering {
    for (left, right) in left.iter().rev().zip(right.iter().rev()) {
        match left.cmp(right) {
            Ordering::Less => return Ordering::Less,
            Ordering::Equal => {},
            Ordering::Greater => return Ordering::Greater,
        }
    }
    Ordering::Equal
}

fn subtract_magnitude<const N: usize>(larger: &[u64; N], smaller: &[u64; N]) -> [u64; N] {
    debug_assert_ne!(cmp_magnitude(larger, smaller), Ordering::Less);
    let mut result = [0; N];
    let mut borrow = false;
    for ((&larger, &smaller), result) in larger.iter().zip(smaller).zip(result.iter_mut()) {
        let (first, first_borrow) = larger.overflowing_sub(smaller);
        let (difference, second_borrow) = first.overflowing_sub(u64::from(borrow));
        *result = difference;
        borrow = first_borrow || second_borrow;
    }
    debug_assert!(!borrow);
    result
}

/// Round a nonnegative exact sum whose limb quantum is `2^quantum_exp`.
/// Rounding is nearest-even, including subnormal and overflow boundaries.
#[expect(
    clippy::arithmetic_side_effects,
    reason = "the supported quantum range fits i32 exponent arithmetic; branch guards bound bit positions and shift counts"
)]
fn round_nonnegative(magnitude: &[u64; LIMBS], quantum_exp: i32) -> f64 {
    let Some(k) = most_significant_bit(magnitude) else {
        return 0.0;
    };
    let exponent = i32::try_from(k)
        .expect("fixed accumulator bit index fits i32")
        .wrapping_add(quantum_exp);
    if exponent < -1022 {
        if quantum_exp >= -1074 {
            // Scaling can make the exact limb quantum at least one subnormal
            // unit. In this branch the entire significant integer fits in 52 bits.
            let width = u32::try_from(k.wrapping_add(1)).expect("subnormal width fits u32");
            return f64::from_bits(bits_from(magnitude, k, width) << (quantum_exp + 1074));
        }
        let subnormal_shift = usize::try_from(-1074 - quantum_exp)
            .expect("positive product-sum subnormal shift fits usize");
        let mut units = bits_from(magnitude, subnormal_shift.wrapping_add(51), 52);
        let guard = limb_bit(magnitude, subnormal_shift.wrapping_sub(1));
        let sticky = subnormal_shift >= 2 && or_bits_through(magnitude, subnormal_shift - 2);
        if guard && (sticky || units & 1 != 0) {
            units = units.wrapping_add(1);
        }
        f64::from_bits(units)
    } else {
        if k <= 52 {
            // An exact significand with fewer than 53 bits needs no rounding.
            let width = u32::try_from(k.wrapping_add(1)).expect("significand width fits u32");
            let mantissa = bits_from(magnitude, k, width) << (52 - k);
            let biased = (exponent + 1023) as u64;
            let fraction = mantissa & ((1_u64 << 52) - 1);
            return f64::from_bits((biased << 52) | fraction);
        }
        let mut mantissa = bits_from(magnitude, k, 53);
        let guard = limb_bit(magnitude, k.wrapping_sub(53));
        let sticky = k >= 54 && or_bits_through(magnitude, k - 54);
        if guard && (sticky || mantissa & 1 != 0) {
            mantissa = mantissa.wrapping_add(1);
        }
        let mut exponent = exponent;
        if mantissa == 1_u64 << 53 {
            mantissa = 1_u64 << 52;
            exponent = exponent.wrapping_add(1);
        }
        if exponent > 1023 {
            return f64::INFINITY;
        }
        let biased = exponent.wrapping_add(1023) as u64;
        let fraction = mantissa & ((1_u64 << 52) - 1);
        f64::from_bits((biased << 52) | fraction)
    }
}

#[cfg(test)]
fn round_nonnegative_area(magnitude: &[u64; LIMBS]) -> f64 {
    round_nonnegative(magnitude, PRODUCT_MIN_EXP - 1)
}

fn most_significant_bit(limbs: &[u64; LIMBS]) -> Option<usize> {
    for (word, &value) in limbs.iter().enumerate().rev() {
        if value != 0 {
            let trailing_bit = 63_usize
                .wrapping_sub(usize::try_from(value.leading_zeros()).expect("u32 fits usize"));
            return Some(word.wrapping_mul(LIMB_BITS).wrapping_add(trailing_bit));
        }
    }
    None
}

fn limb_bit(limbs: &[u64; LIMBS], bit: usize) -> bool {
    debug_assert!(bit < LIMBS * 64);
    (limbs
        .get(bit / 64)
        .expect("bit lies within the fixed limb array")
        >> (bit % 64))
        & 1
        != 0
}

fn or_bits_through(limbs: &[u64; LIMBS], last: usize) -> bool {
    debug_assert!(last < LIMBS * 64);
    let last_word = last / 64;
    let last_off = last % 64;
    if limbs
        .get(..last_word)
        .expect("bit prefix lies within the fixed limb array")
        .iter()
        .any(|&word| word != 0)
    {
        return true;
    }
    let mask = if last_off == 63 {
        u64::MAX
    } else {
        1_u64
            .wrapping_shl(
                u32::try_from(last_off)
                    .expect("bit offset fits u32")
                    .wrapping_add(1),
            )
            .wrapping_sub(1)
    };
    limbs
        .get(last_word)
        .expect("bit lies within the fixed limb array")
        & mask
        != 0
}

fn bits_from(limbs: &[u64; LIMBS], high: usize, width: u32) -> u64 {
    debug_assert!((1..=53).contains(&width));
    debug_assert!(high < LIMBS * 64);
    let low = high
        .wrapping_add(1)
        .wrapping_sub(usize::try_from(width).expect("bit width fits usize"));
    let word = low / 64;
    let offset = low % 64;
    let (_, limbs) = limbs.split_at(word);
    let (first, remaining) = limbs
        .split_first()
        .expect("requested bits lie within the fixed limb array");
    let mut value = *first >> offset;
    if offset != 0
        && let Some(&next) = remaining.first()
    {
        value |= next
            .wrapping_shl(64_u32.wrapping_sub(u32::try_from(offset).expect("bit offset fits u32")));
    }
    value & 1_u64.wrapping_shl(width).wrapping_sub(1)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[derive(Clone, Copy, Debug, Eq, PartialEq)]
    enum TestOperation {
        Add,
        Subtract,
    }

    #[test]
    fn accumulator_capacity_closes_for_32_and_64_bit_address_spaces() {
        for (address_bits, pair_limbs, cubic_limbs) in [(32, 67, 99), (64, 67, 100)] {
            assert_eq!(
                required_limbs(PAIR_PRODUCT_BITS, address_bits, PAIR_PRODUCTS_PER_EDGE, 0,),
                pair_limbs
            );
            assert_eq!(
                required_limbs(
                    CUBIC_PRODUCT_BITS,
                    address_bits,
                    MOMENT_PRODUCTS_PER_EDGE,
                    CUBIC_POST_SUM_CARRY_BITS,
                ),
                cubic_limbs
            );
        }
        let highest_area_bit_32 =
            PAIR_PRODUCT_BITS + 32 + power_of_two_bits(PAIR_PRODUCTS_PER_EDGE) - 1;
        let centroid_carry_bit_32 = highest_area_bit_32 + 2100;
        assert_eq!(
            required_limbs(
                CUBIC_PRODUCT_BITS,
                32,
                MOMENT_PRODUCTS_PER_EDGE,
                CUBIC_POST_SUM_CARRY_BITS,
            ),
            99
        );
        assert!(centroid_carry_bit_32 < 99 * LIMB_BITS);
        assert_eq!(
            LIMBS,
            required_limbs(PAIR_PRODUCT_BITS, ADDRESS_BITS, PAIR_PRODUCTS_PER_EDGE, 64,)
        );
        assert_eq!(
            CUBIC_LIMBS,
            required_limbs(
                CUBIC_PRODUCT_BITS,
                ADDRESS_BITS,
                MOMENT_PRODUCTS_PER_EDGE,
                CUBIC_POST_SUM_CARRY_BITS,
            )
        );
    }

    #[expect(
        clippy::large_types_passed_by_value,
        reason = "test helpers move limb arrays into the accumulator they construct"
    )]
    fn moment(magnitude: [u64; CUBIC_LIMBS]) -> ExactCubicSum {
        ExactCubicSum {
            positive: magnitude,
            negative: [0; CUBIC_LIMBS],
        }
    }

    #[expect(
        clippy::large_types_passed_by_value,
        reason = "test helpers move limb arrays into the accumulator they construct"
    )]
    fn negative_moment(magnitude: [u64; CUBIC_LIMBS]) -> ExactCubicSum {
        ExactCubicSum {
            positive: [0; CUBIC_LIMBS],
            negative: magnitude,
        }
    }

    fn decrement(words: &mut [u64; CUBIC_LIMBS]) {
        for word in words {
            if *word != 0 {
                *word = word.wrapping_sub(1);
                return;
            }
            *word = u64::MAX;
        }
    }

    fn increment(words: &mut [u64; CUBIC_LIMBS]) {
        for word in words {
            let (next, carry) = word.overflowing_add(1);
            *word = next;
            if !carry {
                return;
            }
        }
    }

    fn power(bit: usize) -> [u64; CUBIC_LIMBS] {
        let mut words = [0_u64; CUBIC_LIMBS];
        words[bit / 64] = 1_u64 << (bit % 64);
        words
    }

    fn subtract(words: &mut [u64; CUBIC_LIMBS], rhs: &[u64; CUBIC_LIMBS]) {
        let mut borrow = false;
        for (left, &right) in words.iter_mut().zip(rhs) {
            let (first, first_borrow) = left.overflowing_sub(right);
            let (difference, second_borrow) = first.overflowing_sub(u64::from(borrow));
            *left = difference;
            borrow = first_borrow || second_borrow;
        }
        assert!(!borrow);
    }

    fn multiply_small(words: &mut [u64; CUBIC_LIMBS], factor: u64) {
        let mut carry = 0_u64;
        for word in words {
            // A u64 product plus a u64 carry is strictly less than 2^128.
            let product = u128::from(*word)
                .wrapping_mul(u128::from(factor))
                .wrapping_add(u128::from(carry));
            *word = product as u64;
            carry = (product >> 64) as u64;
        }
        assert_eq!(carry, 0);
    }

    #[test]
    fn centroid_quotient_rounds_the_subnormal_zero_boundary() {
        // With area magnitude 2, one cubic unit is 2^-1074 / 6.  Three units
        // is the exact midpoint between zero and the smallest subnormal.
        let mut area = [0_u64; LIMBS];
        area[0] = 2;
        for (units, expected) in [(2, 0.0), (3, 0.0), (4, f64::from_bits(1))] {
            let mut magnitude = [0_u64; CUBIC_LIMBS];
            magnitude[0] = units;
            assert_eq!(
                exact_centroid_quotient(&moment(magnitude), &area, Ordering::Greater),
                Some(expected)
            );
        }
    }

    #[test]
    fn centroid_quotient_uses_the_virtual_overflow_successor() {
        let mut area = [0_u64; LIMBS];
        area[0] = 2;
        // q = 2^1024 - 2^970 is the exact midpoint of f64::MAX and virtual
        // 2^1024. With area magnitude 2 it is 6*(2^2098 - 2^2044) cubic
        // units; assemble it without production candidate-product helpers.
        let mut midpoint = power(2098);
        subtract(&mut midpoint, &power(2044));
        multiply_small(&mut midpoint, 6);
        let mut below = midpoint;
        decrement(&mut below);
        assert_eq!(
            exact_centroid_quotient(&moment(below), &area, Ordering::Greater),
            Some(f64::MAX)
        );
        assert_eq!(
            exact_centroid_quotient(&moment(midpoint), &area, Ordering::Greater),
            None
        );
        let mut above = midpoint;
        increment(&mut above);
        assert_eq!(
            exact_centroid_quotient(&moment(above), &area, Ordering::Greater),
            None
        );
    }

    #[test]
    fn centroid_quotient_rounds_maximum_and_ordinary_ties_to_even() {
        let mut area = [0_u64; LIMBS];
        area[0] = 2;
        // 6*q*2^1074 units: exact MAX, then the two adjacent-binade ties.
        let mut maximum = power(2098);
        subtract(&mut maximum, &power(2045));
        multiply_small(&mut maximum, 6);
        assert_eq!(
            exact_centroid_quotient(&moment(maximum), &area, Ordering::Greater),
            Some(f64::MAX)
        );

        let mut first_tie = power(1074);
        let half_ulp = power(1021);
        add_words(&mut first_tie, &half_ulp);
        multiply_small(&mut first_tie, 6);
        assert_eq!(
            exact_centroid_quotient(&moment(first_tie), &area, Ordering::Greater),
            Some(1.0)
        );

        let mut second_tie = power(1074);
        add_words(&mut second_tie, &half_ulp);
        add_words(&mut second_tie, &half_ulp);
        add_words(&mut second_tie, &half_ulp);
        multiply_small(&mut second_tie, 6);
        let upper = f64::from_bits(1.0_f64.to_bits() + 2);
        assert_eq!(
            exact_centroid_quotient(&moment(second_tie), &area, Ordering::Greater),
            Some(upper)
        );
        assert_eq!(
            exact_centroid_quotient(&negative_moment(second_tie), &area, Ordering::Greater),
            Some(-upper)
        );
    }

    #[test]
    fn centroid_quotient_canonicalizes_negative_underflow() {
        let mut area = [0_u64; LIMBS];
        area[0] = 2;
        let mut magnitude = [0_u64; CUBIC_LIMBS];
        magnitude[0] = 3;
        assert_eq!(
            exact_centroid_quotient(&negative_moment(magnitude), &area, Ordering::Greater)
                .unwrap()
                .to_bits(),
            0
        );
    }

    #[expect(
        clippy::large_types_passed_by_value,
        reason = "test helpers move limb arrays into the accumulator they construct"
    )]
    fn doubled_sum(magnitude: [u64; LIMBS], sign: Ordering) -> ExactSum {
        match sign {
            Ordering::Equal => ExactSum::zero(),
            Ordering::Greater => ExactSum {
                positive: magnitude,
                negative: [0; LIMBS],
            },
            Ordering::Less => ExactSum {
                positive: [0; LIMBS],
                negative: magnitude,
            },
        }
    }

    fn set_bit(limbs: &mut [u64; LIMBS], bit: usize) {
        limbs[bit / 64] |= 1_u64 << (bit % 64);
    }

    fn area_bits(bits: &[usize]) -> [u64; LIMBS] {
        let mut limbs = [0_u64; LIMBS];
        for &bit in bits {
            set_bit(&mut limbs, bit);
        }
        limbs
    }

    fn area_range(low: usize, high: usize) -> [u64; LIMBS] {
        let mut limbs = [0_u64; LIMBS];
        for bit in low..=high {
            set_bit(&mut limbs, bit);
        }
        limbs
    }

    fn add_product_bits(limbs: &mut [u64; LIMBS], product: u128, shift: usize) {
        let mut value = product;
        let mut bit = shift;
        while value != 0 {
            if value & 1 != 0 {
                let mut index = bit / 64;
                let mut add = 1_u64 << (bit % 64);
                while add != 0 {
                    let limb = limbs
                        .get_mut(index)
                        .expect("the exact product fits the test limb array");
                    let (sum, carry) = limb.overflowing_add(add);
                    *limb = sum;
                    add = u64::from(carry);
                    index = index
                        .checked_add(1)
                        .expect("the exact product limb index fits usize");
                }
            }
            value >>= 1;
            bit = bit
                .checked_add(1)
                .expect("the exact product bit index fits usize");
        }
    }

    fn expected_sum(terms: &[(TestOperation, f64, f64)]) -> ExactSum {
        let mut positive = [0_u64; LIMBS];
        let mut negative = [0_u64; LIMBS];
        for &(sign, lhs, rhs) in terms {
            let (lhs_negative, lhs_mantissa, lhs_exponent) = decompose(lhs);
            let (rhs_negative, rhs_mantissa, rhs_exponent) = decompose(rhs);
            if lhs_mantissa == 0 || rhs_mantissa == 0 {
                continue;
            }
            let product = u128::from(lhs_mantissa)
                .checked_mul(u128::from(rhs_mantissa))
                .expect("binary64 significands fit in u128");
            let shift = product_bit_offset_from_exponents(lhs_exponent, rhs_exponent);
            let sign_negative = match sign {
                TestOperation::Add => false,
                TestOperation::Subtract => true,
            };
            if sign_negative ^ lhs_negative ^ rhs_negative {
                add_product_bits(&mut negative, product, shift);
            } else {
                add_product_bits(&mut positive, product, shift);
            }
        }
        ExactSum { positive, negative }
    }

    fn actual_sum(terms: &[(TestOperation, f64, f64)]) -> ExactSum {
        let mut sum = ExactSum::zero();
        for &(operation, lhs, rhs) in terms {
            match operation {
                TestOperation::Add => sum.add_product(lhs, rhs),
                TestOperation::Subtract => sum.subtract_product(lhs, rhs),
            }
        }
        sum
    }

    fn assert_terms(terms: &[(TestOperation, f64, f64)]) {
        let expected = expected_sum(terms);
        let actual = actual_sum(terms);
        assert_eq!(actual.positive, expected.positive, "positive {terms:?}");
        assert_eq!(actual.negative, expected.negative, "negative {terms:?}");
    }

    #[test]
    fn add_product_places_min_subnormal_square_at_bit_zero() {
        let tiny = f64::from_bits(1);
        assert_terms(&[(TestOperation::Add, tiny, tiny)]);
        let sum = actual_sum(&[(TestOperation::Add, tiny, tiny)]);
        assert_eq!(sum.positive[0], 1);
        assert_eq!(sum.round_to_area().to_bits(), 0);
    }

    #[test]
    fn add_product_places_max_square_at_hand_computed_bits() {
        // (2^53-1)^2 * 2^4090 = (2^106 - 2^54 + 1) * 2^4090
        // = 2^4090 + 2^4144 * (2^52 - 1): bits 4090 and 4144..=4195.
        assert_terms(&[(TestOperation::Add, f64::MAX, f64::MAX)]);
        let sum = actual_sum(&[(TestOperation::Add, f64::MAX, f64::MAX)]);
        assert!(limb_bit(&sum.positive, 4090));
        assert!(limb_bit(&sum.positive, 4144));
        assert!(limb_bit(&sum.positive, 4195));
        assert!(!limb_bit(&sum.positive, 4143));
        assert!(!limb_bit(&sum.positive, 4196));
    }

    #[test]
    fn pair_product_carries_into_the_highest_used_limb() {
        // Mechanism test only: the prefilled penultimate limb models carry
        // propagation without claiming a reachable allocation of this state.
        let mut sum = ExactSum::zero();
        let product_limb = 4195 / LIMB_BITS;
        sum.positive[product_limb] = u64::MAX;
        sum.add_product(f64::MAX, f64::MAX);
        assert_eq!(sum.positive[product_limb + 1], 1);
        assert!(sum.positive[product_limb] < u64::MAX);
    }

    #[test]
    fn scaled_pair_product_preserves_signed_i64_low_bits() {
        let mut sum = ExactSum::zero();
        sum.add_scaled_product(1.0, 1.0, i64::MAX, false);
        sum.subtract_product(f64::from_bits(0x43E0_0000_0000_0000), 1.0);
        assert_eq!(sum.round_to_binary64(), -1.0);

        let mut sum = ExactSum::zero();
        sum.add_scaled_product(1.0, 1.0, i64::MIN, false);
        sum.add_product(f64::from_bits(0x43E0_0000_0000_0000), 1.0);
        assert_eq!(sum.ordering(), Ordering::Equal);
    }

    #[test]
    fn scaled_pair_product_accepts_maximum_finite_exponents() {
        let mut sum = ExactSum::zero();
        sum.add_scaled_product(f64::MAX, f64::MAX, 1, false);
        sum.subtract_product(f64::MAX, f64::MAX);
        assert_eq!(sum.ordering(), Ordering::Equal);
    }

    #[test]
    fn cubic_product_carries_into_the_highest_used_limb() {
        // Mechanism test only: the prefilled penultimate limb models carry
        // propagation without claiming a reachable allocation of this state.
        let mut sum = ExactCubicSum::zero();
        sum.positive[CUBIC_LIMBS - 2] = u64::MAX;
        sum.add_product(f64::MAX, f64::MAX, f64::MAX);
        assert_eq!(sum.positive[CUBIC_LIMBS - 1], 1);
        assert!(sum.positive[CUBIC_LIMBS - 2] < u64::MAX);
    }

    #[test]
    fn centroid_comparison_carries_into_the_highest_used_limb() {
        // Mechanism test only: synthetic top bits exercise the comparison
        // carrier without claiming a reachable allocation of this state.
        let mut area = [0_u64; LIMBS];
        let highest_area_bit =
            PAIR_PRODUCT_BITS + ADDRESS_BITS + power_of_two_bits(PAIR_PRODUCTS_PER_EDGE) - 1;
        set_bit(&mut area, highest_area_bit);
        let mut boundary = area_candidate_product(&area, f64::MAX);
        let virtual_product = area_scaled_product(&area, 1, 1024);
        add_words(&mut boundary, &virtual_product);
        let carry_bit = highest_area_bit + 2100;
        assert_ne!(
            boundary[carry_bit / LIMB_BITS] & (1_u64 << (carry_bit % LIMB_BITS)),
            0
        );
    }

    #[test]
    fn signed_cancellation_reaches_the_highest_pair_and_cubic_limbs() {
        // Mechanism test only: synthetic top bits exercise cancellation
        // without claiming a reachable allocation of this state.
        let mut pair = ExactSum::zero();
        pair.positive[LIMBS - 1] = 1;
        pair.negative[LIMBS - 1] = 1;
        assert_eq!(pair.ordering(), Ordering::Equal);
        assert_eq!(pair.signed_magnitude(), (Ordering::Equal, [0; LIMBS]));

        let mut cubic = ExactCubicSum::zero();
        cubic.positive[CUBIC_LIMBS - 1] = 1;
        cubic.negative[CUBIC_LIMBS - 1] = 1;
        assert_eq!(cubic.ordering(), Ordering::Equal);
        assert_eq!(
            cubic.signed_magnitude(),
            (Ordering::Equal, [0; CUBIC_LIMBS])
        );
    }

    #[test]
    fn scaled_sum_recovers_bits_below_the_unscaled_subnormal_grid() {
        let least = f64::from_bits(1);
        let mut sum = ExactSum::zero();
        sum.add_product(least, least);
        assert_eq!(sum.round_to_binary64().to_bits(), 0);
        assert_eq!(sum.round_scaled_to_binary64(1074).to_bits(), 1);
        assert_eq!(
            sum.round_scaled_to_binary64(2044).to_bits(),
            (2.0_f64.powi(-104)).to_bits()
        );

        // Half of the least subnormal rounds to even; a sticky bit rounds up.
        assert_eq!(sum.round_scaled_to_binary64(1073).to_bits(), 0);
        sum.add_product(least, 2.0 * least);
        assert_eq!(sum.round_scaled_to_binary64(1073).to_bits(), 2);
    }

    #[test]
    fn raw_sum_rounds_at_midpoint_and_subnormal_boundaries() {
        use crate::geometry::numerics::product::exact_power_of_two;
        let midpoint = actual_sum(&[
            (TestOperation::Add, 1.0, 1.0),
            (TestOperation::Add, exact_power_of_two(-53), 1.0),
        ]);
        assert_eq!(midpoint.round_to_binary64().to_bits(), 1.0_f64.to_bits());

        let min_subnormal = actual_sum(&[(TestOperation::Add, f64::from_bits(1), 1.0)]);
        assert_eq!(min_subnormal.round_to_binary64().to_bits(), 1_u64);

        let negative_underflow = actual_sum(&[(TestOperation::Subtract, f64::from_bits(1), 0.5)]);
        assert_eq!(
            negative_underflow.round_to_binary64().to_bits(),
            (-0.0_f64).to_bits()
        );
        assert_eq!(
            negative_underflow.round_to_area().to_bits(),
            0.0_f64.to_bits()
        );
    }

    #[test]
    fn raw_sum_rounds_the_binary64_overflow_midpoint() {
        use crate::geometry::numerics::product::exact_power_of_two;
        let below = actual_sum(&[
            (TestOperation::Add, f64::MAX, 1.0),
            (TestOperation::Add, exact_power_of_two(969), 1.0),
        ]);
        assert_eq!(below.round_to_binary64().to_bits(), f64::MAX.to_bits());

        let midpoint = actual_sum(&[
            (TestOperation::Add, f64::MAX, 1.0),
            (TestOperation::Add, exact_power_of_two(970), 1.0),
        ]);
        assert!(midpoint.round_to_binary64().is_infinite());
    }

    fn product_bit_offset(lhs: f64, rhs: f64) -> usize {
        let (_, _, left) = decompose(lhs);
        let (_, _, right) = decompose(rhs);
        product_bit_offset_from_exponents(left, right)
    }

    fn product_bit_offset_from_exponents(left: i32, right: i32) -> usize {
        let bit_offset = left
            .checked_add(right)
            .and_then(|exponent| exponent.checked_sub(PRODUCT_MIN_EXP))
            .expect("binary64 product exponent fits i32");
        usize::try_from(bit_offset).expect("binary64 product exponent offset is nonnegative")
    }

    #[test]
    fn add_product_aligned_and_end_shifts() {
        assert_eq!(product_bit_offset(1.0, 16.0) % 64, 0);
        assert_eq!(product_bit_offset(1.0, 32.0) % 64, 1);
        assert_eq!(product_bit_offset(1.0, 8.0) % 64, 63);
        assert_terms(&[(TestOperation::Add, 1.0, 16.0)]);
        assert_terms(&[(TestOperation::Add, 1.0, 32.0)]);
        assert_terms(&[(TestOperation::Add, 1.0, 8.0)]);
    }

    #[test]
    fn add_product_carry_into_second_third_and_higher_limbs() {
        let mut second = [0_u64; LIMBS];
        second[2] = u64::MAX;
        add_shifted_product(&mut second, 1, 128);
        assert_eq!(second[2], 0);
        assert_eq!(second[3], 1);

        let mut third = [0_u64; LIMBS];
        third[4] = u64::MAX;
        third[5] = u64::MAX;
        add_shifted_product(&mut third, 1, 256);
        assert_eq!(third[4], 0);
        assert_eq!(third[5], 0);
        assert_eq!(third[6], 1);

        let mut higher = [0_u64; LIMBS];
        higher[2..8].fill(u64::MAX);
        add_shifted_product(&mut higher, 1, 128);
        assert_eq!(higher[2], 0);
        assert_eq!(higher[7], 0);
        assert_eq!(higher[8], 1);

        assert_terms(&[
            (TestOperation::Add, 1.0, 1.0),
            (TestOperation::Add, 1.0, 1.0),
        ]);
    }

    #[test]
    fn add_product_cancels_across_sign_banks_to_plus_zero() {
        assert_terms(&[
            (TestOperation::Add, 3.0, 5.0),
            (TestOperation::Subtract, 3.0, 5.0),
        ]);
        assert_terms(&[
            (TestOperation::Add, 3.0, 5.0),
            (TestOperation::Add, -3.0, 5.0),
        ]);
        let cancelled = actual_sum(&[
            (TestOperation::Add, 3.0, 5.0),
            (TestOperation::Subtract, 3.0, 5.0),
        ]);
        assert_eq!(cancelled.ordering(), Ordering::Equal);
        assert_eq!(cancelled.round_to_area().to_bits(), 0);
        let opposite = actual_sum(&[
            (TestOperation::Add, 3.0, 5.0),
            (TestOperation::Add, -3.0, 5.0),
        ]);
        assert_eq!(opposite.ordering(), Ordering::Equal);
        assert_eq!(opposite.round_to_area().to_bits(), 0);
    }

    #[test]
    fn add_product_signed_zero_is_a_no_op() {
        assert_terms(&[
            (TestOperation::Add, 0.0, 1.0),
            (TestOperation::Add, -0.0, 1.0),
            (TestOperation::Add, 1.0, -0.0),
        ]);
        let mut sum = ExactSum::zero();
        sum.add_product(0.0, 1.0);
        sum.add_product(-0.0, -0.0);
        assert_eq!(sum.ordering(), Ordering::Equal);
        assert_eq!(sum.round_to_area().to_bits(), 0);
    }

    #[test]
    fn area_finish_rounds_exact_half_min_to_plus_zero() {
        assert_eq!(round_nonnegative_area(&area_bits(&[1074])).to_bits(), 0);
        assert_eq!(
            doubled_sum(area_bits(&[1074]), Ordering::Less)
                .round_to_area()
                .to_bits(),
            0
        );
    }

    #[test]
    fn area_finish_sticky_above_half_min_is_least_subnormal() {
        assert_eq!(
            round_nonnegative_area(&area_bits(&[1074, 0])),
            f64::from_bits(1)
        );
        assert_eq!(
            doubled_sum(area_bits(&[1074, 0]), Ordering::Less).round_to_area(),
            -f64::from_bits(1)
        );
    }

    #[test]
    fn area_finish_exact_min_subnormal() {
        assert_eq!(
            round_nonnegative_area(&area_bits(&[1075])),
            f64::from_bits(1)
        );
    }

    #[test]
    fn area_finish_exact_min_normal() {
        assert_eq!(
            round_nonnegative_area(&area_bits(&[1127])),
            f64::MIN_POSITIVE
        );
        assert_eq!(
            doubled_sum(area_bits(&[1127]), Ordering::Less).round_to_area(),
            -f64::MIN_POSITIVE
        );
    }

    #[test]
    fn area_finish_subnormal_tie_carries_to_min_normal() {
        assert_eq!(
            round_nonnegative_area(&area_range(1074, 1126)),
            f64::MIN_POSITIVE
        );
        assert_eq!(
            doubled_sum(area_range(1074, 1126), Ordering::Less).round_to_area(),
            -f64::MIN_POSITIVE
        );
    }

    #[test]
    fn area_finish_rounds_normal_tie_even_and_odd() {
        assert_eq!(round_nonnegative_area(&area_bits(&[2149, 2096])), 1.0);
        assert_eq!(
            round_nonnegative_area(&area_bits(&[2149, 2097, 2096])),
            f64::from_bits(1.0_f64.to_bits() + 2)
        );
    }

    #[test]
    fn area_finish_sticky_strictly_above_one_midpoint() {
        assert_eq!(
            round_nonnegative_area(&area_bits(&[2149, 2096, 2049])),
            1.0_f64.next_up()
        );
    }

    #[test]
    fn area_finish_power_of_two_carry() {
        assert_eq!(round_nonnegative_area(&area_range(2096, 2149)), 2.0);
    }

    #[test]
    fn area_finish_double_rounding_countercase_is_just_above_half_min_normal() {
        assert_eq!(
            round_nonnegative_area(&area_bits(&[1126, 1074, 0])),
            f64::from_bits((1_u64 << 51) + 1)
        );
    }

    #[test]
    fn area_finish_overflows_at_the_max_midpoint() {
        let midpoint = area_range(3119, 3172);
        assert_eq!(round_nonnegative_area(&midpoint), f64::INFINITY);
        assert_eq!(
            doubled_sum(midpoint, Ordering::Less).round_to_area(),
            f64::NEG_INFINITY
        );
    }

    #[test]
    fn area_finish_one_below_overflow_midpoint_is_max() {
        let mut just_below = area_range(0, 3172);
        just_below[3119 / 64] &= !(1_u64 << (3119 % 64));
        assert_eq!(round_nonnegative_area(&just_below), f64::MAX);
        assert_eq!(
            doubled_sum(just_below, Ordering::Less).round_to_area(),
            -f64::MAX
        );
    }

    #[test]
    fn area_finish_preserves_representable_max() {
        let mut maximum = [0_u64; LIMBS];
        add_shifted_words(&mut maximum, &[(1_u64 << 53) - 1], 3120);
        assert_eq!(round_nonnegative_area(&maximum), f64::MAX);
        assert_eq!(
            doubled_sum(maximum, Ordering::Less).round_to_area(),
            -f64::MAX
        );
    }
}
