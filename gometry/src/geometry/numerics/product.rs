//! Error-free transforms and double-double product arithmetic.

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum ExactSign {
    Negative,
    Zero,
    Positive,
}

/// Error-free sum (Knuth two-sum): `head + tail == left + right` exactly
/// whenever the rounded head is finite.  Callers that need a fallible lane
/// check that head before using the pair; the shared transform itself keeps
/// the infallible EFT contract used by the segment and rectangle kernels.
pub(crate) fn two_sum(left: f64, right: f64) -> (f64, f64) {
    let sum = left + right;
    let right_virtual = sum - left;
    if !right_virtual.is_finite() && sum.is_finite() {
        // Undoing a small opposite-signed left addend can overflow next to
        // MAX even though the sum rounded inward. The right operand then has
        // greater magnitude: FastTwoSum in that order gives the finite tail.
        return (sum, left - (sum - right));
    }
    (
        sum,
        (left - (sum - right_virtual)) + (right - right_virtual),
    )
}

pub(crate) fn fast_two_sum(left: f64, right: f64) -> (f64, f64) {
    let sum = left + right;
    (sum, right - (sum - left))
}

/// Lowest rounded-product exponent whose 106-bit exact product still fits the
/// binary64 subnormal grid in its residual.
const MIN_EXACT_PRODUCT_EXPONENT: i32 = -969;

/// Error-free product for finite, non-underflowing binary64 products: the
/// fused residual. Below the non-underflowing range the residual is rounded
/// to the subnormal grid, within half a subnormal ulp.
pub(crate) fn two_product(lhs: f64, rhs: f64) -> (f64, f64) {
    let head = lhs * rhs;
    if !head.is_finite() || head == 0.0 {
        return (head, 0.0);
    }
    (head, lhs.mul_add(rhs, -head))
}

const DEKKER_SPLITTER: f64 = 134_217_729.0;

const DEKKER_PRODUCT_EXPONENT_MIN: i32 = -850;

const DEKKER_PRODUCT_EXPONENT_MAX: i32 = 850;

const DEKKER_SPLIT_EXPONENT_MAX: i32 = 995;

#[derive(Clone, Copy)]
pub(crate) struct DekkerParts {
    value: f64,
    high: f64,
    low: f64,
    exponent: i32,
}

impl DekkerParts {
    pub(crate) const fn zero() -> Self {
        Self {
            value: 0.0,
            high: 0.0,
            low: 0.0,
            exponent: 0,
        }
    }

    pub(crate) fn checked(value: f64) -> Option<Self> {
        if !value.is_finite() {
            return None;
        }
        if binary_zero(value) {
            return Some(Self {
                value,
                high: value,
                low: 0.0,
                exponent: 0,
            });
        }
        let (high, low) = dekker_split(value)?;
        Some(Self {
            value,
            high,
            low,
            exponent: floor_binary_exponent(value.abs()),
        })
    }

    /// Split a finite input whose exponent was admitted with its entire row.
    pub(crate) fn admitted(value: f64) -> Self {
        if binary_zero(value) {
            return Self {
                value,
                high: value,
                low: 0.0,
                exponent: 0,
            };
        }
        let product = DEKKER_SPLITTER * value;
        let large = product - value;
        let high = product - large;
        let low = value - high;
        Self {
            value,
            high,
            low,
            exponent: 0,
        }
    }

    pub(crate) const fn exponent(self) -> i32 {
        self.exponent
    }

    pub(crate) const fn value(self) -> f64 {
        self.value
    }

    pub(crate) const fn is_zero(self) -> bool {
        binary_zero(self.value)
    }

    pub(crate) fn negated(self) -> Self {
        Self {
            value: -self.value,
            high: -self.high,
            low: -self.low,
            exponent: self.exponent,
        }
    }
}

/// Whether the binary64 encoding is either sign of zero.
pub(crate) const fn binary_zero(value: f64) -> bool {
    value.to_bits().trailing_zeros() >= 63
}

/// Whether an intermediate is finite and normal, or exactly zero.
pub(crate) const fn normal_or_zero(value: f64) -> bool {
    binary_zero(value) || value.is_normal()
}

/// One rounded sum that declines overflow and subnormal results.
pub(crate) fn checked_normal_sum(lhs: f64, rhs: f64) -> Option<f64> {
    let sum = lhs + rhs;
    normal_or_zero(sum).then_some(sum)
}

fn dekker_product(lhs: f64, rhs: f64) -> Option<f64> {
    if binary_zero(lhs) || binary_zero(rhs) {
        let product = lhs * rhs;
        return product.is_finite().then_some(product);
    }
    let product = lhs * rhs;
    product.is_normal().then_some(product)
}

fn dekker_split(value: f64) -> Option<(f64, f64)> {
    if floor_binary_exponent(value.abs()) > DEKKER_SPLIT_EXPONENT_MAX {
        return None;
    }
    let product = dekker_product(DEKKER_SPLITTER, value)?;
    let large = checked_normal_sum(product, -value)?;
    let high = checked_normal_sum(product, -large)?;
    let low = checked_normal_sum(value, -high)?;
    Some((high, low))
}

/// Checked FMA-free product transform for already split inputs. It declines
/// products whose residual arithmetic leaves its normal exponent range.
pub(crate) fn two_product_dekker_checked_parts(
    lhs: DekkerParts,
    rhs: DekkerParts,
) -> Option<(f64, f64)> {
    if lhs.is_zero() || rhs.is_zero() {
        return Some((lhs.value * rhs.value, 0.0));
    }
    let exponent_sum = lhs.exponent.checked_add(rhs.exponent)?;
    if !(DEKKER_PRODUCT_EXPONENT_MIN..=DEKKER_PRODUCT_EXPONENT_MAX).contains(&exponent_sum) {
        return None;
    }
    let product = dekker_product(lhs.value, rhs.value)?;
    let high_high = dekker_product(lhs.high, rhs.high)?;
    let low_high = dekker_product(lhs.low, rhs.high)?;
    let high_low = dekker_product(lhs.high, rhs.low)?;
    let low_low = dekker_product(lhs.low, rhs.low)?;
    let error_1 = checked_normal_sum(product, -high_high)?;
    let error_2 = checked_normal_sum(error_1, -low_high)?;
    let error_3 = checked_normal_sum(error_2, -high_low)?;
    let error = checked_normal_sum(low_low, -error_3)?;
    Some((product, error))
}

/// Error-free product for row-admitted split operands.
///
/// The row admission bounds each input exponent and their sum. Every nonzero
/// split limb is therefore an integer multiple of its input's `2^(e-52)` grid,
/// and each partial product lies on the grid `2^(e_lhs+e_rhs-104)`. Admission
/// requires that grid to be at least the subnormal quantum, so none of these
/// rounded operations can discard a nonzero residual.
pub(crate) fn two_product_dekker_admitted(lhs: DekkerParts, rhs: DekkerParts) -> (f64, f64) {
    if lhs.is_zero() || rhs.is_zero() {
        return (lhs.value * rhs.value, 0.0);
    }
    let product = lhs.value * rhs.value;
    let high_high = lhs.high * rhs.high;
    let low_high = lhs.low * rhs.high;
    let high_low = lhs.high * rhs.low;
    let low_low = lhs.low * rhs.low;
    let error_1 = product - high_high;
    let error_2 = error_1 - low_high;
    let error_3 = error_2 - high_low;
    let error = low_low - error_3;
    (product, error)
}

pub(crate) fn dd_mul(lhs: (f64, f64), rhs: (f64, f64)) -> (f64, f64) {
    let (head, head_err) = two_product(lhs.0, rhs.0);
    two_sum(head, head_err + (lhs.0 * rhs.1 + lhs.1 * rhs.0))
}

pub(crate) fn dd_add(lhs: (f64, f64), rhs: (f64, f64)) -> (f64, f64) {
    let (head, head_err) = two_sum(lhs.0, rhs.0);
    two_sum(head, head_err + (lhs.1 + rhs.1))
}

#[expect(
    clippy::arithmetic_side_effects,
    reason = "stored exponents are 1..=2046 and a nonzero subnormal significand's leading-bit index is 0..=51"
)]
pub(crate) fn floor_binary_exponent(value: f64) -> i32 {
    debug_assert!(value.is_finite() && value > 0.0);
    let bits = value.to_bits();
    let stored = ((bits >> 52) & 0x7FF) as i32;
    if stored != 0 {
        stored - 1023
    } else {
        let significand = bits & ((1_u64 << 52) - 1);
        debug_assert_ne!(significand, 0);
        let highest_bit = 63 - significand.leading_zeros() as i32;
        -1074 + highest_bit
    }
}

// `powi` has unspecified precision; exact scales and outward bounds need the
// represented power itself, including at the subnormal and overflow endpoints.
pub(crate) const fn exact_power_of_two(shift: i32) -> f64 {
    match shift {
        ..=-1075 => 0.0,
        -1074..=-1023 => f64::from_bits(1_u64 << shift.wrapping_add(1074)),
        -1022..=1023 => f64::from_bits((shift.wrapping_add(1023) as u64) << 52),
        _ => f64::INFINITY,
    }
}

/// A product decomposition whose residual is exactly representable as binary64.
///
/// A binary64 product has at most 106 significant bits.  If its rounded head
/// has exponent `e >= -969`, its exact low bit is no smaller than `2^-1074`,
/// so the fused residual can be carried by the returned tail.  A lower normal
/// head, a subnormal head, or a nonzero product that rounds to zero may have a
/// residual below the binary64 grid and is declined rather than silently
/// returning a false expansion. Exact zero products are admitted separately.
pub(crate) fn two_product_exact(left: f64, right: f64) -> Option<(f64, f64)> {
    let product = left * right;
    if !product.is_finite() {
        return None;
    }
    if product == 0.0 {
        return (left == 0.0 || right == 0.0).then_some((product, 0.0));
    }
    if !product.is_normal() || floor_binary_exponent(product.abs()) < MIN_EXACT_PRODUCT_EXPONENT {
        return None;
    }
    let tail = left.mul_add(right, -product);
    tail.is_finite().then_some((product, tail))
}

/// [`two_product`] that declines a non-finite head instead of returning it
/// with a zero tail: the rectangle solver bails on such a product.
pub(crate) fn checked_two_product(left: f64, right: f64) -> Option<(f64, f64)> {
    let (head, tail) = two_product(left, right);
    head.is_finite().then_some((head, tail))
}

pub(crate) fn dd_sub(left: (f64, f64), right: (f64, f64)) -> (f64, f64) {
    dd_add(left, (-right.0, -right.1))
}

/// [`dd_mul`] declining a non-finite head, for the rectangle solver.
pub(crate) fn checked_dd_mul(left: (f64, f64), right: (f64, f64)) -> Option<(f64, f64)> {
    checked_two_product(left.0, right.0)?;
    let product = dd_mul(left, right);
    product.0.is_finite().then_some(product)
}

impl ExactSign {
    pub(in crate::geometry) const fn as_i8(self) -> i8 {
        match self {
            Self::Negative => -1,
            Self::Zero => 0,
            Self::Positive => 1,
        }
    }

    /// Sign of an exact quotient. Zero absorbs the otherwise relative signs:
    /// a homogeneous denominator's sign cannot leak into the rational zero.
    pub(in crate::geometry) const fn quotient(self, denominator: Self) -> Self {
        match (self, denominator) {
            (Self::Zero, _) | (_, Self::Zero) => Self::Zero,
            (Self::Negative, Self::Positive) | (Self::Positive, Self::Negative) => Self::Negative,
            (Self::Negative, Self::Negative) | (Self::Positive, Self::Positive) => Self::Positive,
        }
    }

    /// The sign read through a homogeneous weight: a negative weight
    /// reverses it, and a zero weight leaves it as computed.
    pub(in crate::geometry) const fn weighted_by(self, weight: Self) -> Self {
        match (self, weight) {
            (Self::Negative, Self::Negative) => Self::Positive,
            (Self::Positive, Self::Negative) => Self::Negative,
            (sign, _) => sign,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[rstest::rstest]
    #[case::i32_min(i32::MIN, 0.0)]
    #[case::negative_exponent_1075(-1075, 0.0)]
    #[case::negative_exponent_1074(-1074, f64::from_bits(1))]
    #[case::negative_exponent_1023(-1023, f64::MIN_POSITIVE / 2.0)]
    #[case::negative_exponent_1022(-1022, f64::MIN_POSITIVE)]
    #[case::negative_exponent_1(-1, 0.5)]
    #[case::exponent_0(0, 1.0)]
    #[case::exponent_1(1, 2.0)]
    #[case::exponent_1023(1023, f64::from_bits(0x7FE0_0000_0000_0000))]
    #[case::exponent_1024(1024, f64::INFINITY)]
    #[case::i32_max(i32::MAX, f64::INFINITY)]
    fn binary_powers_cover_normal_subnormal_and_range_endpoints(
        #[case] exponent: i32,
        #[case] expected: f64,
    ) {
        assert_eq!(exact_power_of_two(exponent).to_bits(), expected.to_bits());
    }

    /// Known residuals, including magnitudes a splitter would overflow and a
    /// residual rounded to the subnormal grid.
    #[test]
    fn product_matches_known_fused_residuals() {
        let cases = [
            (
                "safe nonzero residual",
                0x3FF1_9999_9999_999A,
                0x3FF4_CCCC_CCCC_CCCD,
                0x3FF6_E147_AE14_7AE2,
                0x3C54_7AE1_47AE_1480,
            ),
            (
                "rescaled nonzero residual",
                0x7FEF_FFFF_FFFF_FFFF,
                0x3FB9_9999_9999_999A,
                0x7FB9_9999_9999_9999,
                0x7C49_9999_9999_9998,
            ),
            (
                "rescaled exact power",
                0x7E70_0000_0000_0000,
                0x0170_0000_0000_0000,
                0x3FF0_0000_0000_0000,
                0x0000_0000_0000_0000,
            ),
            (
                "underflow residual",
                0x2082_6B6C_1DD3_EF04,
                0x9FC0_6EE1_DBDA_1774,
                0x8052_EB12_A8DA_CDFD,
                0x0000_0000_0000_0002,
            ),
        ];
        for &(name, lhs_bits, rhs_bits, expected_head, expected_tail) in &cases {
            let (lhs, rhs) = (f64::from_bits(lhs_bits), f64::from_bits(rhs_bits));
            let (head, tail) = two_product(lhs, rhs);
            assert_eq!(head.to_bits(), expected_head, "{name}: head");
            assert_eq!(tail.to_bits(), expected_tail, "{name}: tail");
        }
    }
    #[test]
    fn exact_product_matches_known_fused_residuals() {
        let cases = [
            (
                "ordinary",
                0x3FF1_9999_9999_999A,
                0x3FF4_CCCC_CCCC_CCCD,
                0x3FF6_E147_AE14_7AE2,
                0x3C54_7AE1_47AE_1480,
            ),
            (
                "mixed exponent",
                0x6974_E718_D7D7_625A,
                0x01A5_6E1F_C2F8_F359,
                0x2B2B_FF2E_E48E_0530,
                0xA7B9_6B30_449B_05B0,
            ),
            (
                "maximum finite half",
                0x7FEF_FFFF_FFFF_FFFF,
                0x3FE0_0000_0000_0000,
                0x7FDF_FFFF_FFFF_FFFF,
                0x0000_0000_0000_0000,
            ),
        ];
        for &(name, lhs, rhs, expected_head, expected_tail) in &cases {
            let (lhs, rhs) = (f64::from_bits(lhs), f64::from_bits(rhs));
            let Some((head, tail)) = two_product_exact(lhs, rhs) else {
                panic!("{name}: product residual was outside the exact fast domain")
            };
            assert_eq!(head.to_bits(), expected_head, "{name}: head");
            if expected_tail == 0 {
                assert_eq!(tail, 0.0, "{name}: tail");
            } else {
                assert_eq!(tail.to_bits(), expected_tail, "{name}: tail");
            }
        }
    }
    #[test]
    fn exact_product_declines_an_unrepresentable_normal_head_residual() {
        // x² = 2^-1022 + 2^-1073 + 2^-1126. The rounded head is normal,
        // but the final term is below the binary64 subnormal grid; an FMA tail
        // cannot carry the exact residual as a single f64.
        let x = f64::from_bits(0x2000_0000_0000_0001);
        let head = x * x;
        assert!(head.is_normal());
        assert_eq!(head.to_bits(), 0x0010_0000_0000_0002);
        assert_eq!(x.mul_add(x, -head), 0.0);
        assert_eq!(two_product_exact(x, x), None);
    }
    #[test]
    fn exact_product_admits_zero_and_representable_boundaries() {
        assert_eq!(two_product_exact(0.0, f64::MAX), Some((0.0, 0.0)));
        assert_eq!(two_product_exact(-0.0, 3.0), Some((-0.0, 0.0)));

        let near_threshold = f64::from_bits(0x0360_0000_0000_0001);
        assert!(near_threshold.is_normal());
        let (_, threshold_tail) = two_product_exact(near_threshold, 1.0 + f64::EPSILON)
            .expect("the threshold residual is representable");
        assert_eq!(threshold_tail.to_bits(), 0x2);
        let (negative_head, _) = two_product_exact(-near_threshold, 1.0 + f64::EPSILON)
            .expect("negative normal product is in the exact fast domain");
        assert!(negative_head.is_sign_negative());

        // The exact product is representable, but a subnormal head is outside
        // the fast contract because its residual may require a finer grid.
        assert_eq!(two_product_exact(f64::MIN_POSITIVE, 0.5), None);
        assert_eq!(
            two_product_exact(f64::MIN_POSITIVE, f64::MIN_POSITIVE),
            None
        );
        assert!(two_product_exact(f64::MAX, 0.5).is_some());
        assert_eq!(two_product_exact(f64::MAX, 2.0), None);
        assert_eq!(two_product_exact(f64::INFINITY, 1.0), None);
        assert_eq!(two_product_exact(f64::NAN, 1.0), None);
    }
    #[test]
    fn checked_product_declines_only_a_non_finite_head() {
        assert_eq!(checked_two_product(1e200, 1e200), None);
        assert_eq!(checked_two_product(3.0, 4.0), Some((12.0, 0.0)));
        assert_eq!(
            checked_two_product(f64::MAX, 0.5).map(|(h, _)| h),
            Some(f64::from_bits(0x7FDF_FFFF_FFFF_FFFF))
        );
    }
}
