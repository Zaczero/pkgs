//! Finite disk radii that retain their scale until coordinate publication.
//!
//! Geographic values use selected-semimajor-axis units, planar values native
//! coordinate units. A rounded accessor can overflow or underflow without
//! changing the retained finite radius into Full or zero.

use super::quality::DiskPolicy;
use crate::error::Result;
use crate::geometry::{
    ExactDyadic, GeometryErrorKind, axis_pow2_scale, power_of_two_exponent, scale_by_power_of_two,
};

/// A finite nonnegative significand multiplied by an integral power of two.
///
/// Nonzero significands are normalized into `[1, 2)`. The exponent is retained
/// separately so division by a measuring axis cannot erase a small radius.
#[derive(Clone, Copy, Debug, PartialEq, serde::Deserialize, serde::Serialize)]
pub(crate) struct DiskRadius {
    significand: f64,
    exponent: i32,
}

impl DiskRadius {
    /// Normalize an already-scaled finite radius without narrowing its value.
    pub(crate) fn from_parts(value: f64, exponent: i32) -> Result<Self> {
        if !value.is_finite() || value < 0.0 {
            return Err(GeometryErrorKind::NonNegativeFinite("radius", value).into());
        }
        if value == 0.0 {
            return Ok(Self {
                significand: 0.0,
                exponent: 0,
            });
        }
        // A second exact power-of-two scale normalizes even the least positive
        // subnormal, for which one finite scale cannot reach unity.
        let first = axis_pow2_scale(value);
        let scaled = value * first;
        let second = axis_pow2_scale(scaled);
        let exponent = exponent
            .checked_sub(power_of_two_exponent(first))
            .and_then(|value| value.checked_sub(power_of_two_exponent(second)))
            .ok_or_else(|| GeometryErrorKind::unrepresentable_output("disk radius exponent"))?;
        Ok(Self {
            significand: scaled * second,
            exponent,
        })
    }

    /// Round a temporary dyadic magnitude without narrowing its binary exponent.
    pub(in crate::geometry::constructive) fn from_dyadic_magnitude(
        value: ExactDyadic,
    ) -> Result<Self> {
        Self::from_rational_magnitude(&crate::geometry::ExactRational::from_dyadic(value))
    }

    /// Round a geometric phase after its rational cancellation, retaining its exponent.
    pub(in crate::geometry::constructive) fn from_rational_magnitude(
        value: &crate::geometry::ExactRational,
    ) -> Result<Self> {
        let (numerator, denominator) = value.components();
        if numerator.is_zero() {
            return Self::from_parts(0.0, 0);
        }
        let binary_exponent = |value: &ExactDyadic| -> Result<i64> {
            let words = value.limbs.as_slice();
            let top = words.last().expect("a nonzero dyadic has a magnitude");
            let bit = i64::try_from(words.len().wrapping_sub(1))
                .expect("a stored dyadic limb count fits its exponent domain")
                .wrapping_mul(i64::from(u64::BITS))
                .wrapping_add(i64::from(
                    u64::BITS.wrapping_sub(1).wrapping_sub(top.leading_zeros()),
                ));
            value.exponent.checked_add(bit).ok_or_else(|| {
                GeometryErrorKind::unrepresentable_output("construction magnitude exponent")
            })
        };
        let exponent = binary_exponent(numerator)?
            .checked_sub(binary_exponent(denominator)?)
            .ok_or_else(|| {
                GeometryErrorKind::unrepresentable_output("construction magnitude exponent")
            })?;
        let mut numerator = numerator.clone().abs();
        numerator.exponent = numerator.exponent.checked_sub(exponent).ok_or_else(|| {
            GeometryErrorKind::unrepresentable_output("construction magnitude exponent")
        })?;
        Self::from_parts(
            crate::geometry::ExactRational::new(numerator, denominator.clone())?.round()?,
            i32::try_from(exponent).map_err(|_| {
                GeometryErrorKind::unrepresentable_output("construction magnitude exponent")
            })?,
        )
    }

    /// Retained numerical state, independent of a rounded public accessor.
    pub(crate) const fn parts(self) -> (f64, i32) {
        (self.significand, self.exponent)
    }

    /// Whether the retained value is actually zero, rather than rounded to it.
    pub(crate) const fn is_zero(self) -> bool {
        self.significand == 0.0
    }

    /// Multiply without losing a small intermediate before later scaling.
    pub(crate) fn product(self, factor: f64) -> Result<Self> {
        let factor = Self::from_parts(factor, 0)?;
        self.product_radius(factor)
    }

    /// Multiply two retained scales without narrowing either intermediate.
    pub(in crate::geometry::constructive) fn product_radius(self, factor: Self) -> Result<Self> {
        if self.is_zero() || factor.is_zero() {
            return Self::from_parts(0.0, 0);
        }
        let exponent = self
            .exponent
            .checked_add(factor.exponent)
            .ok_or_else(|| GeometryErrorKind::unrepresentable_output("disk radius exponent"))?;
        Self::from_parts(self.significand * factor.significand, exponent)
    }

    /// Divide by a finite positive scale while retaining the binary exponent.
    pub(crate) fn quotient(self, divisor: f64) -> Result<Self> {
        if !divisor.is_finite() || divisor <= 0.0 {
            return Err(GeometryErrorKind::message(
                "disk radius scale must be positive and finite",
            ));
        }
        let divisor = Self::from_parts(divisor, 0)?;
        self.quotient_radius(divisor)
    }

    /// Divide by a positive retained scale before either operand is narrowed.
    pub(in crate::geometry::constructive) fn quotient_radius(self, divisor: Self) -> Result<Self> {
        if divisor.is_zero() {
            return Err(GeometryErrorKind::message(
                "disk radius scale must be positive and finite",
            ));
        }
        let exponent = self
            .exponent
            .checked_sub(divisor.exponent)
            .ok_or_else(|| GeometryErrorKind::unrepresentable_output("disk radius exponent"))?;
        Self::from_parts(self.significand / divisor.significand, exponent)
    }

    /// Convert a solved distance into radius units in the required direction.
    ///
    /// The temporary product compares the rounded quotient with the supplied
    /// numerical distance. This preserves the solver's enclosing/inscribed
    /// radius publication; it neither reruns that solve nor affects accessors.
    pub(crate) fn from_ratio(value: f64, divisor: f64, policy: DiskPolicy) -> Result<Self> {
        let source = Self::from_parts(value, 0)?;
        let candidate = source.quotient(divisor)?;
        if source.is_zero() {
            return Ok(candidate);
        }
        let product = candidate
            .temporary_dyadic()
            .try_product(&ExactDyadic::from_f64(divisor))?;
        let ordering = product.cmp(&source.temporary_dyadic());
        let significand = match policy {
            DiskPolicy::Enclosing if ordering.is_lt() => candidate.significand.next_up(),
            DiskPolicy::Inscribed if ordering.is_gt() => candidate.significand.next_down(),
            DiskPolicy::Enclosing | DiskPolicy::Inscribed => candidate.significand,
        };
        Self::from_parts(significand, candidate.exponent)
    }

    /// Temporary arithmetic input for construction checks, never retained state.
    pub(in crate::geometry::constructive) fn temporary_dyadic(self) -> ExactDyadic {
        let mut value = ExactDyadic::from_f64(self.significand);
        value.exponent = value.exponent.wrapping_add(i64::from(self.exponent));
        value
    }

    /// Compare finite retained radii without materializing their physical size.
    pub(crate) fn compare(self, other: Self) -> std::cmp::Ordering {
        match (self.is_zero(), other.is_zero()) {
            (true, true) => std::cmp::Ordering::Equal,
            (true, false) => std::cmp::Ordering::Less,
            (false, true) => std::cmp::Ordering::Greater,
            (false, false) => self
                .exponent
                .cmp(&other.exponent)
                .then_with(|| self.significand.total_cmp(&other.significand)),
        }
    }

    /// Ratio for a positional objective; only the final ratio can underflow.
    pub(crate) fn ratio(self, denominator: Self) -> f64 {
        debug_assert!(!denominator.is_zero());
        let exponent = i64::from(self.exponent).wrapping_sub(i64::from(denominator.exponent));
        rounded_scaled(self.significand / denominator.significand, exponent)
    }

    /// Round only after a final physical or source-coordinate scale is applied.
    ///
    /// Infinity and zero here describe the binary64 display range, not the
    /// semantic state of this finite disk.
    pub(crate) fn scaled(self, factor: f64) -> f64 {
        debug_assert!(factor.is_finite() && factor >= 0.0);
        if self.is_zero() || factor == 0.0 {
            return 0.0;
        }
        let first = axis_pow2_scale(factor);
        let intermediate = factor * first;
        let second = axis_pow2_scale(intermediate);
        let significand = self.significand * (intermediate * second);
        let exponent = i64::from(self.exponent)
            .wrapping_sub(i64::from(power_of_two_exponent(first)))
            .wrapping_sub(i64::from(power_of_two_exponent(second)));
        rounded_scaled(significand, exponent)
    }
}

/// Avoid an enormous scale loop after the final result has left binary64 range.
fn rounded_scaled(significand: f64, exponent: i64) -> f64 {
    if significand == 0.0 {
        return 0.0;
    }
    if exponent > i64::from(f64::MAX_EXP) {
        return f64::INFINITY;
    }
    // Normalized products are below four; leave two binary positions for that
    // significand and for rounding onto the least positive subnormal.
    let least_subnormal = i64::from(f64::MIN_EXP).wrapping_sub(i64::from(f64::MANTISSA_DIGITS));
    if exponent < least_subnormal.wrapping_sub(2) {
        return 0.0;
    }
    // All remaining exponents fit i32, independently of the retained scale.
    let exponent = i32::try_from(exponent).expect("a binary64 scaling exponent fits i32");
    scale_by_power_of_two(significand, exponent)
}

#[cfg(test)]
mod tests {
    use std::cmp::Ordering;

    use super::{DiskPolicy, DiskRadius};

    #[test]
    fn rational_phase_rounding_retains_a_sub_binary64_exponent() {
        let mut numerator = crate::geometry::ExactDyadic::one();
        numerator.exponent = -2100;
        let value = crate::geometry::ExactRational::new(
            numerator,
            crate::geometry::ExactDyadic::from_f64(3.0),
        )
        .unwrap();
        let phase = DiskRadius::from_rational_magnitude(&value).unwrap();
        assert!(!phase.is_zero());
        assert_eq!(phase.scaled(1.0), 0.0);
        assert!(
            (phase.ratio(DiskRadius::from_parts(1.0, -2100).unwrap()) - 1.0 / 3.0).abs()
                < f64::EPSILON
        );
    }

    #[test]
    fn normalized_radius_recovers_subnormal_after_final_scaling() {
        let radius = DiskRadius::from_parts(1.0, -1075).unwrap();
        assert!(!radius.is_zero());
        assert_eq!(radius.scaled(1.0), 0.0);
        assert_eq!(radius.scaled(2.0), f64::from_bits(1));
        assert_eq!(
            DiskRadius::from_parts(1.5, -1075).unwrap().scaled(1.0),
            f64::from_bits(1)
        );
    }

    #[test]
    fn axis_division_retains_a_radius_below_the_binary64_range() {
        let radius = DiskRadius::from_parts(1e-300, 0)
            .unwrap()
            .quotient(1e308)
            .unwrap();
        assert!(!radius.is_zero());
        assert_eq!(radius.scaled(1.0), 0.0);
        // Two rounded significand operations can move the recovered value by
        // one ulp; the physical scale must not erase it altogether.
        let recovered = radius.scaled(1e308);
        assert!(recovered >= 1e-300_f64.next_down());
        assert!(recovered <= 1e-300_f64.next_up());
    }

    #[test]
    fn display_overflow_does_not_make_the_retained_radius_unbounded() {
        let radius = DiskRadius::from_parts(1.0, 1024).unwrap();
        assert_eq!(radius.scaled(1.0), f64::INFINITY);
        assert_eq!(radius.scaled(0.25), 2.0_f64.powi(1022));
        assert_eq!(
            radius.compare(DiskRadius::from_parts(1.5, 1024).unwrap()),
            Ordering::Less
        );
    }

    #[test]
    fn finite_input_extremes_survive_normalization() {
        for value in [f64::from_bits(1), f64::MIN_POSITIVE, 1.0, f64::MAX] {
            let radius = DiskRadius::from_parts(value, 0).unwrap();
            assert_eq!(radius.scaled(1.0), value);
        }
    }

    #[test]
    fn solved_radius_conversion_preserves_its_one_sided_policy() {
        let inner = DiskRadius::from_ratio(1.0, 3.0, DiskPolicy::Inscribed).unwrap();
        let outer = DiskRadius::from_ratio(1.0, 3.0, DiskPolicy::Enclosing).unwrap();
        assert_eq!(inner.scaled(1.0), 1.0 / 3.0);
        assert_eq!(outer.scaled(1.0), (1.0_f64 / 3.0).next_up());
    }
}
