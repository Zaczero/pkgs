//! Extended-range boundary-length scores and stable original-row ownership.

use std::cmp::Ordering;

use crate::geometry::numerics::product::{dd_add, floor_binary_exponent, two_sum};
use crate::geometry::{
    XY, axis_pow2_scale, point_distance, power_of_two_exponent, scale_by_power_of_two,
    scaled_residual,
};

/// A nonnegative binary64 significand times an extended binary exponent.
#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct ScaledLength {
    pub(in crate::geometry) significand: f64,
    pub(in crate::geometry) exponent: i32,
}

impl ScaledLength {
    /// Rank a numerical source length before binary64 range reduction.
    ///
    /// These lengths contain products/reductions of finite coordinate, angular
    /// and metric factors. Their combined exponent fits the extended `i32`
    /// carrier even when the reported binary64 length would overflow.
    pub(crate) fn from_dyadic(
        mut value: crate::geometry::ExactDyadic,
    ) -> crate::error::Result<Self> {
        let Some(&top) = value.limbs.last() else {
            return Ok(Self::default());
        };
        let bits = value
            .limbs
            .len()
            .wrapping_sub(1)
            .wrapping_mul(64)
            .wrapping_add(64_usize.wrapping_sub(top.leading_zeros() as usize));
        let exponent = value.exponent.wrapping_add(
            i64::try_from(bits.wrapping_sub(1))
                .expect("source length significand fits its index domain"),
        );
        value.exponent = value.exponent.wrapping_sub(exponent);
        let significand = crate::geometry::ExactRational::from_dyadic(value).round()?;
        Ok(Self::from_scaled(
            significand,
            i32::try_from(exponent).expect("finite source factors bound the length exponent"),
        ))
    }

    pub(crate) fn from_finite(value: f64) -> Self {
        debug_assert!(value.is_finite() && value >= 0.0);
        Self::from_scaled(value, 0)
    }

    pub(crate) fn from_scaled(value: f64, exponent: i32) -> Self {
        debug_assert!(value.is_finite() && value >= 0.0);
        if value.total_cmp(&0.0) == Ordering::Equal {
            return Self::default();
        }
        let adjustment = floor_binary_exponent(value);
        Self {
            significand: scale_by_power_of_two(value, adjustment.wrapping_neg()),
            exponent: exponent.wrapping_add(adjustment),
        }
    }

    pub(crate) fn is_positive(self) -> bool {
        self.significand > 0.0
    }

    pub(crate) fn compare(self, other: Self) -> Ordering {
        match (
            self.significand.total_cmp(&0.0) == Ordering::Equal,
            other.significand.total_cmp(&0.0) == Ordering::Equal,
        ) {
            (true, true) => Ordering::Equal,
            (true, false) => Ordering::Less,
            (false, true) => Ordering::Greater,
            (false, false) => self
                .exponent
                .cmp(&other.exponent)
                .then_with(|| self.significand.total_cmp(&other.significand)),
        }
    }
}

/// A guarded binary64 reduction of positive lengths without an f64 range cap.
///
/// The rank orders binary64 length terms, not an exact sum of generally
/// non-rational lengths.
#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct ScaledLengthSum {
    high: f64,
    low: f64,
    exponent: i32,
    nonzero: bool,
}

impl ScaledLengthSum {
    pub(crate) fn add(&mut self, length: ScaledLength) {
        if !length.is_positive() {
            return;
        }
        if !self.nonzero {
            self.high = length.significand;
            self.exponent = length.exponent;
            self.nonzero = true;
            return;
        }

        let term = if length.exponent > self.exponent {
            let shift = self.exponent.wrapping_sub(length.exponent);
            self.high = scale_by_power_of_two(self.high, shift);
            self.low = scale_by_power_of_two(self.low, shift);
            self.exponent = length.exponent;
            length.significand
        } else {
            scale_by_power_of_two(
                length.significand,
                length.exponent.wrapping_sub(self.exponent),
            )
        };
        (self.high, self.low) = dd_add((self.high, self.low), (term, 0.0));
        self.normalize();
    }

    fn normalize(&mut self) {
        let adjustment = floor_binary_exponent(self.high);
        self.high = scale_by_power_of_two(self.high, adjustment.wrapping_neg());
        self.low = scale_by_power_of_two(self.low, adjustment.wrapping_neg());
        self.exponent = self.exponent.wrapping_add(adjustment);
    }

    pub(crate) fn rank(self) -> ScaledLength {
        if !self.nonzero {
            return ScaledLength::default();
        }
        ScaledLength::from_scaled(two_sum(self.high, self.low).0, self.exponent)
    }
}

/// Choose the longest computed complete border; equal scores use the lowest row.
///
/// Overlap ownership can admit zero scores. Gap recipients require a positive
/// shared border with an already owned region.
pub(crate) fn longest_border_ranked_owner(
    rows: impl IntoIterator<Item = (usize, ScaledLength)>,
    include_zero: bool,
) -> Option<usize> {
    let mut best: Option<(usize, ScaledLength)> = None;
    for (row, rank) in rows {
        if !include_zero && !rank.is_positive() {
            continue;
        }
        let replace = if let Some((best_row, best_rank)) = best {
            let order = rank.compare(best_rank);
            order == Ordering::Greater || (order == Ordering::Equal && row < best_row)
        } else {
            true
        };
        if replace {
            best = Some((row, rank));
        }
    }
    best.map(|(row, _)| row)
}

pub(crate) fn scaled_point_distance(start: XY, end: XY) -> ScaledLength {
    let distance = point_distance(start, end);
    if distance.is_finite() {
        return ScaledLength::from_finite(distance);
    }

    let (dx, dx_base_exponent) = scaled_difference(start.x, end.x);
    let (dy, dy_base_exponent) = scaled_difference(start.y, end.y);
    let dx_world_exponent = if dx.abs().total_cmp(&0.0) == Ordering::Equal {
        None
    } else {
        Some(dx_base_exponent.wrapping_add(floor_binary_exponent(dx.abs())))
    };
    let dy_world_exponent = if dy.abs().total_cmp(&0.0) == Ordering::Equal {
        None
    } else {
        Some(dy_base_exponent.wrapping_add(floor_binary_exponent(dy.abs())))
    };
    let common_exponent = match (dx_world_exponent, dy_world_exponent) {
        (Some(dx), Some(dy)) => dx.max(dy),
        (Some(dx), None) => dx,
        (None, Some(dy)) => dy,
        (None, None) => return ScaledLength::default(),
    };
    let dx = dx_world_exponent.map_or(0.0, |_| {
        scale_by_power_of_two(dx, dx_base_exponent.wrapping_sub(common_exponent))
    });
    let dy = dy_world_exponent.map_or(0.0, |_| {
        scale_by_power_of_two(dy, dy_base_exponent.wrapping_sub(common_exponent))
    });
    ScaledLength::from_scaled(dx.hypot(dy), common_exponent)
}

fn scaled_difference(start: f64, end: f64) -> (f64, i32) {
    let delta = end - start;
    if delta.is_finite() {
        return (delta, 0);
    }
    let scale = axis_pow2_scale(start.abs().max(end.abs()));
    (
        scaled_residual(end, start, scale),
        power_of_two_exponent(scale).wrapping_neg(),
    )
}
#[cfg(test)]
mod tests {
    use super::*;

    #[rstest::rstest]
    #[case::overflow(f64::MAX, 2.0, Ordering::Greater)]
    #[case::underflow(f64::from_bits(1), 0.5, Ordering::Less)]
    fn dyadic_source_lengths_retain_order_outside_binary64_range(
        #[case] value: f64,
        #[case] factor: f64,
        #[case] order: Ordering,
    ) {
        let product = crate::geometry::ExactDyadic::from_f64(value)
            .try_product(&crate::geometry::ExactDyadic::from_f64(factor))
            .unwrap();
        let rank = ScaledLength::from_dyadic(product).unwrap();
        assert!(rank.is_positive());
        assert_eq!(rank.compare(ScaledLength::from_finite(value)), order);
    }

    #[test]
    fn scaled_point_distance_keeps_small_residual_at_large_offset() {
        let origin = XY::new(1.0e308, 0.0);
        let short = scaled_point_distance(origin, XY::new(1.0e308, 1.0e-300));
        let long = scaled_point_distance(origin, XY::new(1.0e308, 2.0e-300));
        assert!(short.is_positive());
        assert!(long.is_positive());
        assert_eq!(short.compare(long), Ordering::Less);
    }

    #[test]
    fn scaled_point_distance_carries_norm_past_f64_max() {
        let maximum = f64::MAX;
        let length = scaled_point_distance(XY::new(-maximum, -maximum), XY::new(maximum, maximum));
        assert!(length.is_positive());
        assert!(length.significand.is_finite());
        assert!(length.exponent > floor_binary_exponent(maximum));
    }

    #[test]
    fn scaled_point_distance_keeps_multiaxis_overflow_ranks_finite() {
        let axis = scaled_point_distance(XY::new(0.0, 0.0), XY::new(1.5e308, 0.0));
        let diagonal = scaled_point_distance(XY::new(0.0, 0.0), XY::new(1.5e308, 1.5e308));
        assert!((1.0..2.0).contains(&axis.significand));
        assert!((1.0..2.0).contains(&diagonal.significand));
        assert_eq!(diagonal.compare(axis), Ordering::Greater);
        let axis = scaled_point_distance(XY::new(-1.2e308, 0.0), XY::new(1.2e308, 0.0));
        let diagonal =
            scaled_point_distance(XY::new(-1.2e308, -1.2e308), XY::new(1.2e308, 1.2e308));
        assert!((1.0..2.0).contains(&axis.significand));
        assert!((1.0..2.0).contains(&diagonal.significand));
        assert_eq!(diagonal.compare(axis), Ordering::Greater);
        let subnormal =
            scaled_point_distance(XY::new(-1.2e308, 0.0), XY::new(1.2e308, f64::from_bits(1)));
        assert_eq!(subnormal.compare(axis), Ordering::Equal);
    }

    #[test]
    fn compensated_length_rank_retains_small_following_terms() {
        use crate::geometry::numerics::product::exact_power_of_two;
        let mut base = ScaledLengthSum::default();
        base.add(ScaledLength::from_finite(exact_power_of_two(60)));
        let base_rank = base.rank();
        let mut below = base;
        for _ in 0..127 {
            below.add(ScaledLength::from_finite(1.0));
        }
        assert_eq!(below.rank().compare(base_rank), Ordering::Equal);
        let mut above = base;
        for _ in 0..256 {
            above.add(ScaledLength::from_finite(1.0));
        }
        assert_eq!(above.rank().compare(base_rank), Ordering::Greater);
    }

    #[test]
    fn overlap_rank_preserves_lowest_row_when_all_borders_are_zero() {
        let zero = ScaledLength::default();
        assert_eq!(
            longest_border_ranked_owner([(1, zero), (0, zero)], true),
            Some(0)
        );
    }

    #[test]
    fn gap_rank_ignores_rows_without_a_border() {
        let zero = ScaledLength::default();
        let positive = ScaledLength::from_finite(1.0);
        assert_eq!(
            longest_border_ranked_owner([(0, zero), (1, positive)], false),
            Some(1)
        );
        assert_eq!(
            longest_border_ranked_owner([(0, zero), (1, zero)], false),
            None
        );
    }

    #[test]
    fn overflowed_gap_rank_keeps_lowest_row_tie() {
        let tied = ScaledLength::from_scaled(1.5, 1024);
        assert_eq!(
            longest_border_ranked_owner([(1, tied), (0, tied)], false),
            Some(0)
        );
    }
}
