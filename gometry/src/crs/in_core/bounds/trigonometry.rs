//! Whole-interval trigonometric bounds shared by directional projection families.

use crate::geometry::interval::Interval;

const EVALUATION_ALLOWANCE: f64 = 512.0 * f64::EPSILON;

/// Working sine/cosine enclosures, including extrema between the endpoints.
pub(in crate::crs) fn sin_cos_bounds(angle: Interval) -> Option<[Interval; 2]> {
    if !angle.lower().is_finite() || !angle.upper().is_finite() {
        return None;
    }
    let all = Interval::from_bounds(-1.0, 1.0);
    if angle.upper() - angle.lower() >= std::f64::consts::TAU {
        return Some([all; 2]);
    }
    let contains_phase = |phase: f64| {
        let first = ((angle.lower() - phase) / std::f64::consts::TAU).floor();
        [first, first + 1.0].into_iter().any(|turn| {
            let value = phase + turn * std::f64::consts::TAU;
            let allowance = EVALUATION_ALLOWANCE * (1.0 + value.abs());
            value + allowance >= angle.lower() && value - allowance <= angle.upper()
        })
    };
    let bound = |first: f64, last: f64, maximum: f64, minimum: f64| {
        let lower = if contains_phase(minimum) {
            -1.0
        } else {
            (first.min(last) - EVALUATION_ALLOWANCE)
                .next_down()
                .max(-1.0)
        };
        let upper = if contains_phase(maximum) {
            1.0
        } else {
            (first.max(last) + EVALUATION_ALLOWANCE).next_up().min(1.0)
        };
        Interval::from_bounds(lower, upper)
    };
    Some([
        bound(
            angle.lower().sin(),
            angle.upper().sin(),
            std::f64::consts::FRAC_PI_2,
            -std::f64::consts::FRAC_PI_2,
        ),
        bound(
            angle.lower().cos(),
            angle.upper().cos(),
            0.0,
            std::f64::consts::PI,
        ),
    ])
}
