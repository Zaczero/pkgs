//! Resolved LCC directional cone/radial laws.
//!
//! The native constructor lends its signed exponent, radius multiplier and
//! radial origin. Their common isometric-latitude relation supplies whole-piece
//! bounds; apex, antipode and angular cut handling remain explicit.

use super::{ProjectionImage, conformal, sin_cos_bounds};
use crate::geometry::interval::Interval;

const WORKING_MARGIN: f64 = 512.0 * f64::EPSILON;
/// The native polar inverse stops at 1e-10 radians. The final correction and
/// ordinary eccentricity contraction fit within twice that stopping scale.
const INVERSE_MARGIN: f64 = 2e-10;
/// Native spherical antipode rejection uses a 1e-8 angular neighbourhood.
const POLE_MARGIN: f64 = 1e-8;

fn widen(value: Interval, absolute: f64) -> Interval {
    let margin = absolute + WORKING_MARGIN * (1.0 + value.abs_upper());
    Interval::from_bounds(
        (value.lower() - margin).next_down(),
        (value.upper() + margin).next_up(),
    )
}

fn monotone(value: Interval, function: impl Fn(f64) -> f64) -> Interval {
    widen(
        Interval::from_bounds(function(value.lower()), function(value.upper())),
        0.0,
    )
}

const fn finite(value: Interval) -> bool {
    value.lower().is_finite() && value.upper().is_finite()
}

fn absolute(value: Interval) -> Interval {
    Interval::from_bounds(
        if value.lower() <= 0.0 && value.upper() >= 0.0 {
            0.0
        } else {
            value.lower().abs().min(value.upper().abs())
        },
        value.abs_upper(),
    )
}

pub(super) fn radius(x: Interval, y: Interval) -> Interval {
    let x = absolute(x);
    let y = absolute(y);
    // Match the native radial owner's scaled hypot, not a square-sum that can
    // overflow or underflow while the radius itself remains representable.
    let low = x.lower().hypot(y.lower());
    let high = x.upper().hypot(y.upper());
    let margin = WORKING_MARGIN * high;
    Interval::from_bounds(
        (low - margin).next_down().max(0.0),
        (high + margin).next_up(),
    )
}

/// A complete atan2 rectangle excluding its origin and negative-axis cut.
pub(super) fn angle(y: Interval, x: Interval) -> Option<Interval> {
    if !finite(x) || !finite(y) || x.lower() <= 0.0 && y.lower() <= 0.0 && y.upper() >= 0.0 {
        return None;
    }
    let corners = [
        y.lower().atan2(x.lower()),
        y.lower().atan2(x.upper()),
        y.upper().atan2(x.lower()),
        y.upper().atan2(x.upper()),
    ];
    Some(widen(
        Interval::from_bounds(
            corners.into_iter().fold(f64::INFINITY, f64::min),
            corners.into_iter().fold(f64::NEG_INFINITY, f64::max),
        ),
        0.0,
    ))
}

fn directional_image(
    direction: i32,
    parameters: [f64; 3],
    eccentricity_squared: f64,
    input: [Interval; 4],
) -> Option<ProjectionImage> {
    let [n, multiplier, origin] = parameters;
    if !parameters.iter().all(|value| value.is_finite())
        || n == 0.0
        || n * multiplier <= 0.0
        || !(0.0..=0.02).contains(&eccentricity_squared)
        || !input[..2].iter().all(|axis| finite(*axis))
    {
        return None;
    }
    let eccentricity = Interval::exact(eccentricity_squared).sqrt();
    let exponent = Interval::exact(n);
    let multiplier = Interval::exact(multiplier);
    let origin = Interval::exact(origin);
    let xy = if direction > 0 {
        if input[0].abs_upper() > std::f64::consts::PI
            || input[1].abs_upper() >= std::f64::consts::FRAC_PI_2 - POLE_MARGIN
        {
            return None;
        }
        let theta = input[0].mul(exponent);
        if theta.abs_upper() >= std::f64::consts::PI {
            return None;
        }
        let psi = conformal::isometric(input[1], eccentricity)?;
        let rho = monotone(psi.mul(exponent).neg(), f64::exp).mul(multiplier);
        let [sin, cos] = sin_cos_bounds(theta)?;
        [rho.mul(sin), origin.sub(rho.mul(cos))]
    } else {
        let sign = Interval::exact(n.signum());
        let x = input[0].mul(sign);
        let y = origin.sub(input[1]).mul(sign);
        let rho = radius(x, y);
        if rho.lower() <= 0.0 {
            return None;
        }
        let longitude = angle(x, y)?.div(exponent);
        if longitude.abs_upper() > std::f64::consts::PI {
            return None;
        }
        let psi = monotone(rho.div(Interval::exact(parameters[1].abs())), f64::ln)
            .div(exponent)
            .neg();
        let latitude = widen(conformal::latitude(psi, eccentricity), INVERSE_MARGIN);
        if latitude.abs_upper() >= std::f64::consts::FRAC_PI_2 - POLE_MARGIN {
            return None;
        }
        [longitude, latitude]
    };
    xy.iter()
        .all(|axis| finite(*axis))
        .then_some(ProjectionImage {
            xy: xy.map(|axis| widen(axis, 0.0)),
            reversed: Some(false),
            domain_admitted: true,
        })
}

/// Complete ordinary kernel image: radians to radial units, or the reverse.
pub(in crate::crs) fn image(
    direction: i32,
    eccentricity_squared: f64,
    parameters: [f64; 3],
    input: [Interval; 4],
) -> Option<ProjectionImage> {
    directional_image(direction, parameters, eccentricity_squared, input)
}

/// Undo the geometric relation with the native inverse's numerical latitude
/// margin included before transport. No opposite operation is executed.
pub(in crate::crs) fn source_cover(
    direction: i32,
    eccentricity_squared: f64,
    parameters: [f64; 3],
    input: [Interval; 4],
    target: [Interval; 2],
) -> Option<[Interval; 2]> {
    image(direction, eccentricity_squared, parameters, input)?;
    let mut opposite_input = input;
    opposite_input[..2].copy_from_slice(&target);
    if direction < 0 {
        opposite_input[1] = widen(target[1], INVERSE_MARGIN);
    }
    Some(
        directional_image(
            direction.checked_neg()?,
            parameters,
            eccentricity_squared,
            opposite_input,
        )
        .map_or([input[0], input[1]], |image| image.xy),
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn radial_bounds_preserve_representable_large_and_small_radii() {
        for scale in [1e200, 1e-200] {
            let actual = radius(Interval::exact(3.0 * scale), Interval::exact(4.0 * scale));
            let expected = 5.0 * scale;
            assert!(actual.lower() > 0.0 && actual.upper().is_finite());
            assert!(actual.lower() <= expected && expected <= actual.upper());
        }
    }
}
