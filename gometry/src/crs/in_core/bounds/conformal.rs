//! Isometric and conformal latitude enclosures shared by fixed and native families.

use crate::geometry::interval::Interval;

/// Five native Newton corrections plus their surrounding elementary functions.
const EVALUATION_OPERATIONS: f64 = 5.0 * 40.0 + 16.0;

/// Working latitude-evaluation margin, in radians.
pub(in crate::crs) fn evaluation_margin(magnitude: f64) -> f64 {
    let rounding = Interval::exact(EVALUATION_OPERATIONS).mul(Interval::exact(f64::EPSILON));
    rounding
        .div(Interval::exact(1.0).sub(rounding))
        .mul(Interval::exact(magnitude.max(1.0)))
        .upper()
}

fn monotone(input: Interval, function: impl Fn(f64) -> f64) -> Interval {
    let low = function(input.lower());
    let high = function(input.upper());
    let margin = evaluation_margin(low.abs().max(high.abs()));
    Interval::from_bounds((low - margin).next_down(), (high + margin).next_up())
}

fn latitude_sine(latitude: Interval) -> Interval {
    let sine = monotone(latitude, f64::sin);
    Interval::from_bounds(sine.lower().max(-1.0), sine.upper().min(1.0))
}

/// Isometric latitude psi(phi), including ordinary forward evaluation.
pub(in crate::crs) fn isometric(latitude: Interval, eccentricity: Interval) -> Option<Interval> {
    let pole = std::f64::consts::FRAC_PI_2;
    if latitude.lower() <= -pole || latitude.upper() >= pole {
        return None;
    }
    let spherical = monotone(monotone(latitude, f64::tan), f64::asinh);
    if eccentricity == Interval::exact(0.0) {
        return Some(spherical);
    }
    let correction = eccentricity.mul(monotone(
        eccentricity.mul(latitude_sine(latitude)),
        f64::atanh,
    ));
    let psi = spherical.sub(correction);
    (psi.lower().is_finite() && psi.upper().is_finite()).then_some(psi)
}

/// Complete inverse conformal latitude, tightened until its interval stabilizes.
///
/// phi=atan(sinh(psi+e*atanh(e*sin(phi)))). The right side is monotone in phi
/// and has derivative at most e²/(1-e²). Intersecting from the full codomain
/// retains every solution. On the ordinary ellipsoid bank it contracts, with
/// numerical plateau detection rather than a sampled-domain admission rule.
pub(in crate::crs) fn latitude(psi: Interval, eccentricity: Interval) -> Interval {
    let pole = std::f64::consts::FRAC_PI_2;
    if eccentricity == Interval::exact(0.0) {
        let phi = monotone(psi, |value| value.sinh().atan());
        return Interval::from_bounds(phi.lower().max(-pole), phi.upper().min(pole));
    }
    let mut current = Interval::from_bounds(-pole, pole);
    if eccentricity.upper() * eccentricity.upper() >= 0.5 {
        return current;
    }
    loop {
        let correction = eccentricity.mul(monotone(
            eccentricity.mul(latitude_sine(current)),
            f64::atanh,
        ));
        let next = monotone(psi.add(correction), |value| value.sinh().atan());
        let next = Interval::from_bounds(
            current.lower().max(next.lower().max(-pole)),
            current.upper().min(next.upper().min(pole)),
        );
        if next == current {
            return current;
        }
        if next.lower() > next.upper() {
            return Interval::from_bounds(-pole, pole);
        }
        current = next;
    }
}
