//! Pole-inclusive bounds of actual polar stereographic constructors.
//!
//! Outer images may cross the longitude cut or include the represented pole.
//! Their coordinate-bank reversal remains unavailable there. Physical
//! injectivity belongs to the selected polar map and endpoint quotient owners.

use super::{ProjectionImage, conformal, conic, sin_cos_bounds};
use crate::geographic::GeodeticPole;
use crate::geometry::interval::Interval;

/// Actual execution owner, including its native spherical antipode collar.
#[derive(Clone, Copy)]
pub(in crate::crs) enum PolarExecution {
    Fixed,
    Native,
}

const WORKING_MARGIN: f64 = 512.0 * f64::EPSILON;
const INVERSE_MARGIN: f64 = 2e-10;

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

/// Native sign reflection is exact, including the closed represented pole.
fn orient_latitude(latitude: Interval, sign: f64) -> Interval {
    if sign < 0.0 {
        Interval::from_bounds(-latitude.upper(), -latitude.lower())
    } else {
        latitude
    }
}

fn parameters(parameters: [f64; 3], es: f64) -> Option<(f64, Interval, Interval)> {
    let [sign, scale, origin] = parameters;
    (parameters.iter().all(|value| value.is_finite())
        && matches!(sign, -1.0 | 1.0)
        && sign * scale > 0.0
        && origin == 0.0
        && (0.0..=0.02).contains(&es))
    .then(|| {
        (
            sign,
            Interval::exact(scale.abs()),
            Interval::exact(es).sqrt(),
        )
    })
}

/// Validate an already designated polar constructor and identify its represented pole.
pub(in crate::crs) fn represented_pole(coefficients: [f64; 3], es: f64) -> Option<GeodeticPole> {
    let (sign, ..) = parameters(coefficients, es)?;
    Some(if sign > 0.0 {
        GeodeticPole::North
    } else {
        GeodeticPole::South
    })
}

/// Complete finite-success image and independent ordinary domain/chart facts.
pub(in crate::crs) fn image(
    direction: i32,
    es: f64,
    coefficients: [f64; 3],
    input: [Interval; 4],
    execution: PolarExecution,
) -> Option<ProjectionImage> {
    let (sign, scale, eccentricity) = parameters(coefficients, es)?;
    if !input[..2].iter().all(|axis| finite(*axis)) {
        return None;
    }
    let pole = std::f64::consts::FRAC_PI_2;
    let antipode_collar = if matches!(execution, PolarExecution::Native) && es == 0.0 {
        1e-8
    } else {
        0.0
    };
    if direction > 0 {
        if input[1].lower() < -pole || input[1].upper() > pole {
            return None;
        }
        let latitude = orient_latitude(input[1], sign);
        if latitude.lower() <= -pole {
            // No finite outer image covers a box reaching the true antipode.
            return None;
        }
        // tan(colatitude/2) stays finite and stable at the represented pole.
        let colatitude = Interval::exact(pole)
            .sub(latitude)
            .mul(Interval::exact(0.5));
        let tangent = monotone(colatitude, f64::tan);
        let sine = sin_cos_bounds(latitude)?[0];
        let correction = monotone(
            eccentricity.mul(monotone(eccentricity.mul(sine), f64::atanh)),
            f64::exp,
        );
        let mut rho = tangent.mul(correction).mul(scale);
        // Include the actual fixed/ellipsoidal represented-pole snap without
        // building a separate sub-resolution branch model.
        if latitude.upper() >= pole - WORKING_MARGIN {
            rho = Interval::from_bounds(0.0, rho.upper().max(0.0));
        }
        let [sin, cos] = sin_cos_bounds(input[0])?;
        let xy =
            [rho.mul(sin), rho.mul(cos).mul(Interval::exact(-sign))].map(|axis| widen(axis, 0.0));
        if !xy.iter().all(|axis| finite(*axis)) {
            return None;
        }
        let width = input[0].upper() - input[0].lower();
        Some(ProjectionImage {
            xy,
            reversed: (latitude.upper() < pole && width < std::f64::consts::TAU).then_some(false),
            domain_admitted: latitude.lower() > -pole + antipode_collar,
        })
    } else {
        let rho = conic::radius(input[0], input[1]);
        if !finite(rho) {
            return None;
        }
        let oriented_y = input[1].mul(Interval::exact(-sign));
        let angle = conic::angle(input[0], oriented_y);
        let longitude = angle.unwrap_or(Interval::from_bounds(
            -std::f64::consts::PI,
            std::f64::consts::PI,
        ));
        let latitude_at = |radius: f64| {
            if radius <= 0.0 {
                Interval::exact(pole)
            } else {
                // The radius enclosure can reach the least subnormal beside
                // the represented origin. Its ratio with scale may overflow
                // even though the isometric latitude and its inverse are
                // bounded; keep the logarithmic difference finite.
                let psi = monotone(scale, f64::ln).sub(monotone(Interval::exact(radius), f64::ln));
                conformal::latitude(psi, eccentricity)
            }
        };
        let low = latitude_at(rho.upper());
        let high = latitude_at(rho.lower());
        let latitude = widen(
            Interval::from_bounds(low.lower(), high.upper()),
            INVERSE_MARGIN,
        );
        let latitude =
            Interval::from_bounds(latitude.lower().max(-pole), latitude.upper().min(pole));
        Some(ProjectionImage {
            xy: [longitude, orient_latitude(latitude, sign)],
            reversed: (rho.lower() > 0.0 && angle.is_some() && latitude.upper() < pole)
                .then_some(false),
            domain_admitted: latitude.lower() > -pole + antipode_collar,
        })
    }
}

/// Lift an angle cover into every overlapping input longitude copy.
pub(super) fn longitude_cover(input: Interval, cover: Interval) -> Interval {
    if cover.upper() - cover.lower() >= std::f64::consts::TAU {
        return input;
    }
    let period = std::f64::consts::TAU;
    let first = ((input.lower() - cover.upper()) / period).ceil();
    let last = ((input.upper() - cover.lower()) / period).floor();
    if !first.is_finite() || !last.is_finite() || first > last {
        // The complete path owns final empty-preimage classification.
        return cover;
    }
    Interval::from_bounds(
        (cover.lower() + first * period).next_down(),
        (cover.upper() + last * period).next_up(),
    )
}

/// Finite target preimages without requiring the entire supplied source box to
/// exclude the antipode. This permits bounded restriction of a physical Full.
pub(in crate::crs) fn source_cover(
    direction: i32,
    es: f64,
    coefficients: [f64; 3],
    input: [Interval; 4],
    target: [Interval; 2],
    execution: PolarExecution,
) -> Option<[Interval; 2]> {
    parameters(coefficients, es)?;
    if !input[..2].iter().chain(&target).all(|axis| finite(*axis)) {
        return None;
    }
    let mut opposite = input;
    opposite[..2].copy_from_slice(&target);
    if direction > 0 {
        let inverse = image(-1, es, coefficients, opposite, execution)?;
        Some([longitude_cover(input[0], inverse.xy[0]), inverse.xy[1]])
    } else {
        let pole = std::f64::consts::FRAC_PI_2;
        let latitude = widen(target[1], INVERSE_MARGIN);
        opposite[1] =
            Interval::from_bounds(latitude.lower().max(-pole), latitude.upper().min(pole));
        Some(
            image(1, es, coefficients, opposite, execution)
                .map_or([input[0], input[1]], |image| image.xy),
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn input(x: Interval, y: Interval) -> [Interval; 4] {
        [x, y, Interval::exact(0.0), Interval::exact(0.0)]
    }

    #[test]
    fn represented_pole_bounds_do_not_promote_an_lcc_apex_or_a_longitude_chart() {
        let pole = std::f64::consts::FRAC_PI_2;
        let full_longitude = Interval::from_bounds(-std::f64::consts::PI, std::f64::consts::PI);
        let coefficients = [1.0, 2.0, 0.0];
        let polar_input = input(full_longitude, Interval::exact(pole));
        let forward = image(1, 0.0, coefficients, polar_input, PolarExecution::Fixed).unwrap();
        assert!(forward.domain_admitted);
        assert_eq!(forward.reversed, None);
        assert!(
            forward
                .xy
                .iter()
                .all(|axis| axis.contains_zero() && axis.abs_upper() < 1e-9)
        );
        assert!(conic::image(1, 0.0, coefficients, polar_input).is_none());
        let origin = input(Interval::exact(0.0), Interval::exact(0.0));
        assert!(conic::image(-1, 0.0, coefficients, origin).is_none());
        let inverse = image(-1, 0.0, coefficients, origin, PolarExecution::Fixed).unwrap();
        assert!(inverse.domain_admitted);
        assert_eq!(inverse.reversed, None);
        assert!(inverse.xy[0].lower() <= -std::f64::consts::PI);
        assert!(inverse.xy[0].upper() >= std::f64::consts::PI);
        assert!(inverse.xy[1].lower() <= pole && pole <= inverse.xy[1].upper());
        let south_coefficients = [-1.0, -2.0, 0.0];
        let south = image(-1, 0.0, south_coefficients, origin, PolarExecution::Native).unwrap();
        assert!(south.domain_admitted);
        assert_eq!(south.xy[1].lower(), -pole);
        assert!(
            image(
                1,
                0.0,
                south_coefficients,
                input(full_longitude, Interval::exact(-pole)),
                PolarExecution::Native,
            )
            .unwrap()
            .domain_admitted,
            "exact reflection must retain the closed represented south pole",
        );

        let full = input(full_longitude, Interval::from_bounds(-pole, pole));
        assert!(image(1, 0.0, coefficients, full, PolarExecution::Fixed).is_none());
        let cover = source_cover(
            1,
            0.0,
            coefficients,
            full,
            [Interval::from_bounds(-0.01, 0.01); 2],
            PolarExecution::Fixed,
        )
        .unwrap();
        assert!(cover[1].lower() > 1.0);
        assert_eq!(cover[1].upper(), pole);
    }

    #[test]
    fn native_spherical_antipode_collar_is_not_a_fixed_kernel_domain() {
        let point = input(
            Interval::exact(0.0),
            Interval::exact(-std::f64::consts::FRAC_PI_2 + 5e-9),
        );
        let native = image(1, 0.0, [1.0, 2.0, 0.0], point, PolarExecution::Native).unwrap();
        let fixed = image(1, 0.0, [1.0, 2.0, 0.0], point, PolarExecution::Fixed).unwrap();
        assert!(!native.domain_admitted);
        assert!(fixed.domain_admitted);
    }
}
