//! Ordinary convergence bank of the captured oblique ellipsoidal inverse.
//!
//! A geometric front root supplies a candidate relation, not native success.
//! The actual spherical seed and Newton Jacobian must remain in a regular
//! no-reflection neighbourhood and meet the native twenty-update stopping rule.

use super::{Ellipse, Interval, Orthographic, POLE, finite, normal_radius, square, widen};
use crate::crs::in_core::bounds::{ProjectionImage, sin_cos_bounds};

/// The native Jacobian, with columns in longitude/latitude order.
fn jacobian(
    profile: &Orthographic,
    region: [Interval; 2],
    ellipse: Ellipse,
) -> Option<[[Interval; 2]; 2]> {
    let [sl, cl] = sin_cos_bounds(region[0])?;
    let [sp, cp] = sin_cos_bounds(region[1])?;
    let [s0, c0] = profile.center.map(Interval::exact);
    let nu = normal_radius(sp, ellipse.es);
    let denominator = Interval::exact(1.0).sub(Interval::exact(ellipse.es).mul(sp).mul(sp));
    if denominator.lower() <= 0.0 {
        return None;
    }
    let rho = Interval::exact(1.0 - ellipse.es).mul(nu).div(denominator);
    Some([[nu.mul(cp).mul(cl), rho.neg().mul(sp).mul(sl)], [
        nu.mul(s0).mul(cp).mul(sl),
        rho.mul(cp.mul(c0).add(sp.mul(s0).mul(cl))),
    ]])
}

/// Qualify the complete actual inverse input. Absence is an unavailable
/// ordinary convergence bank, not an empty successful image.
pub(super) fn image(
    profile: &Orthographic,
    xy: [Interval; 2],
    ellipse: Ellipse,
) -> Option<ProjectionImage> {
    let recentered = [
        xy[0],
        xy[1]
            .sub(Interval::exact(ellipse.frame[1]))
            .div(Interval::exact(ellipse.frame[2])),
    ];
    let radial = square(recentered[0]).add(square(recentered[1]));
    if radial.upper() >= 1.0 - profile.inverse_domain_tolerance {
        return None;
    }
    // ortho_e_inverse calls ortho_s_inverse on the recentered coordinates.
    // That callback applies rotation/scale AGAIN; retain this actual seed.
    let seed = profile.inverse_sphere(recentered)?;
    if !seed.domain_admitted {
        return None;
    }
    let root = profile.unrotated_front_preimage(xy, ellipse)?;
    if root[0].abs_upper() >= std::f64::consts::PI || root[1].abs_upper() >= POLE {
        return None;
    }
    let mut error = seed
        .xy
        .into_iter()
        .zip(root)
        .map(|(seed, root)| seed.sub(root).abs_upper())
        .fold(0.0, f64::max);
    let initial = error;
    let mut worst_contraction: f64 = 0.0;
    let mut rounding: f64 = 0.0;
    let mut converged = false;
    for _ in 0..19 {
        let region = root.map(|axis| axis.add(Interval::from_bounds(-error, error)));
        if region[0].abs_upper() >= std::f64::consts::PI || region[1].abs_upper() >= POLE {
            return None;
        }
        let j = jacobian(profile, region, ellipse)?;
        let determinant = j[0][0].mul(j[1][1]).sub(j[0][1].mul(j[1][0]));
        if determinant.lower() <= 0.0 {
            return None;
        }
        let inverse = [
            [j[1][1].div(determinant), j[0][1].neg().div(determinant)],
            [j[1][0].neg().div(determinant), j[0][0].div(determinant)],
        ];
        let variations = j.map(|row| row.into_iter().map(|v| v.upper() - v.lower()).sum::<f64>());
        let contraction = inverse
            .iter()
            .map(|row| {
                row.iter()
                    .zip(variations)
                    .map(|(v, width)| v.abs_upper() * width)
                    .sum::<f64>()
            })
            .fold(0.0, f64::max);
        if !contraction.is_finite() || contraction >= 1.0 {
            return None;
        }
        worst_contraction = worst_contraction.max(contraction);
        let condition = inverse
            .iter()
            .map(|row| row.iter().map(|v| v.abs_upper()).sum::<f64>())
            .fold(0.0, f64::max);
        let floor = 128.0
            * f64::EPSILON
            * condition
            * (1.0
                + xy[0].abs_upper()
                + xy[1].abs_upper()
                + normal_radius(sin_cos_bounds(region[1])?[0], ellipse.es).abs_upper());
        rounding = rounding.max(floor);
        let next = contraction * error + floor;
        if root[0].add(Interval::from_bounds(-next, next)).abs_upper() >= std::f64::consts::PI
            || root[1].add(Interval::from_bounds(-next, next)).abs_upper() >= POLE
        {
            return None;
        }
        if error + next + floor < 1e-12 {
            converged = true;
            break;
        }
        if next > initial || !next.is_finite() {
            return None;
        }
        error = next;
    }
    if !converged {
        return None;
    }
    let allowance = (2e-12 + rounding) / (1.0 - worst_contraction);
    let image = root.map(|v| widen(v.add(Interval::from_bounds(-allowance, allowance))));
    if !finite(image) {
        return None;
    }
    Some(ProjectionImage {
        xy: image,
        reversed: Some(false),
        domain_admitted: true,
    })
}
