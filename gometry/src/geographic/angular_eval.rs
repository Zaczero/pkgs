//! Portable working-precision evaluation for reduced geographic angles.

use std::f64::consts::{FRAC_2_PI, FRAC_PI_2};

/// Outward component allowance for the reduced sine/cosine kernel.
///
/// The alternating tails on |r| <= 0.8 are bounded by 0.8^19/19!, and
/// 0.8^20/20!, respectively. The two coefficient absolute sums are <2.
/// Propagating binary64 rounding through each term (including r² and the
/// final sine multiplication) by at most 32 roundings gives <128 epsilon,
/// including coefficient rounding and a subnormal additive allowance.
pub(crate) const REDUCED_TRIG_ERROR: f64 = 128.0 * f64::EPSILON;

/// Sine and cosine of a finite argument in [-0.8, 0.8] radians.
///
/// Preserve signed zero and the relative resolution of tiny angles. Use
/// ordinary fixed-order arithmetic, without reliance on platform libm.
pub(crate) fn reduced_sin_cos(radians: f64) -> [f64; 2] {
    debug_assert!(radians.abs() <= 0.8);
    let z = radians * radians;
    let sine = radians
        * horner(z, [
            -1.0 / 6.0,
            1.0 / 120.0,
            -1.0 / 5_040.0,
            1.0 / 362_880.0,
            -1.0 / 39_916_800.0,
            1.0 / 6_227_020_800.0,
            -1.0 / 1_307_674_368_000.0,
            1.0 / 355_687_428_096_000.0,
        ]);
    let cosine = horner(z, [
        -1.0 / 2.0,
        1.0 / 24.0,
        -1.0 / 720.0,
        1.0 / 40_320.0,
        -1.0 / 3_628_800.0,
        1.0 / 479_001_600.0,
        -1.0 / 87_178_291_200.0,
        1.0 / 20_922_789_888_000.0,
        -1.0 / 6_402_373_705_728_000.0,
    ]);
    [sine, cosine]
}

fn horner<const N: usize>(z: f64, coefficients: [f64; N]) -> f64 {
    let tail = coefficients
        .into_iter()
        .rev()
        .reduce(|acc, c| z * acc + c)
        .unwrap_or(0.0);
    z * tail + 1.0
}

/// Sine and cosine of a finite radian argument with magnitude at most 8.
///
/// Fused subtraction and the low word of π/2 preserve the residual at a
/// represented radian seam (unlike subtracting a binary64 turn).
pub(crate) fn small_radian_sin_cos(radians: f64) -> [f64; 2] {
    const HALF_PI_LOW: f64 = 6.123_233_995_736_766e-17;

    debug_assert!(radians.abs() <= 8.0);
    if radians.abs() <= 0.78 {
        return reduced_sin_cos(radians);
    }
    let q = (radians * FRAC_2_PI).round_ties_even();
    let residual = q.mul_add(-FRAC_PI_2, radians) - q * HALF_PI_LOW;
    let [sin, cos] = reduced_sin_cos(residual);
    match (q as i32).rem_euclid(4) {
        0 => [sin, cos],
        1 => [cos, -sin],
        2 => [-sin, -cos],
        _ => [-cos, sin],
    }
}

/// Principal angle of a finite nonzero direction with bounded components.
///
/// Ratios stay within [0,1]. Reducing around 0, 1/2, or 1 confines the
/// alternating atan series to |t| <= 1/4 (apart from roundoff) and gives
/// a next omitted term below (1/4)^25/25. The fixed-order computation,
/// branch constants, and quadrant assembly use less than 128 epsilon of
/// absolute angular error. Signed axes keep their quadrant identity.
pub(crate) fn direction_angle(y: f64, x: f64) -> f64 {
    use std::f64::consts::{FRAC_PI_4, PI};
    fn atan_reduced(t: f64) -> f64 {
        t * horner(t * t, [
            -1.0 / 3.0,
            1.0 / 5.0,
            -1.0 / 7.0,
            1.0 / 9.0,
            -1.0 / 11.0,
            1.0 / 13.0,
            -1.0 / 15.0,
            1.0 / 17.0,
            -1.0 / 19.0,
            1.0 / 21.0,
            -1.0 / 23.0,
        ])
    }
    fn atan_ratio(t: f64) -> f64 {
        if t <= 0.25 {
            atan_reduced(t)
        } else if t <= 0.75 {
            const ATAN_HALF: f64 = 0.463_647_609_000_806_1;
            ATAN_HALF + atan_reduced((t - 0.5) / (1.0 + 0.5 * t))
        } else {
            FRAC_PI_4 + atan_reduced((t - 1.0) / (1.0 + t))
        }
    }
    let xx = x.abs();
    let yy = y.abs();
    if xx == 0.0 && yy == 0.0 {
        return 0.0;
    }
    let angle = if yy > xx {
        FRAC_PI_2 - atan_ratio(xx / yy)
    } else {
        atan_ratio(yy / xx)
    };
    let angle = if x.is_sign_negative() {
        PI - angle
    } else {
        angle
    };
    angle.copysign(y)
}
