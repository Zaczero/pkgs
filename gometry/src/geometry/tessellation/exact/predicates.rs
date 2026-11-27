//! Filtered orientation and in-circle predicates.
//!
//! Three routes answer the same question at rising cost: a floating filter
//! whose error bound may exclude zero, an integer lattice when the inputs are
//! small whole numbers, and the exact determinant when neither can decide.

use std::cmp::Ordering;

use super::{
    ExactDyadic, ExactSign, GeometryErrorKind, Interval, Result, XY, incircle,
    stored_orientation_sign, try_difference,
};

/// Branchless check that a nonzero component lies outside `[2^-HALF_EXP, 2^HALF_EXP]`
/// (including subnormals, infinities, and NaNs).
#[inline]
const fn component_out_of_range<const HALF_EXP: u64>(value: f64) -> bool {
    const { assert!(HALF_EXP < 1023) };
    let min_bits: u64 = 1023_u64.wrapping_sub(HALF_EXP) << 52;
    let span_bits: u64 = 2_u64.wrapping_mul(HALF_EXP) << 52;
    let abs_bits = value.to_bits() & 0x7FFF_FFFF_FFFF_FFFF;
    (abs_bits != 0) & (abs_bits.wrapping_sub(min_bits) > span_bits)
}

/// Shewchuk's stage-A orientation filter: the plain float determinant is the
/// answer whenever its magnitude clears an a-priori bound on its rounding
/// error, `(3 + 16ε)ε` times the sum of the term magnitudes, which covers
/// the two differences and the two products. Costs a handful of flops and
/// decides almost every call; the interval filter and the dyadic path behind
/// it take what it declines, including anything non-finite.
#[inline]
pub(in crate::geometry) fn orient2d_float(a: XY, b: XY, c: XY) -> Option<ExactSign> {
    // Components in [2^-450, 2^450] lie on the 2^-502 lattice.
    // Degree-two products and cancellations cannot underflow; the upper
    // bound also leaves room for the determinant sum and its error bound.
    let (acx, acy, bcx, bcy) = (a.x - c.x, a.y - c.y, b.x - c.x, b.y - c.y);
    if component_out_of_range::<450>(acx)
        | component_out_of_range::<450>(acy)
        | component_out_of_range::<450>(bcx)
        | component_out_of_range::<450>(bcy)
    {
        return None;
    }
    orient2d_normal_components(acx, acy, bcx, bcy)
}

/// Stage-A determinant filter for rounded source-coordinate differences
/// already admitted to the component domain of `orient2d_float`.
#[inline]
pub(in crate::geometry) fn orient2d_normal_components(
    acx: f64,
    acy: f64,
    bcx: f64,
    bcy: f64,
) -> Option<ExactSign> {
    const ERRBOUND: f64 = (3.0 + 16.0 * f64::EPSILON) * f64::EPSILON;
    let (left, right) = (acx * bcy, acy * bcx);
    let det = left - right;
    let detsum = left.abs() + right.abs();
    if !det.is_finite() || !detsum.is_finite() {
        return None;
    }
    let bound = ERRBOUND * detsum;
    if det > bound {
        Some(ExactSign::Positive)
    } else if det < -bound {
        Some(ExactSign::Negative)
    } else {
        None
    }
}

/// Shewchuk's stage-A in-circle filter: the lifted 3x3 determinant with the
/// `(10 + 96ε)ε` bound on its permanent.
#[inline]
pub(in crate::geometry) fn incircle_float(a: XY, b: XY, c: XY, d: XY) -> Option<ExactSign> {
    const ERRBOUND: f64 = (10.0 + 96.0 * f64::EPSILON) * f64::EPSILON;
    // The relative-error filter requires normal intermediate arithmetic.
    // Components in [2^-200, 2^200] lie on the 2^-252 lattice, so every
    // nonzero degree-four intermediate is at least 2^-1008. Products and
    // their sums stay below 2^804, and a nonzero permanent is at least
    // 2^-800, keeping its error bound normal too.
    let (adx, ady) = (a.x - d.x, a.y - d.y);
    let (bdx, bdy) = (b.x - d.x, b.y - d.y);
    let (cdx, cdy) = (c.x - d.x, c.y - d.y);
    if component_out_of_range::<200>(adx)
        | component_out_of_range::<200>(ady)
        | component_out_of_range::<200>(bdx)
        | component_out_of_range::<200>(bdy)
        | component_out_of_range::<200>(cdx)
        | component_out_of_range::<200>(cdy)
    {
        return None;
    }
    let (bdxcdy, cdxbdy) = (bdx * cdy, cdx * bdy);
    let alift = adx * adx + ady * ady;
    let (cdxady, adxcdy) = (cdx * ady, adx * cdy);
    let blift = bdx * bdx + bdy * bdy;
    let (adxbdy, bdxady) = (adx * bdy, bdx * ady);
    let clift = cdx * cdx + cdy * cdy;
    let det = alift * (bdxcdy - cdxbdy) + blift * (cdxady - adxcdy) + clift * (adxbdy - bdxady);
    let permanent = (bdxcdy.abs() + cdxbdy.abs()) * alift
        + (cdxady.abs() + adxcdy.abs()) * blift
        + (adxbdy.abs() + bdxady.abs()) * clift;
    if !det.is_finite() || !permanent.is_finite() {
        return None;
    }
    let bound = ERRBOUND * permanent;
    if det > bound {
        Some(ExactSign::Positive)
    } else if det < -bound {
        Some(ExactSign::Negative)
    } else {
        None
    }
}

/// The inputs scaled to integers on one common power of two, sign preserved,
/// when every scaled magnitude is below 2^21. Lattice data (rasters, integer
/// metres, regular grids) lands here, and it is exactly the data whose
/// cocircular and collinear cases defeat every floating filter; the degree-4
/// in-circle determinant of six such terms stays below 2^92, so `i128` is
/// exact without allocating.
pub(in crate::geometry) fn lattice_integers<const N: usize>(values: [f64; N]) -> Option<[i128; N]> {
    const LIMIT_BITS: u32 = 21;
    let mut mantissas = [0_i64; N];
    let mut exponents = [i32::MAX; N];
    for ((mantissa_slot, exponent_slot), value) in
        mantissas.iter_mut().zip(&mut exponents).zip(values)
    {
        if !value.is_finite() {
            return None;
        }
        if value == 0.0 {
            continue;
        }
        let bits = value.to_bits();
        let biased = ((bits >> 52) & 0x7FF) as i32;
        let fraction = bits & ((1_u64 << 52) - 1);
        let (mut mantissa, mut exponent) = if biased == 0 {
            (fraction, -1074)
        } else {
            (fraction | (1_u64 << 52), biased.wrapping_sub(1075))
        };
        let trailing = mantissa.trailing_zeros();
        mantissa = mantissa.wrapping_shr(trailing);
        exponent = exponent.wrapping_add(trailing as i32);
        *mantissa_slot = if value < 0.0 {
            (mantissa as i64).wrapping_neg()
        } else {
            mantissa as i64
        };
        *exponent_slot = exponent;
    }
    let common = exponents.iter().copied().min().unwrap_or(i32::MAX);
    let mut scaled = [0_i128; N];
    for ((&mantissa, &exponent), scaled_value) in mantissas.iter().zip(&exponents).zip(&mut scaled)
    {
        if mantissa == 0 {
            continue;
        }
        let shift = exponent.wrapping_sub(common);
        let bits = 64_u32.wrapping_sub(mantissa.unsigned_abs().leading_zeros());
        if shift < 0 || (shift as u32).wrapping_add(bits) > LIMIT_BITS {
            return None;
        }
        *scaled_value = i128::from(mantissa) << shift;
    }
    Some(scaled)
}

pub(in crate::geometry) fn sign_of_i128(value: i128) -> ExactSign {
    match value.cmp(&0) {
        Ordering::Greater => ExactSign::Positive,
        Ordering::Less => ExactSign::Negative,
        Ordering::Equal => ExactSign::Zero,
    }
}

pub(in crate::geometry) fn orient2d_lattice(a: XY, b: XY, c: XY) -> Option<ExactSign> {
    let [ax, ay, bx, by, cx, cy] = lattice_integers([a.x, a.y, b.x, b.y, c.x, c.y])?;
    Some(sign_of_i128(
        bx.wrapping_sub(ax)
            .wrapping_mul(cy.wrapping_sub(ay))
            .wrapping_sub(by.wrapping_sub(ay).wrapping_mul(cx.wrapping_sub(ax))),
    ))
}

pub(in crate::geometry) fn incircle_lattice(a: XY, b: XY, c: XY, d: XY) -> Option<ExactSign> {
    let [ax, ay, bx, by, cx, cy, dx, dy] =
        lattice_integers([a.x, a.y, b.x, b.y, c.x, c.y, d.x, d.y])?;
    let (adx, ady) = (ax.wrapping_sub(dx), ay.wrapping_sub(dy));
    let (bdx, bdy) = (bx.wrapping_sub(dx), by.wrapping_sub(dy));
    let (cdx, cdy) = (cx.wrapping_sub(dx), cy.wrapping_sub(dy));
    let alift = adx.wrapping_mul(adx).wrapping_add(ady.wrapping_mul(ady));
    let blift = bdx.wrapping_mul(bdx).wrapping_add(bdy.wrapping_mul(bdy));
    let clift = cdx.wrapping_mul(cdx).wrapping_add(cdy.wrapping_mul(cdy));
    let bcdet = bdx.wrapping_mul(cdy).wrapping_sub(cdx.wrapping_mul(bdy));
    let cadet = cdx.wrapping_mul(ady).wrapping_sub(adx.wrapping_mul(cdy));
    let abdet = adx.wrapping_mul(bdy).wrapping_sub(bdx.wrapping_mul(ady));
    Some(sign_of_i128(
        alift
            .wrapping_mul(bcdet)
            .wrapping_add(blift.wrapping_mul(cadet))
            .wrapping_add(clift.wrapping_mul(abdet)),
    ))
}

#[inline]
pub(in crate::geometry) fn orient2d(a: XY, b: XY, c: XY) -> ExactSign {
    if let Some(sign) = orient2d_float(a, b, c) {
        debug_assert_eq!(
            sign,
            stored_orientation_sign(a.x, a.y, b.x, b.y, c.x, c.y),
            "float-filtered orient2d disagrees"
        );
        return sign;
    }
    orient2d_slow(a, b, c)
}

#[cold]
#[inline(never)]
fn orient2d_slow(a: XY, b: XY, c: XY) -> ExactSign {
    if let Some(sign) = orient2d_lattice(a, b, c) {
        debug_assert_eq!(
            sign,
            stored_orientation_sign(a.x, a.y, b.x, b.y, c.x, c.y),
            "lattice orient2d disagrees"
        );
        return sign;
    }
    stored_orientation_sign(a.x, a.y, b.x, b.y, c.x, c.y)
}

/// The interval filter for the in-circle determinant, with the same
/// containment argument and the same exact fallback.
pub(in crate::geometry) fn incircle_filtered(a: XY, b: XY, c: XY, d: XY) -> Option<ExactSign> {
    let value = Interval::exact;
    let displacement = |point: XY| {
        (
            value(point.x).sub(value(d.x)),
            value(point.y).sub(value(d.y)),
        )
    };
    let (adx, ady) = displacement(a);
    let (bdx, bdy) = displacement(b);
    let (cdx, cdy) = displacement(c);
    if !(adx.is_finite()
        && ady.is_finite()
        && bdx.is_finite()
        && bdy.is_finite()
        && cdx.is_finite()
        && cdy.is_finite())
    {
        return None;
    }
    let alift = adx.mul(adx).add(ady.mul(ady));
    let blift = bdx.mul(bdx).add(bdy.mul(bdy));
    let clift = cdx.mul(cdx).add(cdy.mul(cdy));
    let bcdet = bdx.mul(cdy).sub(cdx.mul(bdy));
    let cadet = cdx.mul(ady).sub(adx.mul(cdy));
    let abdet = adx.mul(bdy).sub(bdx.mul(ady));
    if !(alift.is_finite()
        && blift.is_finite()
        && clift.is_finite()
        && bcdet.is_finite()
        && cadet.is_finite()
        && abdet.is_finite())
    {
        return None;
    }
    let determinant = alift.mul(bcdet).add(blift.mul(cadet)).add(clift.mul(abdet));
    determinant.sign()
}

pub(in crate::geometry) fn same_xy(left: XY, right: XY) -> bool {
    crate::geometry::canonical_f64_bits(left.x) == crate::geometry::canonical_f64_bits(right.x)
        && crate::geometry::canonical_f64_bits(left.y)
            == crate::geometry::canonical_f64_bits(right.y)
}

pub(in crate::geometry) fn diameter_contains_filtered(a: XY, b: XY, point: XY) -> Option<bool> {
    let exact = Interval::exact;
    let pa = (
        exact(point.x).sub(exact(a.x)),
        exact(point.y).sub(exact(a.y)),
    );
    let pb = (
        exact(point.x).sub(exact(b.x)),
        exact(point.y).sub(exact(b.y)),
    );
    if !(pa.0.is_finite() && pa.1.is_finite() && pb.0.is_finite() && pb.1.is_finite()) {
        return None;
    }
    let dot = pa.0.mul(pb.0).add(pa.1.mul(pb.1));
    dot.is_finite()
        .then(|| dot.sign())
        .flatten()
        .map(|sign| sign != ExactSign::Positive)
}

/// Exact containment in the circle through one, two, or three source points.
///
/// A one-point candidate is an identity test.  A two-point candidate is the
/// diameter disk, whose exact predicate is `(p-a)·(p-b) <= 0`.  A three-point
/// candidate uses the oriented exact in-circle determinant.
pub(in crate::geometry) fn try_circle_contains(support: &[XY], point: XY) -> Result<bool> {
    match support {
        [only] => Ok(same_xy(*only, point)),
        [a, b] => {
            if let Some(contains) = diameter_contains_filtered(*a, *b, point) {
                return Ok(contains);
            }
            let pa = (try_difference(point.x, a.x)?, try_difference(point.y, a.y)?);
            let pb = (try_difference(point.x, b.x)?, try_difference(point.y, b.y)?);
            let dot = pa.0.try_product(&pb.0)?.try_add(pa.1.try_product(&pb.1)?)?;
            Ok(dot.sign() != ExactSign::Positive)
        },
        [a, b, c] => {
            let orientation = orient2d(*a, *b, *c);
            if orientation == ExactSign::Zero {
                return Ok(false);
            }
            let determinant = incircle(*a, *b, *c, point)?;
            Ok(match orientation {
                ExactSign::Positive => determinant != ExactSign::Negative,
                ExactSign::Negative => determinant != ExactSign::Positive,
                ExactSign::Zero => unreachable!(),
            })
        },
        _ => Err(GeometryErrorKind::Invalid(
            "minimum circle support must contain one, two, or three points".into(),
        )
        .into()),
    }
}

/// Compare squared distances between two source pairs without rounding or
/// forming a floating-point square.
pub(in crate::geometry) fn try_squared_distance_cmp(
    left_a: XY,
    left_b: XY,
    right_a: XY,
    right_b: XY,
) -> Result<Ordering> {
    let squared = |a: XY, b: XY| -> Result<ExactDyadic> {
        let dx = try_difference(a.x, b.x)?;
        let dy = try_difference(a.y, b.y)?;
        dx.try_product(&dx)?.try_add(dy.try_product(&dy)?)
    };
    Ok(squared(left_a, left_b)?.cmp(&squared(right_a, right_b)?))
}
