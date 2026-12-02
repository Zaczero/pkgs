//! Binary64 sites of an exact closed affine span, without enumerating floats.

use crate::error::Result;
use crate::geometry::numerics::product::{ExactSign, exact_power_of_two};
use crate::geometry::{ExactDyadic, ExactRational, Point};

/// Find a binary64 spelling of both coordinates of a point on this span.
pub(super) fn span_site(span: [[ExactRational; 2]; 2]) -> Result<Option<Point>> {
    let mut pending = vec![span];
    while let Some(span) = pending.pop() {
        let [[x0, y0], [x1, y1]] = &span;
        match (spacing(x0, x1)?, spacing(y0, y1)?) {
            (Spacing::Empty, _) | (_, Spacing::Empty) => {},
            (Spacing::Split(x), _) => {
                let t = x.try_subtract(x0)?.try_quotient(&x1.try_subtract(x0)?)?;
                let y = y0.try_add(&y1.try_subtract(y0)?.try_product(&t)?)?;
                push_split(&mut pending, span, [x, y]);
            },
            (_, Spacing::Split(y)) => {
                let t = y.try_subtract(y0)?.try_quotient(&y1.try_subtract(y0)?)?;
                let x = x0.try_add(&x1.try_subtract(x0)?.try_product(&t)?)?;
                push_split(&mut pending, span, [x, y]);
            },
            (Spacing::Grid(gx), Spacing::Grid(gy)) => {
                if let Some(site) = lattice_site(&span, &gx, gy)? {
                    return Ok(Some(site));
                }
            },
        }
    }
    Ok(None)
}

fn push_split(
    pending: &mut Vec<[[ExactRational; 2]; 2]>,
    [start, end]: [[ExactRational; 2]; 2],
    middle: [ExactRational; 2],
) {
    pending.push([middle.clone(), end]);
    pending.push([start, middle]);
}

/// A closed binary64 binade (its power-of-two upper endpoint also lies on
/// its finer grid), a strict partition point, or no coordinate at all.
enum Spacing {
    Grid(ExactDyadic),
    Split(ExactRational),
    Empty,
}

fn spacing(a: &ExactRational, b: &ExactRational) -> Result<Spacing> {
    let (lo, hi) = ordered(a, b)?;
    let zero = ExactRational::zero();
    if lo.try_cmp(&zero)?.is_lt() {
        if hi.try_cmp(&zero)?.is_gt() {
            return Ok(Spacing::Split(zero));
        }
        return Ok(
            match nonnegative_spacing(&zero.try_subtract(hi)?, &zero.try_subtract(lo)?)? {
                Spacing::Split(p) => Spacing::Split(zero.try_subtract(&p)?),
                grid @ (Spacing::Grid(_) | Spacing::Empty) => grid,
            },
        );
    }
    nonnegative_spacing(lo, hi)
}

fn ordered<'a>(
    a: &'a ExactRational,
    b: &'a ExactRational,
) -> Result<(&'a ExactRational, &'a ExactRational)> {
    Ok(if a.try_cmp(b)?.is_le() {
        (a, b)
    } else {
        (b, a)
    })
}

fn nonnegative_spacing(lo: &ExactRational, hi: &ExactRational) -> Result<Spacing> {
    let (_, first) = lo.outward_bounds()?;
    let (last, _) = hi.outward_bounds()?;
    if first > last {
        return Ok(Spacing::Empty);
    }
    let exponent =
        |x: f64| i32::from(u16::try_from((x.to_bits() >> 52) & 0x7FF).expect("binary64 exponent"));
    let first_bin = exponent(first).max(1);
    let mut last_bin = exponent(last).max(1);
    let boundary = |bin: i32| ExactRational::from_f64(exact_power_of_two(bin.wrapping_sub(1023)));
    // A singleton represented coordinate cannot cause a strict split. On a
    // wider interval the upper power-of-two may close the finer binade.
    if first < last && last_bin > first_bin && hi.try_cmp(&boundary(last_bin))?.is_eq() {
        last_bin = last_bin.wrapping_sub(1);
    }
    if first_bin < last_bin {
        return Ok(Spacing::Split(boundary(last_bin)));
    }
    Ok(Spacing::Grid(ExactDyadic::from_f64(exact_power_of_two(
        first_bin.wrapping_sub(1075),
    ))))
}

fn lattice_site(
    [[x0, y0], [x1, y1]]: &[[ExactRational; 2]; 2],
    gx: &ExactDyadic,
    gy: ExactDyadic,
) -> Result<Option<Point>> {
    let dx = x1.try_subtract(x0)?;
    let dy = y1.try_subtract(y0)?;
    if dx.is_zero() || dy.is_zero() {
        let (xlo, _) = ordered(x0, x1)?;
        let (ylo, _) = ordered(y0, y1)?;
        // Both coordinate intervals already contain a representable point.
        return Ok(Some(Point::new_raw_xy(
            xlo.outward_bounds()?.1,
            ylo.outward_bounds()?.1,
        )));
    }
    // For x = gx * i and y = gy * j, incidence is a*i + b*j = c.
    // Clear all rational denominators before solving the integer equation.
    let a = dy.try_product(&ExactRational::from_dyadic(gx.clone()))?;
    let b = dx.try_product(&ExactRational::from_dyadic(gy.neg()))?;
    let c = dy.try_product(x0)?.try_subtract(&dx.try_product(y0)?)?;
    let (an, ad) = a.components();
    let (bn, bd) = b.components();
    let (cn, cd) = c.components();
    let a = an.try_product(&bd.try_product(cd)?)?;
    let b = bn.try_product(&ad.try_product(cd)?)?;
    let c = cn.try_product(&ad.try_product(bd)?)?;
    let (gcd, bezout_a) = bezout(a, b.clone())?;
    let factor = ExactRational::new(c, gcd.clone())?;
    if !factor.is_integer() {
        return Ok(None);
    }
    let (numerator, denominator) = factor.components();
    let origin =
        gx.try_product(&bezout_a.try_product(&numerator.try_exact_quotient(denominator)?)?)?;
    let step = gx.try_product(&positive(b.try_exact_quotient(&gcd)?))?;
    let (lo, hi) = ordered(x0, x1)?;
    let offset = lo.try_subtract(&ExactRational::from_dyadic(origin.clone()))?;
    let (n, d) = offset.components();
    let divisor = d.try_product(&step)?;
    let mut k = n.nearest_integer_quotient_ties_to_zero(&divisor)?;
    if k.try_product(&divisor)?.cmp(n).is_lt() {
        k = k.try_add(ExactDyadic::one())?;
    }
    let x = ExactRational::from_dyadic(origin.try_add(step.try_product(&k)?)?);
    if x.try_cmp(hi)?.is_gt() {
        return Ok(None);
    }
    let y = y0.try_add(&dy.try_product(&x.try_subtract(x0)?.try_quotient(&dx)?)?)?;
    Ok(Some(Point::new_raw_xy(x.round()?, y.round()?)))
}

fn positive(value: ExactDyadic) -> ExactDyadic {
    if value.sign() == ExactSign::Negative {
        value.neg()
    } else {
        value
    }
}

/// Return positive gcd and the coefficient for `a` in a Bézout identity.
/// A nearest quotient still decreases the remainder's absolute magnitude.
fn bezout(mut a: ExactDyadic, mut b: ExactDyadic) -> Result<(ExactDyadic, ExactDyadic)> {
    let mut a_factor = ExactDyadic::one();
    let mut b_factor = ExactDyadic::zero();
    while !b.is_zero() {
        let q = a.nearest_integer_quotient_ties_to_zero(&b)?;
        let remainder = a.try_subtract(b.try_product(&q)?)?;
        let coefficient = a_factor.try_subtract(b_factor.try_product(&q)?)?;
        (a, b) = (b, remainder);
        (a_factor, b_factor) = (b_factor, coefficient);
    }
    Ok(if a.sign() == ExactSign::Negative {
        (a.neg(), a_factor.neg())
    } else {
        (a, a_factor)
    })
}
