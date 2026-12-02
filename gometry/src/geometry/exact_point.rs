use std::cmp::Ordering;

use crate::error::Result;
use crate::geometry::numerics::product::ExactSign;
use crate::geometry::segments::stored_orientation_sign;
use crate::geometry::tessellation::exact::{ExactDyadic, ExactRational};
use crate::geometry::topology::{ExactChartPoint, within_segment_bounds_with_work};
use crate::work::{Unmetered, Work};

pub(in crate::geometry) fn exact_segments_intersect(
    left_start: &ExactChartPoint,
    left_end: &ExactChartPoint,
    right_start: &ExactChartPoint,
    right_end: &ExactChartPoint,
) -> Result<bool> {
    let mut work = Unmetered;
    exact_segments_intersect_with_work(left_start, left_end, right_start, right_end, &mut work)
}

pub(in crate::geometry) fn exact_segments_intersect_with_work(
    left_start: &ExactChartPoint,
    left_end: &ExactChartPoint,
    right_start: &ExactChartPoint,
    right_end: &ExactChartPoint,
    work: &mut impl Work,
) -> Result<bool> {
    let left_start_orientation =
        exact_orientation_with_work(left_start, left_end, right_start, work)?;
    let left_end_orientation = exact_orientation_with_work(left_start, left_end, right_end, work)?;
    let right_start_orientation =
        exact_orientation_with_work(right_start, right_end, left_start, work)?;
    let right_end_orientation =
        exact_orientation_with_work(right_start, right_end, left_end, work)?;
    if signs_are_opposite(left_start_orientation, left_end_orientation)
        && signs_are_opposite(right_start_orientation, right_end_orientation)
    {
        return Ok(true);
    }
    Ok((left_start_orientation == ExactSign::Zero
        && within_segment_bounds_with_work(right_start, left_start, left_end, work)?)
        || (left_end_orientation == ExactSign::Zero
            && within_segment_bounds_with_work(right_end, left_start, left_end, work)?)
        || (right_start_orientation == ExactSign::Zero
            && within_segment_bounds_with_work(left_start, right_start, right_end, work)?)
        || (right_end_orientation == ExactSign::Zero
            && within_segment_bounds_with_work(left_end, right_start, right_end, work)?))
}

pub(in crate::geometry) fn exact_orientation_with_work(
    start: &ExactChartPoint,
    end: &ExactChartPoint,
    point: &ExactChartPoint,
    work: &mut impl Work,
) -> Result<ExactSign> {
    if let (Some(ax), Some(ay), Some(bx), Some(by), Some(cx), Some(cy)) = (
        start.x.as_exact_f64(),
        start.y.as_exact_f64(),
        end.x.as_exact_f64(),
        end.y.as_exact_f64(),
        point.x.as_exact_f64(),
        point.y.as_exact_f64(),
    ) {
        work.charge_into_error(1)?;
        return Ok(stored_orientation_sign(ax, ay, bx, by, cx, cy));
    }
    // Certified outward-rounded interval filter: settles non-collinear rational
    // triples in binary64 arithmetic without constructing ExactDyadic products.
    let ax = start.x.interval();
    let ay = start.y.interval();
    let bx = end.x.interval();
    let by = end.y.interval();
    let cx = point.x.interval();
    let cy = point.y.interval();
    if ax.is_finite()
        && ay.is_finite()
        && bx.is_finite()
        && by.is_finite()
        && cx.is_finite()
        && cy.is_finite()
    {
        let dx = bx.sub(ax);
        let dy = by.sub(ay);
        let px = cx.sub(ax);
        let py = cy.sub(ay);
        if dx.is_finite() && dy.is_finite() && px.is_finite() && py.is_finite() {
            let lhs = dx.mul(py);
            let rhs = dy.mul(px);
            if lhs.is_finite()
                && rhs.is_finite()
                && let Some(sign) = lhs.sub(rhs).sign()
            {
                work.charge_into_error(1)?;
                return Ok(sign);
            }
        }
    }
    // On an axis-aligned carrier the determinant is one signed product.
    // Compare original rational lanes; rounded hints cannot prove collinearity.
    if start.y.try_eq_with_work(&end.y, work)? {
        return Ok(product_sign(
            end.x.try_cmp_with_work(&start.x, work)?,
            point.y.try_cmp_with_work(&start.y, work)?,
        ));
    }
    if start.x.try_eq_with_work(&end.x, work)? {
        return Ok(product_sign(
            start.y.try_cmp_with_work(&end.y, work)?,
            point.x.try_cmp_with_work(&start.x, work)?,
        ));
    }
    // Exact GCD-free fallback: every ExactRational denominator is strictly
    // positive, so clearing all six denominators preserves the exact sign of
    // `(bx - ax)(cy - ay) - (by - ay)(cx - ax)` without reducing any ratio.
    let dx = unreduced_diff(&end.x, &start.x, work)?;
    let py = unreduced_diff(&point.y, &start.y, work)?;
    let dy = unreduced_diff(&end.y, &start.y, work)?;
    let px = unreduced_diff(&point.x, &start.x, work)?;
    let mut lhs = dx.try_product_with_work(&py, work)?;
    lhs = mul_if_not_one(lhs, end.y.parts().1, work)?;
    lhs = mul_if_not_one(lhs, point.x.parts().1, work)?;
    let mut rhs = dy.try_product_with_work(&px, work)?;
    rhs = mul_if_not_one(rhs, end.x.parts().1, work)?;
    rhs = mul_if_not_one(rhs, point.y.parts().1, work)?;
    Ok(match lhs.cmp_with_work(&rhs, work)? {
        Ordering::Less => ExactSign::Negative,
        Ordering::Equal => ExactSign::Zero,
        Ordering::Greater => ExactSign::Positive,
    })
}

fn unreduced_diff<W: Work>(
    left: &ExactRational,
    right: &ExactRational,
    work: &mut W,
) -> Result<ExactDyadic> {
    let (ln, ld) = left.parts();
    let (rn, rd) = right.parts();
    let a = if rd.is_one() {
        ln.try_clone_with_work(work)?
    } else {
        ln.try_product_with_work(rd, work)?
    };
    let b = if ld.is_one() {
        rn.try_clone_with_work(work)?
    } else {
        rn.try_product_with_work(ld, work)?
    };
    a.try_subtract_with_work(b, work)
}

fn mul_if_not_one<W: Work>(
    value: ExactDyadic,
    factor: &ExactDyadic,
    work: &mut W,
) -> Result<ExactDyadic> {
    if factor.is_one() {
        Ok(value)
    } else {
        value.try_product_with_work(factor, work)
    }
}

const fn product_sign(a: std::cmp::Ordering, b: std::cmp::Ordering) -> ExactSign {
    use std::cmp::Ordering::{Equal, Greater, Less};
    match (a, b) {
        (Equal, _) | (_, Equal) => ExactSign::Zero,
        (Less, Less) | (Greater, Greater) => ExactSign::Positive,
        (Less, Greater) | (Greater, Less) => ExactSign::Negative,
    }
}

const fn signs_are_opposite(left: ExactSign, right: ExactSign) -> bool {
    matches!(
        (left, right),
        (ExactSign::Positive, ExactSign::Negative) | (ExactSign::Negative, ExactSign::Positive)
    )
}
