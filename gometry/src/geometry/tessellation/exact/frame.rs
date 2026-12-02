//! Exact and certified rectangular frame construction.

use super::{ExactDyadic, ExactPoint, ExactRational, round_ratio};
use crate::error::Result;
use crate::geometry::GeometryErrorKind;

/// The exact points attaining the minimum and maximum x, then y.
fn extreme_points<'a>(
    points: impl IntoIterator<Item = &'a ExactPoint>,
) -> Result<[&'a ExactPoint; 4]> {
    let mut points = points.into_iter();
    let first = points
        .next()
        .ok_or_else(|| GeometryErrorKind::voronoi("empty exact frame input"))?;
    let mut extremes = [first; 4];
    for point in points {
        if point.compare_x(extremes[0])?.is_lt() {
            extremes[0] = point;
        }
        if point.compare_x(extremes[1])?.is_gt() {
            extremes[1] = point;
        }
        if point.compare_y(extremes[2])?.is_lt() {
            extremes[2] = point;
        }
        if point.compare_y(extremes[3])?.is_gt() {
            extremes[3] = point;
        }
    }
    Ok(extremes)
}

/// The point at x = `x.0 / x.1` and y = `y.0 / y.1`.
fn corner(x: (&ExactDyadic, &ExactDyadic), y: (&ExactDyadic, &ExactDyadic)) -> Result<ExactPoint> {
    Ok(ExactPoint::homogeneous(
        x.0.try_product(y.1)?,
        y.0.try_product(x.1)?,
        x.1.try_product(y.1)?,
    ))
}

/// Tight axis-aligned bounds of exact points: no pad, no enclosing super-frame.
pub(in crate::geometry::tessellation) fn axis_aligned_bounds<'a>(
    points: impl IntoIterator<Item = &'a ExactPoint>,
) -> Result<[ExactPoint; 4]> {
    let [min_x, max_x, min_y, max_y] = extreme_points(points)?;
    if min_x.compare_x(max_x)?.is_eq() || min_y.compare_y(max_y)?.is_eq() {
        return Err(GeometryErrorKind::voronoi(
            "exact frame input has zero span",
        ));
    }
    let (min_x, max_x, min_y, max_y) = (
        min_x.coords()?,
        max_x.coords()?,
        min_y.coords()?,
        max_y.coords()?,
    );
    Ok([
        corner((&min_x.x, &min_x.w), (&min_y.y, &min_y.w))?,
        corner((&max_x.x, &max_x.w), (&min_y.y, &min_y.w))?,
        corner((&max_x.x, &max_x.w), (&max_y.y, &max_y.w))?,
        corner((&min_x.x, &min_x.w), (&max_y.y, &max_y.w))?,
    ])
}

pub(in crate::geometry::tessellation) fn rectangular_boundary_for_exact<'a>(
    points: impl IntoIterator<Item = &'a ExactPoint>,
) -> Result<[ExactPoint; 4]> {
    let mut points = points.into_iter();
    let first = points
        .next()
        .ok_or_else(|| GeometryErrorKind::voronoi("empty Voronoi site set"))?;
    let x_axis = ExactDyadic::one();
    let y_axis = ExactDyadic::zero();
    let mut min_x = first.projected_coordinate(&x_axis, &y_axis)?;
    let mut max_x = min_x.clone();
    let mut min_y = first.projected_coordinate(&y_axis, &x_axis)?;
    let mut max_y = min_y.clone();
    for point in points {
        let x = point.projected_coordinate(&x_axis, &y_axis)?;
        if x.try_cmp(&min_x)?.is_lt() {
            min_x = x.clone();
        }
        if x.try_cmp(&max_x)?.is_gt() {
            max_x = x;
        }
        let y = point.projected_coordinate(&y_axis, &x_axis)?;
        if y.try_cmp(&min_y)?.is_lt() {
            min_y = y.clone();
        }
        if y.try_cmp(&max_y)?.is_gt() {
            max_y = y;
        }
    }
    let span_x = max_x.try_subtract(&min_x)?;
    let span_y = max_y.try_subtract(&min_y)?;
    let span = if span_x.try_cmp(&span_y)?.is_gt() {
        span_x
    } else {
        span_y
    };
    if span.numerator.is_zero() {
        return Err(GeometryErrorKind::voronoi(
            "exact frame input has zero span",
        ));
    }
    let half = span.try_product(&ExactRational::from_f64(0.5))?;
    min_x = min_x.try_subtract(&half)?;
    max_x = max_x.try_add(&half)?;
    min_y = min_y.try_subtract(&half)?;
    max_y = max_y.try_add(&half)?;

    let outward = |value: &ExactRational, lower: bool| -> Result<ExactRational> {
        let rounded = round_ratio(&value.numerator, &value.denominator)?;
        let order = ExactRational::from_f64(rounded).try_cmp(value)?;
        let rounded = if lower && order.is_gt() {
            rounded.next_down()
        } else if !lower && order.is_lt() {
            rounded.next_up()
        } else {
            rounded
        };
        if !rounded.is_finite() {
            return Err(GeometryErrorKind::voronoi(
                "padded Voronoi frame overflows binary64",
            ));
        }
        Ok(ExactRational::from_f64(rounded))
    };
    min_x = outward(&min_x, true)?;
    max_x = outward(&max_x, false)?;
    min_y = outward(&min_y, true)?;
    max_y = outward(&max_y, false)?;
    Ok([
        ExactPoint::from_rationals(&min_x, &min_y)?,
        ExactPoint::from_rationals(&max_x, &min_y)?,
        ExactPoint::from_rationals(&max_x, &max_y)?,
        ExactPoint::from_rationals(&min_x, &max_y)?,
    ])
}
