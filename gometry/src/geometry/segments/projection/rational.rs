//! Exact Cartesian projection coordinates, with clamping owned by the segment path.
//!
//! Derived construction and original-span location share this arithmetic. These
//! fractions describe geometric coordinates, independently of field provenance.

use crate::error::Result;
use crate::geometry::ExactRational;

/// Project an exact point onto a finite Cartesian segment, returning `[0,1]`.
///
/// A constant segment returns zero. Coordinates and the dot-product ratio remain
/// exact; this establishes no inverse parameter on another source curve.
pub(in crate::geometry) fn project_rational_segment(
    segment: &[[ExactRational; 2]; 2],
    point: &[ExactRational; 2],
) -> Result<ExactRational> {
    let projection = ProjectionTerms::new(segment, point)?;
    if projection
        .numerator
        .try_cmp(&ExactRational::zero())?
        .is_le()
    {
        return Ok(ExactRational::zero());
    }
    let denominator = projection.denominator()?;
    if projection.numerator.try_cmp(&denominator)?.is_ge() {
        return Ok(ExactRational::one());
    }
    projection.numerator.try_quotient(&denominator)
}

/// Unclamped coordinate on the segment's complete supporting line.
///
/// A constant segment retains coordinate zero. This exposes the same geometric
/// projection law before segment clipping, not an inverse on another curve.
pub(in crate::geometry) fn project_rational_line(
    segment: &[[ExactRational; 2]; 2],
    point: &[ExactRational; 2],
) -> Result<ExactRational> {
    let projection = ProjectionTerms::new(segment, point)?;
    let denominator = projection.denominator()?;
    if denominator.is_zero() {
        return Ok(ExactRational::zero());
    }
    projection.numerator.try_quotient(&denominator)
}

/// Shared exact dot product with the direction needed only by nonzero projections.
struct ProjectionTerms {
    numerator: ExactRational,
    direction: [ExactRational; 2],
}

impl ProjectionTerms {
    fn new([a, b]: &[[ExactRational; 2]; 2], point: &[ExactRational; 2]) -> Result<Self> {
        let [ax, ay] = a;
        let [bx, by] = b;
        let [px, py] = point;
        let dx = bx.try_subtract(ax)?;
        let dy = by.try_subtract(ay)?;
        let px = px.try_subtract(ax)?;
        let py = py.try_subtract(ay)?;
        let numerator = px.try_product(&dx)?.try_add(&py.try_product(&dy)?)?;
        Ok(Self {
            numerator,
            direction: [dx, dy],
        })
    }

    fn denominator(&self) -> Result<ExactRational> {
        let [dx, dy] = &self.direction;
        dx.try_product(dx)?.try_add(&dy.try_product(dy)?)
    }
}
