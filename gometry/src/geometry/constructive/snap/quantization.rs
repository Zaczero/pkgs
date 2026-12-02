//! Coordinate-lattice quantization shared by scalar, packed and SIMD cleanup.

use std::simd::cmp::{SimdPartialEq as _, SimdPartialOrd as _};
use std::simd::num::SimdFloat as _;
use std::simd::{Mask, Select as _, StdFloat as _};

use preimage::PlanarGrid;

use crate::error::{ErrorKind, Result};
use crate::geometry::numerics::product::two_sum;
use crate::geometry::tessellation::exact::round_ratio_with_work;
use crate::geometry::{
    ExactDyadic, GeometryErrorKind, Point, REDUCE_LANES, REDUCE_SIMD_MIN, ReduceSimd,
    same_topological_coordinate, try_simd_map_f64,
};
use crate::work::{Unmetered, Work};

/// Snap both stored axes; preserve fields and the spelling of an unchanged site.
#[cfg(test)]
pub(crate) fn snap_point_to_grid(
    point: Point,
    size: (f64, f64),
    origin: (f64, f64),
) -> Result<Point> {
    snap_point_to_grid_with_work(point, size, origin, &mut Unmetered)
}

/// Snap stored axes, charging exact fallback before its arithmetic.
pub(in crate::geometry) fn snap_point_to_grid_with_work(
    point: Point,
    size: (f64, f64),
    origin: (f64, f64),
    work: &mut impl Work,
) -> Result<Point> {
    PlanarGrid::new(size, origin).snap_point_with_work(point, work)
}

impl PlanarGrid {
    /// Quantize the stored X/Y while preserving Z/M and unchanged spellings.
    pub(crate) fn snap_point(self, point: Point) -> Result<Point> {
        self.snap_point_with_work(point, &mut Unmetered)
    }

    fn snap_point_with_work(self, point: Point, work: &mut impl Work) -> Result<Point> {
        Ok(point.with_xy_raw(
            self.axis(0).snap_with_work(point.x, work)?,
            self.axis(1).snap_with_work(point.y, work)?,
        ))
    }

    /// Snap both stored XY columns using the same nearest-slot rule as points.
    pub(in crate::geometry::constructive) fn snap_columns(
        self,
        xs: &[f64],
        ys: &[f64],
    ) -> Result<[Box<[f64]>; 2]> {
        Ok([self.axis(0).snap_column(xs)?, self.axis(1).snap_column(ys)?])
    }
}

/// Held finite origin and strictly positive finite spacing.
#[derive(Clone, Copy)]
struct AffineSnapAxis {
    origin: f64,
    size: f64,
}

// The rounded subtraction and division each contribute at most one binary64
// unit roundoff for normal results. A subnormal difference of stored doubles
// is exact; a subnormal quotient adds less than one minimum subnormal. The
// margin below dominates both errors, including computing the margin itself.
// For |q| < 2^51 the proposed integer is exactly representable. Subtraction
// from that nearest integer is exact (Sterbenz, or the integer is zero).
const FILTER_MAX_QUOTIENT: f64 = 2_251_799_813_685_248.0;
const FILTER_MARGIN: f64 = f64::EPSILON * 8.0;

impl AffineSnapAxis {
    const fn new(origin: f64, size: f64) -> Self {
        Self { origin, size }
    }

    fn snap(self, value: f64) -> Result<f64> {
        self.snap_with_work(value, &mut Unmetered)
    }

    fn snap_with_work(self, value: f64, work: &mut impl Work) -> Result<f64> {
        work.charge_into_error(1)?;
        let q = (value - self.origin) / self.size;
        let k = q.round();
        let snapped = if q.abs() < FILTER_MAX_QUOTIENT
            && (q - k).abs() < 0.5 - FILTER_MARGIN * (q.abs() + 1.0)
        {
            if self.origin == 0.0 {
                k * self.size
            } else {
                k.mul_add(self.size, self.origin)
            }
        } else {
            return self.snap_exact_with_work(value, work);
        };
        publish(value, snapped)
    }

    /// Resolve a rounded half-wall of an admitted shifted binary grid. The
    /// subtraction residual gives the exact side of the wall without division
    /// or product residuals: positive power-of-two rescaling preserves its sign.
    fn snap_binary_ambiguous(self, value: f64) -> Result<f64> {
        let (delta, residual) = two_sum(value, -self.origin);
        let q = delta / self.size;
        if q.abs() >= INTEGER_QUOTIENT || !residual.is_finite() {
            return self.snap_exact(value);
        }
        let nearest = q.round();
        debug_assert!(crate::geometry::same_topological_coordinate(
            (q - nearest).abs(),
            0.5
        ));
        let slot = if residual < 0.0 {
            q.floor()
        } else if residual > 0.0 {
            q.ceil()
        } else {
            nearest
        };
        // The same bounded exact product as in the binary column loop.
        publish(value, slot * self.size + self.origin)
    }

    fn snap_exact(self, value: f64) -> Result<f64> {
        self.snap_exact_with_work(value, &mut Unmetered)
    }

    fn snap_exact_with_work(self, value: f64, work: &mut impl Work) -> Result<f64> {
        let origin = ExactDyadic::from_f64(self.origin);
        let size = ExactDyadic::from_f64(self.size);
        let delta = ExactDyadic::from_f64(value).try_subtract_with_work(origin, work)?;
        let k = delta.nearest_integer_quotient_ties_away_with_work(&size, work)?;
        publish(value, self.publish_slot_with_work(&k, work)?)
    }

    /// Publish the exact affine position of one mathematical slot, once.
    fn publish_slot_with_work(self, slot: &ExactDyadic, work: &mut impl Work) -> Result<f64> {
        let origin = ExactDyadic::from_f64(self.origin);
        let size = ExactDyadic::from_f64(self.size);
        let position = origin.try_add_with_work(slot.try_product_with_work(&size, work)?, work)?;
        match round_ratio_with_work(&position, &ExactDyadic::one(), work) {
            Err(error)
                if matches!(
                    error.kind(),
                    ErrorKind::Geometry(GeometryErrorKind::ExactCoordinateOutOfRange)
                ) =>
            {
                Err(GeometryErrorKind::UnrepresentableGridCoordinate.into())
            },
            result => result,
        }
    }
}

fn publish(value: f64, snapped: f64) -> Result<f64> {
    if !snapped.is_finite() {
        return Err(GeometryErrorKind::UnrepresentableGridCoordinate.into());
    }
    Ok(if same_topological_coordinate(value, snapped) {
        value
    } else if snapped == 0.0 {
        0.0
    } else {
        snapped
    })
}

/// Largest supported binary spacing for the proof below. Its product with
/// `2^52` is finite; any larger quotient is already an integer when origin is zero.
const MAX_BINARY_STEP: f64 = f64::from_bits(1993_u64 << 52); // 2^970
const INTEGER_QUOTIENT: f64 = 4_503_599_627_370_496.0; // 2^52

/// Admit powers of two whose reciprocal is also normal and exact. With this
/// spacing, rescaling preserves the rounded subtraction near each grid wall.
fn binary_reciprocal(size: f64) -> Option<f64> {
    ((f64::MIN_POSITIVE..=MAX_BINARY_STEP).contains(&size)
        && size.to_bits().trailing_zeros() >= f64::MANTISSA_DIGITS - 1)
        .then(|| size.recip())
}

/// On a zero-origin binary grid, normal quotients below 2^52 are obtained
/// exactly. Underflow cannot approach a half, and at or above 2^52 the stored
/// input itself is a grid site. Below that threshold the rounded product is
/// finite and exact, including zero. No uncertain lanes remain.
#[expect(
    clippy::arithmetic_side_effects,
    reason = "the SIMD operators are binary64; the quotient threshold guards the exact product"
)]
fn snap_zero_binary(column: &[f64], out: &mut [f64], size: f64, reciprocal: f64) {
    let step = ReduceSimd::splat(size);
    let inverse = ReduceSimd::splat(reciprocal);
    let bound = ReduceSimd::splat(INTEGER_QUOTIENT);
    let zero = ReduceSimd::splat(0.0);
    let result: std::result::Result<(), std::convert::Infallible> = try_simd_map_f64(
        column,
        out,
        |value| {
            let q = value * reciprocal;
            Ok(if q.abs() >= INTEGER_QUOTIENT || value == 0.0 {
                value
            } else {
                q.round() * size + 0.0
            })
        },
        |value| {
            let q = value * inverse;
            let unchanged = q.abs().simd_ge(bound) | value.simd_eq(zero);
            Ok(unchanged.select(value, q.round() * step + zero))
        },
    );
    let Ok(()) = result;
}

/// Keep rare exact work out of the proof and publication loop. Certified lanes
/// still share scalar overflow and zero handling if the chunk is mixed.
fn finish_mixed_chunk<const BINARY: bool>(
    axis: AffineSnapAxis,
    value: ReduceSimd,
    snapped: ReduceSimd,
    certified: Mask<i64, REDUCE_LANES>,
) -> Result<ReduceSimd> {
    let mut output = snapped.to_array();
    for ((result, x), certified) in output
        .iter_mut()
        .zip(value.to_array())
        .zip(certified.to_array())
    {
        *result = if certified {
            publish(x, *result)?
        } else if BINARY {
            axis.snap_binary_ambiguous(x)?
        } else {
            axis.snap_exact(x)?
        };
    }
    Ok(ReduceSimd::from_array(output))
}

// Expand the same loop in each publication target. In particular the FMA
// expression must be compiled inside the function with that target feature;
// passing it as an ordinary generic callback can lose the feature boundary.
macro_rules! certified_column {
    ($column:expr, $out:expr, $axis:expr, $step:expr, $offset:expr,
     $quotient:expr, $certified:expr, $binary:expr, |$slot:ident| $publish:expr) => {{
        let (chunks, tail) = $column.as_chunks::<REDUCE_LANES>();
        let (outputs, out_tail) = $out.as_chunks_mut::<REDUCE_LANES>();
        let zero = ReduceSimd::splat(0.0);
        let infinity = ReduceSimd::splat(f64::INFINITY);
        for (input, output) in chunks.iter().zip(outputs) {
            let x = ReduceSimd::from_array(*input);
            let q = ($quotient)(x, $step, $offset);
            let k = q.round();
            let certified: Mask<i64, REDUCE_LANES> = ($certified)(q, k);
            let $slot = k;
            let snapped: ReduceSimd = $publish;
            let result = if (certified & snapped.abs().simd_lt(infinity)).all() {
                snapped.simd_eq(x).select(x, snapped + zero)
            } else {
                finish_mixed_chunk::<{ $binary }>($axis, x, snapped, certified)?
            };
            *output = result.to_array();
        }
        for (&value, output) in tail.iter().zip(out_tail) {
            *output = $axis.snap(value)?;
        }
        Ok(())
    }};
}

/// All half-walls below 2^52 are representable. One correctly rounded
/// quotient cannot cross a wall without landing on it. A shifted binary
/// spacing has the same property: power-of-two rescaling commutes with
/// rounding the subtraction near a wall (a subnormal difference is exact).
#[expect(
    clippy::arithmetic_side_effects,
    reason = "the SIMD subtraction is binary64, and the mask rejects uncertain quotients"
)]
fn half_wall_certificate(q: ReduceSimd, k: ReduceSimd) -> Mask<i64, REDUCE_LANES> {
    q.abs().simd_lt(ReduceSimd::splat(INTEGER_QUOTIENT))
        & (q - k).abs().simd_ne(ReduceSimd::splat(0.5))
}

#[expect(
    clippy::arithmetic_side_effects,
    reason = "the SIMD expression is the binary64 error-margin filter, not integer arithmetic"
)]
fn general_certificate(q: ReduceSimd, k: ReduceSimd) -> Mask<i64, REDUCE_LANES> {
    let mag = q.abs();
    mag.simd_lt(ReduceSimd::splat(FILTER_MAX_QUOTIENT))
        & (q - k).abs().simd_lt(
            ReduceSimd::splat(0.5)
                - ReduceSimd::splat(FILTER_MARGIN) * (mag + ReduceSimd::splat(1.0)),
        )
}

/// Zero, shifted with an exact product, and general shifted publication are
/// distinct compiled loops: neither multiply-only mode has to keep operands
/// live across general fused publication.
#[expect(
    clippy::arithmetic_side_effects,
    reason = "the SIMD operators are binary64 and publication checks nonfinite or inconclusive lanes"
)]
fn snap_portable<const ZERO: bool, const BINARY: bool>(
    column: &[f64],
    out: &mut [f64],
    axis: AffineSnapAxis,
    reciprocal: f64,
) -> Result<()> {
    let step = ReduceSimd::splat(axis.size);
    let offset = ReduceSimd::splat(axis.origin);
    let inverse = ReduceSimd::splat(reciprocal);
    certified_column!(
        column,
        out,
        axis,
        step,
        offset,
        |x: ReduceSimd, step: ReduceSimd, offset: ReduceSimd| {
            if ZERO {
                x / step
            } else if BINARY {
                (x - offset) * inverse
            } else {
                (x - offset) / step
            }
        },
        |q: ReduceSimd, k: ReduceSimd| {
            if ZERO || BINARY {
                half_wall_certificate(q, k)
            } else {
                general_certificate(q, k)
            }
        },
        BINARY,
        |k| {
            if ZERO {
                k * step
            } else if BINARY {
                // A certified integer times the admitted binary spacing is
                // exact and finite. Only the addition can round.
                k * step + offset
            } else {
                k.mul_add(step, offset)
            }
        }
    )
}

#[cfg(target_arch = "x86_64")]
#[target_feature(enable = "avx,fma")]
#[expect(
    clippy::arithmetic_side_effects,
    reason = "the SIMD operators are binary64 and publication checks nonfinite or inconclusive lanes"
)]
fn snap_shifted_fma(column: &[f64], out: &mut [f64], axis: AffineSnapAxis) -> Result<()> {
    let step = ReduceSimd::splat(axis.size);
    let offset = ReduceSimd::splat(axis.origin);
    // Evaluate the fused expression in the target-feature function itself;
    // a closure would be a separate, baseline-target function.
    certified_column!(
        column,
        out,
        axis,
        step,
        offset,
        |x: ReduceSimd, step: ReduceSimd, offset: ReduceSimd| (x - offset) / step,
        general_certificate,
        false,
        |k| k.mul_add(step, offset)
    )
}

impl AffineSnapAxis {
    /// Select the strongest column-wide proof before touching any coordinates.
    /// Uncertain lanes still use the exact scalar authority.
    fn snap_column(self, column: &[f64]) -> Result<Box<[f64]>> {
        let axis = self;
        let Self { origin, size } = axis;
        let mut out = vec![0.0; column.len()];
        if column.len() < REDUCE_SIMD_MIN {
            for (&value, output) in column.iter().zip(&mut out) {
                *output = axis.snap(value)?;
            }
        } else if let Some(reciprocal) = binary_reciprocal(size) {
            if origin == 0.0 {
                snap_zero_binary(column, &mut out, size, reciprocal);
            } else {
                snap_portable::<false, true>(column, &mut out, axis, reciprocal)?;
            }
        } else if origin == 0.0 {
            snap_portable::<true, false>(column, &mut out, axis, 0.0)?;
        } else {
            #[cfg(target_arch = "x86_64")]
            if std::arch::is_x86_feature_detected!("avx")
                && std::arch::is_x86_feature_detected!("fma")
            {
                // SAFETY: detection includes the OS support for AVX register state.
                unsafe {
                    snap_shifted_fma(column, &mut out, axis)?;
                }
                return Ok(out.into_boxed_slice());
            }
            snap_portable::<false, false>(column, &mut out, axis, 0.0)?;
        }
        Ok(out.into_boxed_slice())
    }
}

#[cfg(test)]
fn snap_column_simd(column: &[f64], origin: f64, size: f64) -> Result<Box<[f64]>> {
    AffineSnapAxis::new(origin, size).snap_column(column)
}

pub(in crate::geometry) mod preimage;
#[cfg(test)]
mod tests;
