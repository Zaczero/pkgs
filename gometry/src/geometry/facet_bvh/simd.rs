//! Certify endpoint projections in parallel. Interior and uncertain lanes
//! use the same source determinant as a scalar segment or facet tail.

use std::simd::cmp::SimdPartialOrd as _;
use std::simd::num::SimdFloat as _;
use std::simd::{Select as _, Simd};

use crate::error::Result;
use crate::geometry::facet_bvh::FACET_SEGMENTS;
use crate::geometry::{Segment, XY, point_segment_distance_squared};

type FacetSimd = Simd<f64, FACET_SEGMENTS>;

/// Minimum squared distance over a full facet in squared-safe coordinates.
/// Compute both endpoint residuals directly: `(p - a) - (b - a)` can lose
/// the distance to `b` and changes rounding when traversed in reverse.
#[expect(
    clippy::indexing_slicing,
    reason = "Full facets supply nine vertices; lane bits select only their eight segments"
)]
#[expect(
    clippy::arithmetic_side_effects,
    reason = "Squared-safe IEEE SIMD operations on a full fixed-size facet"
)]
pub(crate) fn simd_point_facet_distance_squared(
    xs: &[f64],
    ys: &[f64],
    px: f64,
    py: f64,
) -> Result<f64> {
    let x0 = FacetSimd::from_slice(&xs[..FACET_SEGMENTS]);
    let y0 = FacetSimd::from_slice(&ys[..FACET_SEGMENTS]);
    let x1 = FacetSimd::from_slice(&xs[1..=FACET_SEGMENTS]);
    let y1 = FacetSimd::from_slice(&ys[1..=FACET_SEGMENTS]);
    let dx = x1 - x0;
    let dy = y1 - y0;
    let ax = FacetSimd::splat(px) - x0;
    let ay = FacetSimd::splat(py) - y0;
    let bx = FacetSimd::splat(px) - x1;
    let by = FacetSimd::splat(py) - y1;
    // As in the scalar source-pair filter, each dot term has two rounded
    // differences and a product. Eight unit roundoffs on the sum of absolute
    // terms also cover the addition and rounding the bound. A normal floor
    // dominates absolute product/sum underflow (subnormal differences are exact).
    let before = |x: FacetSimd, y: FacetSimd| {
        let u = dx * x;
        let v = dy * y;
        let error = ((u.abs() + v.abs()) * FacetSimd::splat(4.0 * f64::EPSILON))
            .simd_max(FacetSimd::splat(f64::MIN_POSITIVE));
        (u + v).simd_lt(-error)
    };
    let start = before(ax, ay);
    let end = before(-bx, -by);
    let x = start.select(ax, bx);
    let y = start.select(ay, by);
    let mut best = (start | end)
        .select(x * x + y * y, FacetSimd::splat(f64::INFINITY))
        .reduce_min();
    let mut pending = (!(start | end)).to_bitmask();
    while pending != 0 {
        let i = pending.trailing_zeros() as usize;
        pending &= pending - 1;
        let segment = Segment {
            start: XY::new(xs[i], ys[i]),
            end: XY::new(xs[i + 1], ys[i + 1]),
        };
        best = best.min(point_segment_distance_squared(XY::new(px, py), segment)?);
    }
    Ok(best)
}
