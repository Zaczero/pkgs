use super::*;

/// Ring vertex-pair counts below this use the scalar fold — LLVM auto-vectorizes
/// it to packed `mulpd`/`addpd` (asm-verified) with no per-ring horizontal
/// reduce; longer rings use the vectorized closed-ring sum.
pub(super) const SHOELACE_SIMD_MIN: usize = crossover::OFFSET_PAIR_MEASURE;

/// Scalar shoelace half-sum for the short-ring path. Unit scales retain the
/// existing operation order; non-unit scales form `x*s - origin*s`.
#[expect(
    clippy::indexing_slicing,
    reason = "pairs counts adjacent entries in equal closed-ring columns, including the terminal vertex"
)]
pub(super) fn shoelace_shifted(
    xs: &[f64],
    ys: &[f64],
    pairs: usize,
    ox: f64,
    oy: f64,
    sx: f64,
    sy: f64,
) -> f64 {
    let identity = sx.to_bits() == 1.0_f64.to_bits() && sy.to_bits() == 1.0_f64.to_bits();
    xs[..pairs]
        .iter()
        .zip(&xs[1..=pairs])
        .zip(ys[..pairs].iter().zip(&ys[1..=pairs]))
        .fold(0.0_f64, |area, ((&x0, &x1), (&y0, &y1))| {
            let (sx0, sy0) = if identity {
                (x0 - ox, y0 - oy)
            } else {
                (scaled_residual(x0, ox, sx), scaled_residual(y0, oy, sy))
            };
            let (sx1, sy1) = if identity {
                (x1 - ox, y1 - oy)
            } else {
                (scaled_residual(x1, ox, sx), scaled_residual(y1, oy, sy))
            };
            area.algebraic_add(sx0.algebraic_mul(sy1).algebraic_sub(sx1.algebraic_mul(sy0)))
        })
        / 2.0
}

/// Signed area in the common polygon frame, with its arithmetic roundoff scale.
pub(super) fn shoelace_shifted_with_roundoff(
    xs: &[f64],
    ys: &[f64],
    pairs: usize,
    ox: f64,
    oy: f64,
    sx: f64,
    sy: f64,
) -> (f64, f64) {
    if pairs < SHOELACE_SIMD_MIN {
        return (
            shoelace_shifted(xs, ys, pairs, ox, oy, sx, sy),
            shoelace_shifted_roundoff(xs, ys, pairs, ox, oy, sx, sy),
        );
    }
    dense_ring(xs, ys, sx, sy)
}

/// The two shoelace products at a vertex share its abscissa. Regrouping
/// them gives `(x[i] - x[0]) * (y[i+1] - y[i-1])`; the anchor vertex has
/// zero weight. On a densely sampled curve it is the *local* change in y,
/// not the entire y extent, that sets the product's roundoff scale.
#[expect(
    clippy::indexing_slicing,
    reason = "closed equal-length columns include the repeated anchor and at least three vertices"
)]
fn dense_ring(xs: &[f64], ys: &[f64], sx: f64, sy: f64) -> (f64, f64) {
    // Bound the depth of each lane without serially folding all blocks.
    const BLOCK: usize = 256;

    #[expect(
        clippy::arithmetic_side_effects,
        reason = "SIMD arithmetic uses normalized binary64 ordinates; an unresolved sum is recomputed exactly"
    )]
    fn sum(xs: &[f64], before: &[f64], after: &[f64], ox: f64, sx: f64, sy: f64) -> (f64, f64) {
        if xs.len() > BLOCK {
            let mid = (xs.len() / 2).next_multiple_of(REDUCE_LANES);
            let (xl, xr) = xs.split_at(mid);
            let (bl, br) = before.split_at(mid);
            let (al, ar) = after.split_at(mid);
            let (left, abs_left) = sum(xl, bl, al, ox, sx, sy);
            let (right, abs_right) = sum(xr, br, ar, ox, sx, sy);
            return (left + right, abs_left + abs_right);
        }
        let ((xs, xt), (prev, pt), (next, nt)) = (
            xs.as_chunks::<REDUCE_LANES>(),
            before.as_chunks::<REDUCE_LANES>(),
            after.as_chunks::<REDUCE_LANES>(),
        );
        let ox = ReduceSimd::splat(ox);
        let sx = ReduceSimd::splat(sx);
        let sy = ReduceSimd::splat(sy);
        let term = |x: ReduceSimd, p: ReduceSimd, n: ReduceSimd| (x * sx - ox) * (n * sy - p * sy);
        let mut area = ReduceSimd::splat(0.0);
        let mut magnitude = ReduceSimd::splat(0.0);
        for ((x, p), n) in xs.iter().zip(prev).zip(next) {
            let t = term(
                ReduceSimd::from_array(*x),
                ReduceSimd::from_array(*p),
                ReduceSimd::from_array(*n),
            );
            area += t;
            magnitude += t.abs();
        }
        if !xt.is_empty() {
            let t = term(
                ReduceSimd::load_or_default(xt),
                ReduceSimd::load_or_default(pt),
                ReduceSimd::load_or_default(nt),
            );
            area += t;
            magnitude += t.abs();
        }
        (area.reduce_sum(), magnitude.reduce_sum())
    }

    let last = xs.len().wrapping_sub(1);
    let (twice, scale) = sum(
        &xs[1..last],
        &ys[..last.wrapping_sub(1)],
        &ys[2..],
        xs[0] * sx,
        sx,
        sy,
    );
    // Two differences, a product, at most BLOCK / REDUCE_LANES additions
    // per lane, horizontal reduction and the pairwise block tree. Power-of-
    // two scaling is exact in normal range. The second term accounts for
    // underflow in this bounded frame (scaled ordinate magnitudes are below four).
    let depth = BLOCK / REDUCE_LANES + REDUCE_LANES + 4 + last.ilog2() as usize;
    let error = scale * (EPSILON * depth as f64) + f64::MIN_POSITIVE * last as f64;
    (twice * 0.5, error)
}

/// Absolute roundoff bound for the scalar shoelace fold on one ring. The
/// decisive scale is the sum of the two products *before* each subtraction: a
/// finite nonzero cross term can already have lost its answer to product
/// cancellation, so bounding only the result misses the `2^-27` rotated
/// triangle.
pub(super) fn shoelace_shifted_roundoff(
    xs: &[f64],
    ys: &[f64],
    pairs: usize,
    ox: f64,
    oy: f64,
    sx: f64,
    sy: f64,
) -> f64 {
    let identity = sx.to_bits() == 1.0_f64.to_bits() && sy.to_bits() == 1.0_f64.to_bits();
    let mut product_scale = 0.0_f64;
    for (&[x0, x1], &[y0, y1]) in xs
        .array_windows::<2>()
        .zip(ys.array_windows::<2>())
        .take(pairs)
    {
        let (x0, y0) = if identity {
            (x0 - ox, y0 - oy)
        } else {
            (scaled_residual(x0, ox, sx), scaled_residual(y0, oy, sy))
        };
        let (x1, y1) = if identity {
            (x1 - ox, y1 - oy)
        } else {
            (scaled_residual(x1, ox, sx), scaled_residual(y1, oy, sy))
        };
        product_scale += x0.abs() * y1.abs() + x1.abs() * y0.abs();
    }
    // Each edge has two rounded products, one rounded subtraction, and one
    // contribution to the fold.  This conservative IEEE-754 roundoff bound
    // is a property of the performed arithmetic, not a geometry-size knob.
    let operations = pairs.saturating_mul(4).saturating_add(1) as f64;
    product_scale * EPSILON * operations
}

pub(super) fn open_cycle_sum_columns(xs: &[f64], ys: &[f64]) -> ExactSum {
    let mut sum = ExactSum::zero();
    let count = xs.len();
    if count < 2 {
        return sum;
    }
    for (&[x0, x1], &[y0, y1]) in xs.array_windows::<2>().zip(ys.array_windows::<2>()) {
        sum.add_cross(x0, y0, x1, y1);
    }
    let (first_x, first_y) = xs
        .first()
        .zip(ys.first())
        .map(|(&x, &y)| (x, y))
        .expect("a cycle with at least two coordinates has a first coordinate");
    let (last_x, last_y) = xs
        .last()
        .zip(ys.last())
        .map(|(&x, &y)| (x, y))
        .expect("a cycle with at least two coordinates has a last coordinate");
    sum.add_cross(last_x, last_y, first_x, first_y);
    sum
}

pub(super) fn open_cycle_sum<C: Coordinates + ?Sized>(points: &C) -> ExactSum {
    if let Some((xs, ys)) = points.xy_columns() {
        return open_cycle_sum_columns(xs, ys);
    }
    let mut coords = points.iter_coords();
    let Some(first) = coords.next() else {
        return ExactSum::zero();
    };
    let Some(second) = coords.next() else {
        return ExactSum::zero();
    };
    let mut sum = ExactSum::zero();
    sum.add_cross(first.x, first.y, second.x, second.y);
    let mut prev = second;
    for next in coords {
        sum.add_cross(prev.x, prev.y, next.x, next.y);
        prev = next;
    }
    sum.add_cross(prev.x, prev.y, first.x, first.y);
    sum
}

pub(super) fn unsigned_area(sum: &ExactSum) -> AreaMeasure {
    AreaMeasure(sum.round_to_area().abs())
}
