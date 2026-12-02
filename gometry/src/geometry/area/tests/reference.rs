#[cfg(test)]
#[expect(
    clippy::arithmetic_side_effects,
    reason = "This test oracle preserves adjacent closed-ring indexing for the original-coordinate exact fallback"
)]
pub(super) fn reference_exact_ring_area_sign_columns(
    xs: &[f64],
    ys: &[f64],
    pairs: usize,
) -> AreaSign {
    reference_cycle_sign(pairs, |index| {
        (
            XY::new(xs[index], ys[index]),
            XY::new(xs[index + 1], ys[index + 1]),
        )
    })
}

#[cfg(test)]
pub(super) fn reference_cycle_sign(
    edge_count: usize,
    mut edge_at: impl FnMut(usize) -> (XY, XY),
) -> AreaSign {
    if edge_count == 0 {
        return AreaSign::Zero;
    }
    if let Some(sign) = reference_rounded_translated_cycle_sign(edge_count, &mut edge_at) {
        return sign;
    }
    let mut sum = ExactSum::zero();
    for index in 0..edge_count {
        let (a, b) = edge_at(index);
        sum.add_product(a.x, b.y);
        sum.subtract_product(b.x, a.y);
    }
    area_sign_from_ordering(sum.ordering())
}

#[cfg(test)]
#[expect(
    clippy::arithmetic_side_effects,
    reason = "The test oracle reproduces the former translated shoelace filter evaluation"
)]
pub(super) fn reference_rounded_translated_cycle_sign(
    edge_count: usize,
    mut edge_at: impl FnMut(usize) -> (XY, XY),
) -> Option<AreaSign> {
    if edge_count > 1 << 26 {
        return None;
    }
    let (origin, _) = edge_at(0);
    if !origin.x.is_finite() || !origin.y.is_finite() {
        return None;
    }
    let mut previous = XY::new(0.0, 0.0);
    let mut maximum_x_residual = 0.0_f64;
    let mut maximum_y_residual = 0.0_f64;
    let mut maximum_product = 0.0_f64;
    let mut sum = 0.0_f64;
    for index in 0..edge_count {
        let (_, destination) = edge_at(index);
        let next = if index + 1 == edge_count {
            XY::new(0.0, 0.0)
        } else {
            XY::new(destination.x - origin.x, destination.y - origin.y)
        };
        maximum_x_residual = maximum_x_residual.max(next.x.abs());
        maximum_y_residual = maximum_y_residual.max(next.y.abs());
        let left = previous.x * next.y;
        let right = next.x * previous.y;
        maximum_product = maximum_product.max(left.abs()).max(right.abs());
        let difference = left - right;
        sum += difference;
        previous = next;
    }
    if !sum.is_finite() {
        return None;
    }
    let error_x = rounded_residual_error_bound(maximum_x_residual);
    let error_y = rounded_residual_error_bound(maximum_y_residual);
    let translation_term = outward_add(
        outward_add(
            outward_mul(error_x, maximum_y_residual),
            outward_mul(error_y, maximum_x_residual),
        ),
        outward_mul(error_x, error_y),
    );
    let translation_error = outward_mul(2.0 * edge_count as f64, translation_term);
    let edge_count_squared = (edge_count as f64) * (edge_count as f64);
    let arithmetic_error = outward_add(
        outward_mul(8.0 * f64::EPSILON * edge_count_squared, maximum_product),
        outward_mul(8.0 * f64::MIN_POSITIVE, edge_count_squared),
    );
    let bound = outward_add(arithmetic_error, translation_error);
    if !bound.is_finite() {
        return None;
    }
    if sum > bound {
        Some(AreaSign::Positive)
    } else if sum < -bound {
        Some(AreaSign::Negative)
    } else {
        None
    }
}

#[cfg(test)]
/// A conservative absolute error bound for a finite rounded subtraction.
pub(super) fn rounded_residual_error_bound(maximum_residual: f64) -> f64 {
    outward_add(
        outward_mul(f64::EPSILON, maximum_residual),
        f64::from_bits(1),
    )
}

#[cfg(test)]
pub(super) fn outward_mul(left: f64, right: f64) -> f64 {
    (left * right).next_up()
}

#[cfg(test)]
pub(super) fn outward_add(left: f64, right: f64) -> f64 {
    (left + right).next_up()
}
