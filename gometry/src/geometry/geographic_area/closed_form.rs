//! Certified per-edge closed-form authalic area fast path.
//!
//! Along a straight chart edge `(λ₀, θ₀) -> (λ₁, θ₁)` with midpoint `θ̄` and
//! half-delta `δ`, the antiderivative of the finite authalic sine series
//! `d(θ) = Σ (a_k ω_k / 2) sin(ω_k θ)` integrates in closed form without a
//! global Taylor expansion. Each ring tracks a conservative rounding bound and
//! falls back to the exact Taylor/`ExactDyadic` engine whenever cancellation or
//! subnormal scaling prevents certifying < 1e-14 relative accuracy.

use super::{
    Bounded, BoundedSum, ChartPole, ChartStep, GeodeticPole, GeographicAreaDensity,
    GeographicFrame, GeometryErrorKind, Polygon, Result, Ring, canonicalize_zero, ring_summary,
    selected_pole,
};
use crate::geometry::Coordinates as _;

#[inline]
fn one_minus_sinc(u: f64) -> f64 {
    let abs_u = u.abs();
    if abs_u < 0.05 {
        let u2 = u * u;
        u2 * (1.0 / 6.0 - u2 * (1.0 / 120.0 - u2 * (1.0 / 5040.0 - u2 / 362_880.0)))
    } else {
        1.0 - u.sin() / u
    }
}

/// Evaluate `G(θ(t)) - G(θ_ref)` integrated over `t ∈ [0, 1]` using Chebyshev
/// recurrences across the active odd harmonics `ω_k = 2k + 1`.
#[inline]
fn edge_density_average(
    density: &GeographicAreaDensity,
    theta_bar: f64,
    theta_ref: f64,
    half_diff: f64,
    delta: f64,
) -> f64 {
    let count = density.count;
    let half_sum = f64::midpoint(theta_bar, theta_ref);

    let (s_sum_1, c_sum_1) = half_sum.sin_cos();
    let (s_diff_1, c_diff_1) = half_diff.sin_cos();
    let two_c_sum_2 = 2.0 * (2.0 * c_sum_1 * c_sum_1 - 1.0);
    let two_c_diff_2 = 2.0 * (2.0 * c_diff_1 * c_diff_1 - 1.0);

    // Recurrence seeds for ω = 1 and ω = 3: sin(3x) = (2 cos 2x) sin x - (-sin x) = (2 cos 2x + 1) sin x
    let mut s_sum_prev = -s_sum_1;
    let mut s_sum_curr = s_sum_1;
    let mut s_diff_prev = -s_diff_1;
    let mut s_diff_curr = s_diff_1;

    let has_delta = delta != 0.0;
    let (mut c_bar_prev, mut c_bar_curr, two_c_bar_2) = if has_delta {
        let c1 = theta_bar.cos();
        (c1, c1, 2.0 * (2.0 * c1 * c1 - 1.0))
    } else {
        (0.0, 0.0, 0.0)
    };

    let mut total = 0.0;
    let (harmonics, _) = density.harmonics.split_at(count);
    for (index, harmonic) in harmonics.iter().enumerate() {
        let mut term = 2.0 * s_sum_curr * s_diff_curr;
        if has_delta {
            let oms = one_minus_sinc(harmonic.order * delta);
            term += c_bar_curr * oms;
        }
        total += (0.5 * harmonic.coefficient) * term;

        if index.wrapping_add(1) < count {
            let next_sum = two_c_sum_2 * s_sum_curr - s_sum_prev;
            s_sum_prev = s_sum_curr;
            s_sum_curr = next_sum;

            let next_diff = two_c_diff_2 * s_diff_curr - s_diff_prev;
            s_diff_prev = s_diff_curr;
            s_diff_curr = next_diff;

            if has_delta {
                let next_c = two_c_bar_2 * c_bar_curr - c_bar_prev;
                c_bar_prev = c_bar_curr;
                c_bar_curr = next_c;
            }
        }
    }
    total
}

fn integrate_ring(
    ring: &Ring,
    density: &GeographicAreaDensity,
    frame: GeographicFrame,
    lon_scale: f64,
    lat_scale: f64,
    coeff_l1: f64,
) -> Result<Option<(f64, f64)>> {
    let count = ring.coord_count();
    if count < 4 {
        return Ok(None);
    }

    // First pass: check for half-turn edges, net longitude turn, and latitude span.
    let axis = frame.longitude();
    let mut prev = ring.nth_coord(0);
    let mut min_y = prev.y;
    let mut max_y = prev.y;
    let mut chart_turn = 0_i64;
    for index in 1..count {
        let next = ring.nth_coord(index);
        let connection = axis
            .chart_connection(prev.x, next.x)
            .expect("area geometry longitude edge was admitted");
        if let ChartStep::Shortest(crate::geographic::EdgeDirection::HalfTurn(direction)) =
            connection.step
        {
            return Err(GeometryErrorKind::parameter(
                "longitude",
                crate::geographic::EdgeDirection::HalfTurn(direction).delta(axis),
                "edge spans exactly half the longitude period; add a vertex",
            ));
        }
        chart_turn = chart_turn.wrapping_add(i64::from(connection.source_lift));
        min_y = min_y.min(next.y);
        max_y = max_y.max(next.y);
        prev = next;
    }

    let (pole, use_mid_ref) = if chart_turn != 0 {
        let summary = ring_summary(ring, frame);
        let pole = match selected_pole(summary) {
            ChartPole::North => GeodeticPole::North,
            ChartPole::South => GeodeticPole::South,
        };
        (pole, false)
    } else {
        let mid_y = f64::midpoint(min_y, max_y);
        let pole = if mid_y * frame.latitude_orientation_sign() >= 0.0 {
            GeodeticPole::North
        } else {
            GeodeticPole::South
        };
        (pole, true)
    };

    let pole_lat = frame.native_latitude_pole(pole);
    let pole_dir = match pole {
        GeodeticPole::North => 1.0,
        GeodeticPole::South => -1.0,
    };
    let colat_scale = lat_scale * pole_dir;
    let mid_y = f64::midpoint(min_y, max_y);
    let ref_y = if use_mid_ref { mid_y } else { pole_lat };
    let theta_ref = if use_mid_ref {
        (pole_lat - mid_y) * colat_scale
    } else {
        0.0
    };

    let period = axis.period();
    let mut sum = BoundedSum::default();
    let mut error_bound = 0.0_f64;
    prev = ring.nth_coord(0);

    for index in 1..count {
        let next = ring.nth_coord(index);
        let connection = axis
            .chart_connection(prev.x, next.x)
            .expect("area geometry longitude edge was admitted");
        let delta_lon_native = (connection.end.get() - connection.start.get())
            + f64::from(connection.source_lift) * period;
        let delta_lon = delta_lon_native * lon_scale;

        if delta_lon != 0.0 {
            let y_bar = f64::midpoint(prev.y, next.y);
            let theta_bar = (pole_lat - y_bar) * colat_scale;
            let half_diff = 0.5 * (ref_y - y_bar) * colat_scale;
            let delta = 0.5 * (prev.y - next.y) * colat_scale;
            let avg = edge_density_average(density, theta_bar, theta_ref, half_diff, delta);
            let contrib = delta_lon * avg;
            if !contrib.is_finite() {
                return Ok(None);
            }
            sum.push(Bounded::exact(contrib));
            // Conservative per-edge rounding bound: accounts for trig evaluation,
            // Chebyshev recurrence across up to 9 harmonics, and coordinate conversion.
            let scale_ref = contrib
                .abs()
                .max(delta_lon.abs() * (2.0 * half_diff).abs() * coeff_l1);
            error_bound += (16.0 * f64::EPSILON) * scale_ref;
        }

        prev = next;
    }

    let value = sum.value();
    let total_error = error_bound + sum.error();
    if !value.is_normal() || !total_error.is_finite() || total_error > 1.0e-13 * value.abs() {
        return Ok(None);
    }
    Ok(Some((value.abs(), total_error)))
}

/// Attempt to compute `polygon` area in a single certified f64 pass.
/// Returns `Ok(Some(area))` only for well-conditioned, north-up polygons with
/// substantial latitude span and vertex count where every ring and the final
/// shell-minus-holes sum are certified to `< 1e-13` relative error; small,
/// narrow, south-directed, or near-cancelling polygons return `Ok(None)` so
/// they stay on the exact Taylor/`ExactDyadic` engine.
pub(super) fn try_closed_form_polygon_area(
    metric: &impl super::ChartMetric,
    polygon: &Polygon,
    frame: GeographicFrame,
) -> Result<Option<f64>> {
    if frame.latitude_orientation_sign() <= 0.0 {
        return Ok(None);
    }
    let total_edges = polygon
        .rings()
        .map(|ring| ring.coord_count().wrapping_sub(1))
        .fold(0_usize, usize::wrapping_add);
    if total_edges < 16 {
        return Ok(None);
    }
    let mut min_y = f64::INFINITY;
    let mut max_y = f64::NEG_INFINITY;
    for index in 0..polygon.shell.coord_count() {
        let y = polygon.shell.nth_coord(index).y;
        min_y = min_y.min(y);
        max_y = max_y.max(y);
    }
    let lat_span_rad = (max_y - min_y) * frame.latitude_radians_per_unit();
    if !lat_span_rad.is_finite() || lat_span_rad < 0.01 {
        return Ok(None);
    }

    let density = metric.chart_area_density(0.0, GeodeticPole::North);
    let semi_major = density.semi_major;
    let r2 = semi_major * semi_major;
    if !r2.is_normal() {
        return Ok(None);
    }

    let axis = frame.longitude();
    let lon_scale = axis.radians_per_unit() * frame.longitude_orientation_sign();
    let lat_scale = frame.latitude_radians_per_unit() * frame.latitude_orientation_sign();
    let coeff_l1: f64 = density
        .harmonics
        .iter()
        .take(density.count)
        .map(|h| h.coefficient.abs() * h.order)
        .sum();

    let mut total = BoundedSum::default();
    let mut total_error = 0.0_f64;
    let mut shell_mag = 0.0_f64;

    for (ring_index, ring) in polygon.rings().enumerate() {
        let Some((ring_mag, ring_err)) =
            integrate_ring(ring, &density, frame, lon_scale, lat_scale, coeff_l1)?
        else {
            return Ok(None);
        };
        if ring_index == 0 {
            shell_mag = ring_mag;
        }
        let signed = if ring_index == 0 { ring_mag } else { -ring_mag };
        total.push(Bounded::exact(signed));
        total_error += ring_err;
    }

    let integral = total.value();
    let combined_error = total_error + total.error();
    if !integral.is_normal()
        || !combined_error.is_finite()
        || integral.abs() < 1.0e-3 * shell_mag
        || combined_error > 1.0e-13 * integral.abs()
    {
        return Ok(None);
    }

    let area = r2 * integral;
    if !area.is_normal() {
        return Ok(None);
    }
    Ok(Some(canonicalize_zero(area)))
}
