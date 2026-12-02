//! Upper bounds for original Chart curve intervals.
//!
//! Bounds accelerate continuous physical clearance without selecting nearest
//! witnesses or supplying metric values. The common search owns refinement and
//! completion across points, original curves and filled area.

use crate::crs::ChartEdge;
use crate::error::Result;
use crate::geometry::interval::Interval as CertifiedInterval;
use crate::geometry::{
    ChartMetric, GeodesicMetric, GeodesicNumericalPolicy, Point, SourceCurveDifferentialBounds,
};

/// Endpoint distance and first variation for a fixed target-site upper bound.
#[derive(Clone, Copy, Debug)]
struct TargetEvaluation {
    distance: f64,
    lower_bound: f64,
    derivative: f64,
}

/// Bound a complete original Chart interval by distance to one attained site.
///
/// This reuses the curve search's existing second-order and polar bounds. It
/// supplies no measurement or nearest witness and remains valid when another
/// target feature becomes nearer inside the interval.
pub(super) fn fixed_site_interval_upper<M: GeodesicMetric + ChartMetric>(
    source: &ChartEdge,
    interval: [f64; 2],
    target: Point,
    metric: &M,
) -> Result<f64> {
    let evaluation = |parameter| -> Result<TargetEvaluation> {
        let point = source.chart_position(parameter)?;
        let differential = metric.chart_edge_differential(source, parameter);
        let sample = metric.chart_point_distance_sample(
            point,
            target,
            differential.speed,
            differential.azimuth,
        )?;
        Ok(TargetEvaluation {
            distance: sample.distance,
            lower_bound: metric.point_distance_lower_bound(point, target)?,
            derivative: sample.derivative,
        })
    };
    let left = evaluation(interval[0])?;
    let right = evaluation(interval[1])?;
    let source_bounds = metric.chart_edge_differential_bounds(source);
    let mut upper = source_interval_upper(
        interval[1] - interval[0],
        &left,
        &right,
        source_bounds,
        source_bounds.speed,
        metric,
    );
    if let Some(rotated_bounds) = metric.chart_parallel_target_differential_bounds(source, target) {
        // Distances and their derivatives are unchanged by simultaneous axial
        // rotation. The derivatives above were computed from the source, so
        // retain its speed for their backend rounding allowance.
        upper = upper.min(source_interval_upper(
            interval[1] - interval[0],
            &left,
            &right,
            rotated_bounds,
            source_bounds.speed,
            metric,
        ));
    }
    if let Some(variation) = metric.chart_parallel_target_variation_upper(source, interval, target)
    {
        upper = upper.min(outward_upper(
            metric,
            lipschitz_upper(
                left.distance,
                right.distance,
                CertifiedInterval::exact(variation),
            ),
        ));
    }
    if let Some(pole) = metric.chart_edge_pole_distance_upper_bound(source, interval, target) {
        upper = upper.min(outward_upper(metric, pole));
    }
    Ok(upper)
}

fn source_interval_upper<M: GeodesicMetric + ChartMetric>(
    width: f64,
    left: &TargetEvaluation,
    right: &TargetEvaluation,
    derivative_bounds: SourceCurveDifferentialBounds,
    derivative_error_speed: f64,
    metric: &M,
) -> f64 {
    let policy = metric.geodesic_numerical_policy();
    let allowance = policy.evaluation_allowance(4.0).next_up();
    let width = CertifiedInterval::exact(width);
    let speed = CertifiedInterval::exact(derivative_bounds.speed);
    let source_span = speed.mul(width);
    let left_upper = CertifiedInterval::exact(left.distance)
        .add(CertifiedInterval::exact(allowance))
        .upper();
    let right_upper = CertifiedInterval::exact(right.distance)
        .add(CertifiedInterval::exact(allowance))
        .upper();
    let lipschitz = lipschitz_upper(left_upper, right_upper, source_span);
    let set_distance_lower = CertifiedInterval::exact(left.lower_bound)
        .add(CertifiedInterval::exact(right.lower_bound))
        .sub(source_span)
        .div(CertifiedInterval::exact(2.0))
        .lower()
        .max(0.0);
    let distance_lower = CertifiedInterval::exact(set_distance_lower)
        .sub(CertifiedInterval::exact(allowance))
        .lower()
        .max(0.0);
    let distance_upper = CertifiedInterval::exact(left_upper.max(right_upper))
        .add(source_span)
        .upper();
    let distance_hessian =
        metric.geodesic_distance_hessian_upper_bound(distance_lower, distance_upper);
    let second_derivative = if distance_hessian.is_finite() {
        speed
            .mul(speed)
            .mul(CertifiedInterval::exact(distance_hessian))
            .add(CertifiedInterval::exact(
                derivative_bounds.covariant_acceleration,
            ))
            .upper()
    } else {
        f64::INFINITY
    };
    if !second_derivative.is_finite() {
        return outward_upper(metric, lipschitz);
    }

    let taylor = taylor_upper(
        width,
        left_upper,
        left.derivative,
        right_upper,
        right.derivative,
        second_derivative,
        derivative_error_speed,
    );
    let upper = lipschitz.min(taylor);
    outward_upper(metric, upper)
}

fn lipschitz_upper(left: f64, right: f64, source_span: CertifiedInterval) -> f64 {
    CertifiedInterval::exact(left)
        .add(CertifiedInterval::exact(right))
        .add(source_span)
        .div(CertifiedInterval::exact(2.0))
        .upper()
        .max(left)
        .max(right)
}

fn taylor_upper(
    width: CertifiedInterval,
    left_distance: f64,
    left_derivative: f64,
    right_distance: f64,
    right_derivative: f64,
    second_derivative: f64,
    speed: f64,
) -> f64 {
    let second_derivative = CertifiedInterval::exact(second_derivative);
    let relative_slope_allowance = CertifiedInterval::exact(4.0).mul(CertifiedInterval::exact(
        GeodesicNumericalPolicy::BACKEND_RELATIVE,
    ));
    let slope_allowance = CertifiedInterval::exact(speed)
        .mul(relative_slope_allowance)
        .upper();
    let left_slope =
        CertifiedInterval::exact(left_derivative).add(CertifiedInterval::exact(slope_allowance));
    let right_slope =
        CertifiedInterval::exact(right_derivative).sub(CertifiedInterval::exact(slope_allowance));
    let left_distance = CertifiedInterval::exact(left_distance);
    let right_distance = CertifiedInterval::exact(right_distance);
    let q_left = |offset: CertifiedInterval| {
        left_distance.add(left_slope.mul(offset)).add(
            second_derivative
                .mul(offset.mul(offset))
                .div(CertifiedInterval::exact(2.0)),
        )
    };
    let q_right = |offset: CertifiedInterval| {
        right_distance.add(right_slope.mul(offset)).add(
            second_derivative
                .mul(offset.mul(offset))
                .div(CertifiedInterval::exact(2.0)),
        )
    };
    let zero = CertifiedInterval::exact(0.0);
    let negative_width = width.neg();
    let start = q_left(zero).upper().min(q_right(negative_width).upper());
    let end = q_left(width).upper().min(q_right(zero).upper());
    let mut upper = start.max(end);

    // The two upper Taylor quadratics have a linear difference. Enclose the
    // crossing parameter before evaluating either polynomial there.
    let slope = left_slope
        .sub(right_slope)
        .add(second_derivative.mul(width));
    let intercept = left_distance
        .sub(right_distance)
        .add(right_slope.mul(width))
        .sub(
            second_derivative
                .mul(width.mul(width))
                .div(CertifiedInterval::exact(2.0)),
        );
    if !slope.contains_zero() {
        let crossing = intercept.neg().div(slope);
        let domain = CertifiedInterval::from_bounds(0.0, width.upper());
        if crossing.intersects(domain) {
            let crossing = CertifiedInterval::from_bounds(
                crossing.lower().max(0.0),
                crossing.upper().min(width.upper()),
            );
            upper = upper.max(
                q_left(crossing)
                    .upper()
                    .min(q_right(crossing.sub(width)).upper()),
            );
        }
    }
    upper
}

fn outward_upper<M: GeodesicMetric>(metric: &M, value: f64) -> f64 {
    if !value.is_finite() {
        return f64::INFINITY;
    }
    let allowance = metric
        .geodesic_numerical_policy()
        .evaluation_allowance(4.0)
        .next_up();
    CertifiedInterval::exact(value)
        .add(CertifiedInterval::exact(allowance))
        .upper()
}

#[cfg(test)]
mod tests;
