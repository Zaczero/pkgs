//! Adaptive integration of source-parameter speeds and regular boundary potentials.
//!
//! Curve owners supply their own parameterization and scaling, including
//! nonnegative speeds and signed boundary potentials. This owner keeps the
//! embedded Gauss–Kronrod rule, refinement frontier and work accounting
//! together; its error estimate is numerical, not a certified enclosure.

use crate::error::Result;
use crate::geometry::numerics::product::two_sum;
use crate::work::Work;

const GL4_NODES: [f64; 4] = [
    0.069_431_844_202_973_71,
    0.330_009_478_207_571_87,
    0.669_990_521_792_428_1,
    0.930_568_155_797_026_2,
];
const GL4_WEIGHTS: [f64; 4] = [
    0.173_927_422_568_726_93,
    0.326_072_577_431_273_07,
    0.326_072_577_431_273_07,
    0.173_927_422_568_726_93,
];

const GK15_CENTER_KRONROD_WEIGHT: f64 = 0.209_482_141_084_727_82;
const G7_CENTER_WEIGHT: f64 = 0.417_959_183_673_469_4;
const GK15_NONCENTRAL_RULE: [(f64, f64, Option<f64>); 7] = [
    (0.991_455_371_120_812_6, 0.022_935_322_010_529_224, None),
    (
        0.949_107_912_342_758_5,
        0.063_092_092_629_978_55,
        Some(0.129_484_966_168_869_7),
    ),
    (0.864_864_423_359_769_1, 0.104_790_010_322_250_18, None),
    (
        0.741_531_185_599_394_5,
        0.140_653_259_715_525_92,
        Some(0.279_705_391_489_276_67),
    ),
    (0.586_087_235_467_691_1, 0.169_004_726_639_267_9, None),
    (
        0.405_845_151_377_397_2,
        0.190_350_578_064_785_42,
        Some(0.381_830_050_505_118_9),
    ),
    (0.207_784_955_007_898_48, 0.204_432_940_075_298_89, None),
];
/// Relative target shared by integration and inverse arclength residuals.
pub(super) const RELATIVE_LENGTH_ERROR: f64 = 4.0 * f64::EPSILON;
/// Practical relative guard for source-speed and ratio floating-point work.
const RATIO_FLOATING_GUARD: f64 = 64.0 * f64::EPSILON;
/// Practical noise floor for the two embedded weighted panel sums.
const PANEL_DISCREPANCY_FLOOR: f64 = 32.0 * f64::EPSILON;

/// A numerical integral and embedded error over one source-parameter interval.
struct Interval {
    start: f64,
    end: f64,
    value: f64,
    error: f64,
}

fn add_compensated(total: &mut f64, residual: &mut f64, value: f64) {
    let (sum, error) = two_sum(*total, value);
    *total = sum;
    *residual += error;
}

/// Numerical quadrature value and its embedded, non-certified error estimate.
#[derive(Clone, Copy)]
pub(super) struct IntegralEstimate {
    pub(super) value: f64,
    pub(super) error: f64,
}

/// Propagate embedded quadrature estimates through a positive ratio. The
/// floating budget covers the normalized speed, weighted sum and division.
/// Sixty-four epsilons allow for the several rounded operations in each speed
/// sample, the quadrature reduction and the final ratio; this is a practical
/// guard budget, not a bound on transcendental-library error or a certificate.
/// Meridian, prolate and cancellation reference controls exercise that budget.
pub(super) fn ratio_estimate(
    numerator: IntegralEstimate,
    denominator: IntegralEstimate,
) -> crate::geometry::MetricEstimate {
    let value = numerator.value / denominator.value;
    if !value.is_finite()
        || denominator.value <= 0.0
        || denominator.error >= denominator.value
        || numerator.value <= 0.0
    {
        return crate::geometry::MetricEstimate {
            value,
            absolute_error: f64::INFINITY,
        };
    }
    let quadrature = (numerator.error + value.abs() * denominator.error)
        / (denominator.value - denominator.error);
    let floating = (value.abs() * RATIO_FLOATING_GUARD).max(f64::from_bits(1));
    crate::geometry::MetricEstimate {
        value,
        absolute_error: quadrature + floating,
    }
}

/// Integrate a curve whose owner admitted the four-point Gauss approximation.
///
/// `FULL` identifies the complete `[0,1]` source interval, retaining direct node
/// parameters. Other ranges use the supplied increasing endpoints.
pub(super) fn gauss4<const FULL: bool>(
    start: f64,
    end: f64,
    speed: impl Fn(f64) -> f64,
    work: &mut impl Work,
) -> Result<f64> {
    work.charge_into_error(GL4_NODES.len() as u64)?;
    let width = if FULL { 1.0 } else { end - start };
    Ok(std::iter::zip(GL4_NODES, GL4_WEIGHTS)
        .map(|(node, weight)| {
            let parameter = if FULL { node } else { start + width * node };
            weight * speed(parameter)
        })
        .sum::<f64>()
        * width)
}

/// Integrate a finite scalar function over increasing source parameters.
///
/// Refine the largest embedded error until the relative target is met or no
/// interval has both resolvable error and a distinct midpoint. Exhausting
/// numerical resolution retains the best estimate rather than
/// rejecting the source curve. A signed caller should split known cancellation
/// points when a relative target on the net integral would be ill-conditioned.
/// The caller owns physical scaling and result representability.
pub(crate) fn integrate(
    start: f64,
    end: f64,
    speed: impl Fn(f64) -> f64,
    work: &mut impl Work,
) -> Result<f64> {
    Ok(integrate_with_estimate(start, end, speed, work)?.value)
}

/// Integrate a signed quantity with a caller-supplied absolute roundoff scale.
///
/// The scale describes the uncancelled arithmetic in the integrand, in
/// integral units. It is an accuracy target, not an error certificate.
pub(super) fn integrate_with_roundoff_scale(
    start: f64,
    end: f64,
    speed: impl Fn(f64) -> f64,
    scale: f64,
    work: &mut impl Work,
) -> Result<f64> {
    Ok(integrate_impl(start, end, speed, scale, work)?.value)
}

/// Integrate and retain the final Gauss–Kronrod discrepancy for the caller's
/// practical error budget. This does not enclose floating-point error.
pub(super) fn integrate_with_estimate(
    start: f64,
    end: f64,
    speed: impl Fn(f64) -> f64,
    work: &mut impl Work,
) -> Result<IntegralEstimate> {
    integrate_impl(start, end, speed, 0.0, work)
}

fn integrate_impl(
    start: f64,
    end: f64,
    speed: impl Fn(f64) -> f64,
    scale: f64,
    work: &mut impl Work,
) -> Result<IntegralEstimate> {
    work.charge_into_error(15)?;
    let (initial, initial_error, magnitude) = gk15(start, end, &speed);
    // A relative target on the signed sum can be far below the rounding
    // noise in the samples when positive and negative contributions cancel.
    let initial_tolerance =
        (RELATIVE_LENGTH_ERROR * initial.abs()).max(PANEL_DISCREPANCY_FLOOR * magnitude.max(scale));
    if initial_error <= initial_tolerance {
        return Ok(IntegralEstimate {
            value: initial,
            error: initial_error,
        });
    }

    let mut total = initial;
    let mut total_residual = 0.0;
    let mut total_error = initial_error;
    work.charge_into_error(2)?;
    let mut intervals = vec![Interval {
        start,
        end,
        value: initial,
        error: initial_error,
    }];
    #[cfg(test)]
    update_test_progress(|progress| {
        progress.seeds = progress.seeds.wrapping_add(1);
        progress.current_refinements = 0;
    });
    #[expect(
        clippy::while_float,
        reason = "refinement follows the computed embedded error and representable parameter resolution"
    )]
    // A coarse panel can miss most of a concentrated positive integral.
    // Retain its cancellation floor, but scale the floating target to the
    // resolved sum as refinement discovers that mass.
    while total_error
        > initial_tolerance.max(PANEL_DISCREPANCY_FLOOR * (total + total_residual).abs())
    {
        work.charge_into_error(intervals.len() as u64)?;
        let Some(largest) = intervals
            .iter()
            .enumerate()
            .filter(|(_, interval)| {
                // The 15- and 7-point weighted sums, their coordinate
                // arithmetic and subtraction can leave a discrepancy even
                // when truncation error is smaller. The 32-epsilon guard is
                // a practical noise heuristic, not a bound on the integral.
                let floor = (PANEL_DISCREPANCY_FLOOR * interval.value.abs()).max(f64::from_bits(1));
                interval.error > floor
            })
            .max_by(|(_, left), (_, right)| left.error.total_cmp(&right.error))
            .map(|(index, _)| index)
        else {
            break;
        };
        #[cfg(test)]
        update_test_progress(|progress| {
            progress.scans = progress.scans.wrapping_add(1);
        });
        let removal_work = if largest < intervals.len().saturating_sub(1) {
            2
        } else {
            1
        };
        work.charge_into_error(removal_work)?;
        let parent = intervals.swap_remove(largest);
        #[cfg(test)]
        update_test_progress(|progress| {
            progress.removals = progress.removals.wrapping_add(1);
        });
        let middle = f64::midpoint(parent.start, parent.end);
        if middle <= parent.start || middle >= parent.end {
            // Its estimate and error remain in the totals, but this interval
            // cannot provide a distinct midpoint for another refinement.
            continue;
        }
        work.charge_into_error(30)?;
        let (left, left_error, _) = gk15(parent.start, middle, &speed);
        let (right, right_error, _) = gk15(middle, parent.end, &speed);
        #[cfg(test)]
        update_test_progress(|progress| {
            progress.child_pairs = progress.child_pairs.wrapping_add(1);
        });
        let needs_growth = intervals.capacity().saturating_sub(intervals.len()) < 2;
        #[cfg(test)]
        if needs_growth {
            update_test_progress(|progress| {
                progress.growth_requests = progress.growth_requests.wrapping_add(1);
            });
        }
        // Three scalar updates, two interval writes, and—when reserve
        // relocates storage—two requested slots plus every live record.
        // A live record occupies four f64s, so its addressable vector length
        // plus these seven bookkeeping units fits the supported u64 counter.
        let refinement_work = if needs_growth {
            7_u64.wrapping_add(intervals.len() as u64)
        } else {
            5
        };
        work.charge_into_error(refinement_work)?;
        if needs_growth {
            intervals.reserve(2);
            #[cfg(test)]
            update_test_progress(|progress| {
                progress.growths = progress.growths.wrapping_add(1);
            });
        }
        add_compensated(&mut total, &mut total_residual, -parent.value);
        add_compensated(&mut total, &mut total_residual, left);
        add_compensated(&mut total, &mut total_residual, right);
        total_error = (total_error - parent.error).max(0.0) + left_error + right_error;
        intervals.push(Interval {
            start: parent.start,
            end: middle,
            value: left,
            error: left_error,
        });
        intervals.push(Interval {
            start: middle,
            end: parent.end,
            value: right,
            error: right_error,
        });
        #[cfg(test)]
        update_test_progress(|progress| {
            progress.refinements = progress.refinements.wrapping_add(1);
            progress.current_refinements = progress.current_refinements.wrapping_add(1);
            progress.max_refinements = progress.max_refinements.max(progress.current_refinements);
        });
    }
    Ok(IntegralEstimate {
        value: total + total_residual,
        error: total_error,
    })
}

fn gk15(start: f64, end: f64, speed: &impl Fn(f64) -> f64) -> (f64, f64, f64) {
    let center = f64::midpoint(start, end);
    let width = end - start;
    let half = width / 2.0;
    let center_value = speed(center);
    // Accumulate weighted means, then apply the source-parameter width.
    // Adding unweighted pairs can overflow for a finite speed and integral;
    // applying half-width first can instead erase a subnormal interval.
    let mut kronrod = center_value * (GK15_CENTER_KRONROD_WEIGHT / 2.0);
    let mut gauss = center_value * (G7_CENTER_WEIGHT / 2.0);
    let mut magnitude = center_value.abs() * (GK15_CENTER_KRONROD_WEIGHT / 2.0);
    for &(node, kronrod_weight, gauss_weight) in &GK15_NONCENTRAL_RULE {
        let offset = half * node;
        let left = speed(center - offset);
        let right = speed(center + offset);
        let kronrod_weight = kronrod_weight / 2.0;
        kronrod += kronrod_weight * left + kronrod_weight * right;
        magnitude += kronrod_weight * left.abs() + kronrod_weight * right.abs();
        if let Some(gauss_weight) = gauss_weight {
            let gauss_weight = gauss_weight / 2.0;
            gauss += gauss_weight * left + gauss_weight * right;
        }
    }
    let value = kronrod * width;
    (value, ((kronrod - gauss) * width).abs(), magnitude * width)
}

/// Operation counts shared by quadrature and its stationing consumers.
#[cfg(test)]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct QuadratureTestProgress {
    pub(crate) seeds: u32,
    pub(crate) scans: u32,
    pub(crate) removals: u32,
    pub(crate) child_pairs: u32,
    pub(crate) growth_requests: u32,
    pub(crate) growths: u32,
    pub(crate) refinements: u32,
    pub(crate) current_refinements: u32,
    pub(crate) max_refinements: u32,
    pub(crate) station_measurements: u32,
    pub(crate) fraction_measurements: u32,
}

#[cfg(test)]
std::thread_local! {
    static QUADRATURE_TEST_PROGRESS: std::cell::Cell<QuadratureTestProgress> =
        const { std::cell::Cell::new(QuadratureTestProgress {
            seeds: 0,
            scans: 0,
            removals: 0,
            child_pairs: 0,
            growth_requests: 0,
            growths: 0,
            refinements: 0,
            current_refinements: 0,
            max_refinements: 0,
            station_measurements: 0,
            fraction_measurements: 0,
        }) };
}

#[cfg(test)]
pub(super) fn update_test_progress(update: impl FnOnce(&mut QuadratureTestProgress)) {
    QUADRATURE_TEST_PROGRESS.with(|progress| {
        let mut current = progress.get();
        update(&mut current);
        progress.set(current);
    });
}

#[cfg(test)]
pub(crate) fn reset_quadrature_test_progress() {
    QUADRATURE_TEST_PROGRESS.set(QuadratureTestProgress::default());
}

#[cfg(test)]
pub(crate) fn quadrature_test_progress() -> QuadratureTestProgress {
    QUADRATURE_TEST_PROGRESS.get()
}

#[cfg(test)]
mod tests {
    use super::{gk15, integrate, integrate_with_roundoff_scale};
    use crate::work::Unmetered;

    #[rstest::rstest]
    #[case::large_finite_integral(1.0, 1e308)]
    #[case::subnormal_parameter_interval(f64::from_bits(1), 1e100)]
    fn speed_and_interval_scaling_keep_a_representable_integral(
        #[case] width: f64,
        #[case] speed: f64,
    ) {
        let actual = integrate(0.0, width, |_| speed, &mut Unmetered).unwrap();
        let expected = width * speed;
        assert!(actual.is_finite() && actual > 0.0);
        approx::assert_relative_eq!(
            actual,
            expected,
            epsilon = 0.0,
            max_relative = 4.0 * f64::EPSILON,
        );
    }

    #[test]
    fn positive_piecewise_speed_is_integrated_without_an_evaluation_ceiling() {
        // Each of the 256 affine pieces has mean speed 3/2. Their dyadic
        // boundaries are exact; resolving the pieces exercises a substantial
        // refinement frontier without an expensive reference implementation.
        let actual = integrate(0.0, 1.0, |t| 1.0 + (256.0 * t).fract(), &mut Unmetered).unwrap();
        approx::assert_relative_eq!(
            actual,
            1.5,
            epsilon = 0.0,
            max_relative = 4.0 * f64::EPSILON,
        );
    }

    #[test]
    fn positive_endpoint_peak_is_resolved_beyond_the_initial_sample_scale() {
        let width = 1e-4;
        let speed = |t: f64| 1.0 / (width + t).powi(2);
        let expected = 1.0 / (width * (1.0 + width));
        let (initial, ..) = gk15(0.0, 1.0, &speed);
        assert!(initial < expected * 0.5);
        let actual = integrate(0.0, 1.0, speed, &mut Unmetered).unwrap();
        approx::assert_relative_eq!(actual, expected, epsilon = 0.0, max_relative = 1e-12);
    }

    #[test]
    fn signed_cancellation_keeps_a_small_nonzero_integral() {
        let actual = integrate(
            0.0,
            1.0,
            |t| (std::f64::consts::TAU * t).sin() + 1e-10 * (1.0 + t * t),
            &mut Unmetered,
        )
        .unwrap();
        let expected = 4e-10 / 3.0;
        assert!((actual - expected).abs() < 1e-14);

        // A moment component can be much smaller than the uncancelled
        // expressions used to evaluate it. Its result is still retained.
        let actual =
            integrate_with_roundoff_scale(0.0, 1.0, |t| 1e-15 * (1.0 + t * t), 1.0, &mut Unmetered)
                .unwrap();
        assert!((actual - 4e-15 / 3.0).abs() < 1e-28);
    }
}
