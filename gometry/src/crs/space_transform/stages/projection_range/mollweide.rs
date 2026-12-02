//! Captured Mollweide ranges and backward covers on ordinary native banks.
//!
//! The implicit auxiliary latitude owns the geometric relation. Native Newton
//! termination, its pole fallback and the inverse's strict longitude test are
//! separate from that relation. Bounds never execute a PJ or publish coordinates.

use super::{ProjectionImage, sin_cos_bounds};
use crate::geometry::interval::Interval;

#[cfg(test)]
mod tests;

const PI: f64 = std::f64::consts::PI;
const POLE: f64 = std::f64::consts::FRAC_PI_2;
const ROUNDING: f64 = 512.0 * f64::EPSILON;

const fn finite(value: Interval) -> bool {
    value.lower().is_finite() && value.upper().is_finite()
}

fn widen(value: Interval, margin: f64) -> Interval {
    let margin = margin + ROUNDING * (1.0 + value.abs_upper());
    Interval::from_bounds(
        (value.lower() - margin).next_down(),
        (value.upper() + margin).next_up(),
    )
}

fn intersect(value: Interval, limit: f64) -> Option<Interval> {
    let low = value.lower().max(-limit);
    let high = value.upper().min(limit);
    (low <= high).then(|| Interval::from_bounds(low, high))
}

/// A captured spherical constructor, not coefficients inferred from its name.
pub(in crate::crs::space_transform::stages) struct Mollweide {
    /// Dimensionless native `C_x` and `C_y`, before classical frame finalization.
    x: Interval,
    y: Interval,
    /// Native `C_p` in the implicit auxiliary-latitude relation.
    p: Interval,
    /// Actual forward-loop budget and full-angle update tolerance in radians.
    iterations: i32,
    tolerance: f64,
}

impl Mollweide {
    /// Admit resolved positive coefficients and actual finite-loop controls.
    pub(super) fn new(raw: proj_sys::GometryProjMollweide) -> Option<Self> {
        let [x, y, p] = raw.coefficients;
        (raw.coefficients
            .iter()
            .all(|value| value.is_finite() && *value > 0.0)
            && raw.iterations > 1
            && raw.tolerance.is_finite()
            && raw.tolerance > 0.0)
            .then_some(Self {
                x: Interval::exact(x),
                y: Interval::exact(y),
                p: Interval::exact(p),
                iterations: raw.iterations,
                tolerance: raw.tolerance,
            })
    }

    /// Enclose 2θ + sin(2θ) = C_p sin(φ) by monotonic inequalities.
    ///
    /// Each search retains its enclosed side even when a transcendental
    /// comparison is inconclusive. No floating iterate is mistaken for a root.
    fn theta_at(&self, latitude: f64) -> Option<Interval> {
        if latitude == 0.0 {
            return Some(Interval::exact(0.0));
        }
        let goal = self
            .p
            .mul(sin_cos_bounds(Interval::exact(latitude.abs()))?[0]);
        let relation = |angle: f64| -> Option<Interval> {
            Some(Interval::exact(angle).add(sin_cos_bounds(Interval::exact(angle))?[0]))
        };
        let mut below = [0.0, PI];
        let mut above = below;
        // Finer than the ordinary trigonometric allowance; no precision tier.
        for _ in 0..48 {
            let [lo, hi] = below;
            let mid = lo.midpoint(hi);
            if relation(mid)?.upper() < goal.lower() {
                below[0] = mid;
            } else {
                below[1] = mid;
            }
            let [lo, hi] = above;
            let mid = lo.midpoint(hi);
            if relation(mid)?.lower() > goal.upper() {
                above[1] = mid;
            } else {
                above[0] = mid;
            }
        }
        let theta = Interval::from_bounds(below[0], above[1]).mul(Interval::exact(0.5));
        Some(if latitude < 0.0 { theta.neg() } else { theta })
    }

    fn theta(&self, latitude: Interval) -> Option<Interval> {
        if !finite(latitude) || latitude.lower() < -POLE || latitude.upper() > POLE {
            return None;
        }
        Some(Interval::from_bounds(
            self.theta_at(latitude.lower())?.lower(),
            self.theta_at(latitude.upper())?.upper(),
        ))
    }

    /// Uniformly exclude the finite-loop fallback on this entire latitude box.
    ///
    /// For u in [0, α], g(u)=u+sin(u) has g' in [m,2]. A Newton error e
    /// contracts by a factor at most 2/3 (cosine concavity) and is at most e²/(2m).
    /// These bounds cover both hemispheres. One remaining native iteration must
    /// meet its actual update tolerance, including the ordinary arithmetic floor.
    fn forward_error(&self, theta: Interval) -> Option<f64> {
        let doubled = theta.mul(Interval::exact(2.0));
        let derivative = 1.0 + sin_cos_bounds(doubled)?[1].lower();
        if derivative <= 0.0 {
            return None;
        }
        let arithmetic = 8.0 * ROUNDING / derivative;
        let mut error = PI;
        for _ in 1..self.iterations {
            error = (error * (2.0 / 3.0)).min(error * error / (2.0 * derivative)) + arithmetic;
            if error < self.tolerance * 0.25 {
                // The terminating update leaves a quadratic residual, rather
                // than a whole update-tolerance error in the returned angle.
                return Some(f64::midpoint(
                    self.tolerance * self.tolerance / derivative,
                    arithmetic,
                ));
            }
        }
        None
    }

    fn model_forward(
        &self,
        longitude: Interval,
        theta: Interval,
        angle_error: f64,
    ) -> Option<[Interval; 2]> {
        let theta = intersect(widen(theta, angle_error), POLE)?;
        let [sine, cosine] = sin_cos_bounds(theta)?;
        Some([
            widen(self.x.mul(longitude).mul(cosine), 0.0),
            widen(self.y.mul(sine), 0.0),
        ])
    }

    /// Analytic inverse relation, not a native inverse invocation. The caller
    /// decides whether the native inverse's strict longitude bank applies.
    fn model_inverse(&self, input: [Interval; 2]) -> Option<[Interval; 2]> {
        let theta = asin(input[1].div(self.y))?;
        let longitude = input[0].div(self.x.mul(sin_cos_bounds(theta)?[1]));
        let doubled = theta.mul(Interval::exact(2.0));
        // u+sin(u) is monotone throughout [-π,π], even though sin alone
        // is not. Preserve that correlation on a wide latitude rectangle.
        let relation = |value: f64| -> Option<Interval> {
            Some(Interval::exact(value).add(sin_cos_bounds(Interval::exact(value))?[0]))
        };
        let value = Interval::from_bounds(
            relation(doubled.lower())?.lower(),
            relation(doubled.upper())?.upper(),
        );
        let latitude = asin(value.div(self.p))?;
        Some([longitude, latitude])
    }

    /// Inverse arithmetic amplification on a complete box strictly inside the
    /// native image boundary. Outside it, successful subsets may still exist.
    fn inverse_regular(&self, input: [Interval; 2]) -> Option<([Interval; 2], f64)> {
        if !input.into_iter().all(finite) {
            return None;
        }
        let image = self.model_inverse(input)?;
        let latitude_cosine = sin_cos_bounds(image[1])?[1].lower();
        let theta_cosine = sin_cos_bounds(asin(input[1].div(self.y))?)?[1].lower();
        let condition = latitude_cosine * theta_cosine * theta_cosine;
        if condition <= 0.0 || !condition.is_finite() {
            return None;
        }
        let error = 8.0 * ROUNDING * (1.0 + image[0].abs_upper()) / condition;
        let image = image.map(|axis| widen(axis, error));
        (image[0].abs_upper() < PI && image[1].abs_upper() < POLE).then_some((image, error))
    }

    /// Finite-success range with separate complete-domain and regular-bank facts.
    pub(super) fn image(&self, direction: i32, input: [Interval; 4]) -> Option<ProjectionImage> {
        let xy = [input[0], input[1]];
        if !xy.into_iter().all(finite) {
            return None;
        }
        if direction > 0 {
            let theta = self.theta(input[1])?;
            let error = self.forward_error(theta);
            let image = if let Some(error) = error {
                self.model_forward(input[0], theta, error)?
            } else {
                // Newton exhaustion snaps to a pole. Keep a finite complete
                // outer range, without lending that collapsed strip injection.
                [
                    widen(
                        self.x.mul(Interval::from_bounds(
                            -input[0].abs_upper(),
                            input[0].abs_upper(),
                        )),
                        0.0,
                    ),
                    widen(Interval::from_bounds(-self.y.upper(), self.y.upper()), 0.0),
                ]
            };
            Some(ProjectionImage {
                xy: image,
                reversed: (error.is_some() && input[0].abs_upper() < PI).then_some(false),
                domain_admitted: true,
            })
        } else if let Some((image, _)) = self.inverse_regular(xy) {
            Some(ProjectionImage {
                xy: image,
                reversed: Some(false),
                domain_admitted: true,
            })
        } else {
            // Finite native inverse successes always lie in these angular
            // limits. A rectangle touching/outside the ellipse proves no domain.
            Some(ProjectionImage {
                xy: [
                    Interval::from_bounds(-PI, PI),
                    Interval::from_bounds(-POLE, POLE),
                ],
                reversed: None,
                domain_admitted: false,
            })
        }
    }

    /// Reverse the bounded relation, retaining the original prepared input when
    /// a requested boundary or native fallback prevents useful narrowing.
    pub(super) fn source_cover(
        &self,
        direction: i32,
        input: [Interval; 4],
        target: [Interval; 2],
    ) -> Option<[Interval; 2]> {
        if direction > 0 {
            let Some(error) = self.forward_error(self.theta(input[1])?) else {
                return Some([input[0], input[1]]);
            };
            let target = [
                widen(target[0], self.x.abs_upper() * input[0].abs_upper() * error),
                widen(target[1], self.y.abs_upper() * error),
            ];
            Some(self.model_inverse(target).unwrap_or([input[0], input[1]]))
        } else {
            let Some((_, error)) = self.inverse_regular([input[0], input[1]]) else {
                return Some([input[0], input[1]]);
            };
            let Some(latitude) = intersect(widen(target[1], error), POLE) else {
                return Some([input[0], input[1]]);
            };
            self.model_forward(widen(target[0], error), self.theta(latitude)?, 0.0)
        }
    }
}

/// Compatibility of pieces already admitted individually. The strict native
/// inverse always uses one canonical angular chart; a discarded hull corner
/// outside its ellipse is not a new domain obligation.
pub(super) fn common_bank(direction: i32, input: [Interval; 4]) -> bool {
    direction < 0 || input[0].abs_upper() < PI && input[1].abs_upper() < POLE
}

/// Enclose safe-asin on a strict interior. Native endpoint/tolerance clamps
/// remain in the finite-success fallback, without regular-bank admission.
fn asin(value: Interval) -> Option<Interval> {
    if !finite(value) || value.lower() <= -1.0 || value.upper() >= 1.0 {
        return None;
    }
    let condition = (1.0 - value.abs_upper() * value.abs_upper()).sqrt();
    Some(widen(
        Interval::from_bounds(value.lower().asin(), value.upper().asin()),
        ROUNDING / condition,
    ))
}
