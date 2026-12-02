//! Always-guarded scaled-sine auxiliary latitude of native Urmaev/Wagner maps.
//!
//! Unlike general sinusoidal's n=1 shortcut, these callbacks still evaluate
//! asin(sin(phi)). Their exact scales and input frequency are captured state.

use super::super::latitude::{POLE, monotone_preimage, widen};
use super::super::{ProjectionImage, sin_cos_bounds};
use super::clamped_asin;
use crate::geometry::interval::Interval;

/// Actual positive auxiliary-latitude coefficients and native excess allowance.
#[derive(Clone, Copy)]
pub(super) struct ScaledSine {
    /// Actual argument amplitude before guarded asin.
    n: f64,
    /// Positive native latitude frequency in the radian kernel frame.
    frequency: f64,
    /// Dimensionless X/Y scales before native classical finalization.
    scale: [f64; 2],
    /// Native guarded-asin excess limit.
    limit: f64,
}

impl ScaledSine {
    /// Decode finite positive metadata from the verified native callback pair.
    pub(super) fn capture(raw: proj_sys::GometryProjSinusoidal) -> Option<Self> {
        (raw.parameters[1].is_finite()
            && raw.parameters[1] > 0.0
            && raw.latitude_frequency.is_finite()
            && raw.latitude_frequency > 0.0
            && raw.latitude_frequency <= 1.0
            && raw
                .scale
                .into_iter()
                .all(|value| value.is_finite() && value > 0.0)
            && raw.asin_limit.is_finite()
            && raw.asin_limit >= 1.0)
            .then_some(Self {
                n: raw.parameters[1],
                frequency: raw.latitude_frequency,
                scale: raw.scale,
                limit: raw.asin_limit,
            })
    }

    fn theta(&self, phi: Interval) -> Option<(Interval, bool)> {
        let ratio = Interval::exact(self.n)
            .mul(sin_cos_bounds(phi.mul(Interval::exact(self.frequency)))?[0]);
        Some((clamped_asin(ratio)?, ratio.abs_upper() <= self.limit))
    }

    fn phi(&self, theta: Interval) -> Option<(Interval, bool)> {
        let ratio = sin_cos_bounds(theta)?[0].div(Interval::exact(self.n));
        Some((
            clamped_asin(ratio)?.div(Interval::exact(self.frequency)),
            ratio.abs_upper() <= self.limit,
        ))
    }

    /// Complete directional ranges and separate finite/bank facts.
    pub(super) fn image(&self, direction: i32, input: [Interval; 4]) -> Option<ProjectionImage> {
        let (theta, phi, admitted) = if direction > 0 {
            if input[1].abs_upper() > POLE {
                return None;
            }
            let (theta, admitted) = self.theta(input[1])?;
            (theta, input[1], admitted)
        } else {
            let theta = input[1].div(Interval::exact(self.scale[1]));
            let (phi, admitted) = self.phi(theta)?;
            (theta, phi, admitted)
        };
        let width = sin_cos_bounds(theta)?[1];
        let x = if direction > 0 {
            Interval::exact(self.scale[0]).mul(input[0]).mul(width)
        } else {
            input[0].div(Interval::exact(self.scale[0]).mul(width))
        };
        let y = if direction > 0 {
            Interval::exact(self.scale[1]).mul(theta)
        } else {
            phi
        };
        let domain = admitted && super::finite([x, y]) && (direction > 0 || !width.contains_zero());
        let longitude = if direction > 0 { input[0] } else { x };
        let bank = domain
            && phi.abs_upper() < POLE
            && theta.abs_upper() < POLE
            && longitude.abs_upper() < std::f64::consts::PI
            && phi.mul(Interval::exact(self.frequency)).abs_upper() < POLE;
        Some(ProjectionImage {
            xy: [widen(x), widen(y)],
            reversed: bank.then_some(false),
            domain_admitted: domain,
        })
    }

    /// Backward scalar inequalities preserve native guarded-asin rounding and
    /// clamped endpoint plateaus without treating a formal inverse as exact.
    pub(super) fn source_cover(
        &self,
        direction: i32,
        input: [Interval; 4],
        target: [Interval; 2],
    ) -> Option<[Interval; 2]> {
        if direction > 0 {
            if input[1].abs_upper() > POLE {
                return Some([input[0], input[1]]);
            }
            let phi = monotone_preimage(target[1], input[1], |value| {
                Some(
                    self.theta(Interval::exact(value))?
                        .0
                        .mul(Interval::exact(self.scale[1])),
                )
            })?;
            let theta = widen(target[1]).div(Interval::exact(self.scale[1]));
            let width = Interval::exact(self.scale[0]).mul(sin_cos_bounds(theta)?[1]);
            let longitude = if width.contains_zero() {
                input[0]
            } else {
                widen(target[0]).div(width)
            };
            Some([widen(longitude), phi])
        } else {
            let theta = input[1].div(Interval::exact(self.scale[1]));
            if theta.abs_upper() >= POLE {
                return Some([input[0], input[1]]);
            }
            let theta = monotone_preimage(target[1], theta, |value| {
                Some(self.phi(Interval::exact(value))?.0)
            })?;
            let width = Interval::exact(self.scale[0]).mul(sin_cos_bounds(theta)?[1]);
            Some([
                widen(target[0]).mul(width),
                widen(theta.mul(Interval::exact(self.scale[1]))),
            ])
        }
    }
}
