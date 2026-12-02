//! Captured scaled sine/tangent latitude and coupled longitudinal-width maps.
//!
//! The native STS callback family shares its operation order across four
//! constructors. Its guarded asin inverse is distinct from a plain asin.

use super::latitude::{POLE, asin, widen};
use super::{ProjectionImage, sin_cos_bounds};
use crate::geometry::interval::Interval;

/// Actual sine or tangent branch selected by the native constructor.
#[derive(Clone, Copy)]
enum Mode {
    Sine { inverse_limit: f64 },
    Tangent,
}

/// Positive copied native coefficients and the selected trigonometric branch.
#[derive(Clone, Copy)]
pub(in crate::crs) struct TrigPseudocylindrical {
    scale: [f64; 2],
    latitude: f64,
    mode: Mode,
}

impl TrigPseudocylindrical {
    /// Admit only actual callback state with finite positive constructor scales.
    pub(in crate::crs) fn capture(raw: proj_sys::GometryProjTrigPseudocylindrical) -> Option<Self> {
        if !raw
            .scale
            .into_iter()
            .chain([raw.latitude_multiplier])
            .all(|value| value.is_finite() && value > 0.0)
            || raw.latitude_multiplier >= 1.0
        {
            return None;
        }
        let mode = match raw.tangent {
            0 if raw.inverse_limit.is_finite() && raw.inverse_limit >= 1.0 => Mode::Sine {
                inverse_limit: raw.inverse_limit,
            },
            1 => Mode::Tangent,
            _ => return None,
        };
        Some(Self {
            scale: raw.scale,
            latitude: raw.latitude_multiplier,
            mode,
        })
    }

    fn forward_y(&self, phi: Interval) -> Option<Interval> {
        let theta = phi.mul(Interval::exact(self.latitude));
        Some(widen(Interval::exact(self.scale[1]).mul(match self.mode {
            Mode::Sine { .. } => sin_cos_bounds(theta)?[0],
            Mode::Tangent if theta.abs_upper() < POLE => widen(Interval::from_bounds(
                theta.lower().tan(),
                theta.upper().tan(),
            )),
            Mode::Tangent => return None,
        })))
    }

    /// Native inverse theta and its actual asin admission, before phi division.
    fn inverse_theta(&self, y: Interval) -> Option<(Interval, bool)> {
        let ratio = y.div(Interval::exact(self.scale[1]));
        Some(match self.mode {
            Mode::Sine { inverse_limit } => {
                let theta = asin(Interval::from_bounds(
                    ratio.lower().clamp(-1.0, 1.0),
                    ratio.upper().clamp(-1.0, 1.0),
                ))?;
                (theta, ratio.abs_upper() <= inverse_limit)
            },
            Mode::Tangent => (
                widen(Interval::from_bounds(
                    ratio.lower().atan(),
                    ratio.upper().atan(),
                )),
                true,
            ),
        })
    }

    fn width(&self, phi: Interval, theta: Interval) -> Option<Interval> {
        let cphi = sin_cos_bounds(phi)?[1];
        let ctheta = sin_cos_bounds(theta)?[1];
        let base = Interval::exact(self.scale[0]).mul(cphi);
        Some(match self.mode {
            Mode::Sine { .. } => base.div(ctheta),
            Mode::Tangent => base.mul(ctheta.mul(ctheta)),
        })
    }

    /// Keep native denominator, endpoint clamp and finite arithmetic duties
    /// separate from the open-latitude, single-longitude geometric bank.
    pub(in crate::crs) fn image(
        &self,
        direction: i32,
        input: [Interval; 4],
    ) -> Option<ProjectionImage> {
        if !finite([input[0], input[1]]) {
            return None;
        }
        let (phi, theta, native_domain) = if direction > 0 {
            if input[1].abs_upper() > POLE {
                return None;
            }
            (input[1], input[1].mul(Interval::exact(self.latitude)), true)
        } else {
            let (theta, admitted) = self.inverse_theta(input[1])?;
            (theta.div(Interval::exact(self.latitude)), theta, admitted)
        };
        let cphi = sin_cos_bounds(phi)?[1];
        let ctheta = sin_cos_bounds(theta)?[1];
        let x = if direction > 0 {
            let base = Interval::exact(self.scale[0]).mul(input[0]).mul(cphi);
            match self.mode {
                Mode::Sine { .. } => base.div(ctheta),
                Mode::Tangent => base.mul(ctheta.mul(ctheta)),
            }
        } else {
            let base = input[0].div(Interval::exact(self.scale[0]).mul(cphi));
            match self.mode {
                Mode::Sine { .. } => base.mul(ctheta),
                Mode::Tangent => base.div(ctheta.mul(ctheta)),
            }
        };
        let y = if direction > 0 {
            self.forward_y(phi)?
        } else {
            widen(phi)
        };
        let xy = [widen(x), y];
        let domain = native_domain
            && finite(xy)
            && (direction > 0 || !cphi.contains_zero())
            && (!matches!(self.mode, Mode::Sine { .. })
                || direction < 0
                || !ctheta.contains_zero())
            && (!matches!(self.mode, Mode::Tangent) || direction > 0 || !ctheta.contains_zero());
        let longitude = if direction > 0 { input[0] } else { xy[0] };
        let bank = domain
            && phi.abs_upper() < POLE
            && theta.abs_upper() < POLE
            && longitude.abs_upper() < std::f64::consts::PI;
        Some(ProjectionImage {
            xy,
            reversed: bank.then_some(false),
            domain_admitted: domain,
        })
    }

    /// Optional latitude-first restriction. Native inverse clamps retain their
    /// complete input rather than borrowing a formal inverse across a plateau.
    pub(in crate::crs) fn source_cover(
        &self,
        direction: i32,
        input: [Interval; 4],
        target: [Interval; 2],
    ) -> Option<[Interval; 2]> {
        if !finite([input[0], input[1]]) || !finite(target) {
            return None;
        }
        if direction > 0 {
            if input[1].abs_upper() > POLE {
                return None;
            }
            let (theta, _) = self.inverse_theta(widen(target[1]))?;
            let phi = widen(theta.div(Interval::exact(self.latitude)));
            let lower = phi.lower().max(input[1].lower());
            let upper = phi.upper().min(input[1].upper());
            if lower > upper {
                return Some([input[0], phi]);
            }
            let retained = Interval::from_bounds(lower, upper);
            let width = self.width(retained, retained.mul(Interval::exact(self.latitude)))?;
            let longitude = if width.contains_zero() {
                input[0]
            } else {
                widen(target[0]).div(width)
            };
            Some([widen(longitude), phi])
        } else {
            let phi = widen(target[1]);
            let theta = phi.mul(Interval::exact(self.latitude));
            if theta.abs_upper() >= POLE - super::latitude::ROUNDING {
                return Some([input[0], input[1]]);
            }
            let width = self.width(phi, theta)?;
            Some([widen(widen(target[0]).mul(width)), self.forward_y(phi)?])
        }
    }
}

fn finite(xy: [Interval; 2]) -> bool {
    xy.into_iter()
        .all(|axis| axis.lower().is_finite() && axis.upper().is_finite())
}
