//! Native latitude-radius cones with constructor-specific inverse profiles.
//!
//! Shared signed-radius/angle transport owns equidistant meridional and simple
//! linear/tangent conics. Actual radius equations and apex behavior stay distinct.

use super::conic::{angle, radius};
use super::latitude::{Latitude, POLE, ROUNDING, monotone_preimage, widen};
use super::{ProjectionImage, sin_cos_bounds};
use crate::geometry::interval::Interval;
use crate::geometry::same_topological_coordinate;

const PI: f64 = std::f64::consts::PI;

/// Constructor-owned signed angle scale, meridional intercept and radial origin.
#[derive(Clone, Copy)]
pub(in crate::crs) struct MeridionalCone {
    profile: RadiusProfile,
    parameters: [f64; 3],
}

/// Actual scalar radius and its native inverse endpoint behavior.
#[derive(Clone, Copy)]
enum RadiusProfile {
    /// c-M(phi), with the EQDC inverse's isolated apex-to-pole branch.
    Equidistant(Latitude),
    /// c-phi, with no special apex branch in the simple-conic callback.
    Linear,
    /// c+tan(sig-phi), native Murdoch II.
    Tangent { origin: f64 },
    /// scale*(intercept-tan(phi-origin)), native perspective conic.
    Perspective {
        origin: f64,
        intercept: f64,
        scale: f64,
    },
}

impl MeridionalCone {
    /// Admit actual spherical or captured directional meridional coefficients.
    pub(in crate::crs) fn capture(raw: proj_sys::GometryProjMeridionalCone) -> Option<Self> {
        let profile = match raw.radius_mode {
            0 => RadiusProfile::Equidistant(Latitude::capture(raw.latitude)?),
            1 => RadiusProfile::Linear,
            2 if raw.radius_parameters[0].is_finite() => RadiusProfile::Tangent {
                origin: raw.radius_parameters[0],
            },
            3 if raw.radius_parameters.into_iter().all(f64::is_finite)
                && raw.radius_parameters[2] != 0.0 =>
            {
                RadiusProfile::Perspective {
                    origin: raw.radius_parameters[0],
                    intercept: raw.radius_parameters[1],
                    scale: raw.radius_parameters[2],
                }
            },
            _ => return None,
        };
        (raw.parameters.into_iter().all(f64::is_finite) && raw.parameters[0] != 0.0).then_some(
            Self {
                profile,
                parameters: raw.parameters,
            },
        )
    }

    fn radial(&self, phi: Interval) -> Option<Interval> {
        Some(match self.profile {
            RadiusProfile::Equidistant(latitude) => {
                Interval::exact(self.parameters[1]).sub(latitude.range(1, phi)?)
            },
            RadiusProfile::Linear => Interval::exact(self.parameters[1]).sub(phi),
            RadiusProfile::Tangent { origin } => {
                Interval::exact(self.parameters[1]).add(tangent(Interval::exact(origin).sub(phi))?)
            },
            RadiusProfile::Perspective {
                origin,
                intercept,
                scale,
            } => Interval::exact(scale)
                .mul(Interval::exact(intercept).sub(tangent(phi.sub(Interval::exact(origin)))?)),
        })
    }

    fn inverse_latitude(&self, rho: Interval) -> Option<Interval> {
        Some(match self.profile {
            RadiusProfile::Equidistant(latitude) => {
                latitude.range(-1, Interval::exact(self.parameters[1]).sub(rho))?
            },
            RadiusProfile::Linear => Interval::exact(self.parameters[1]).sub(rho),
            RadiusProfile::Tangent { origin } => Interval::exact(origin)
                .sub(arctangent(rho.sub(Interval::exact(self.parameters[1])))),
            RadiusProfile::Perspective {
                origin,
                intercept,
                scale,
            } => arctangent(Interval::exact(intercept).sub(rho.div(Interval::exact(scale))))
                .add(Interval::exact(origin)),
        })
    }

    fn scalar_reversed(&self, direction: i32, phi: Interval, rho: Interval) -> Option<bool> {
        match self.profile {
            RadiusProfile::Equidistant(latitude) => latitude.reversed(
                direction,
                if direction > 0 {
                    phi
                } else {
                    Interval::exact(self.parameters[1]).sub(rho)
                },
            ),
            RadiusProfile::Linear => Some(false),
            RadiusProfile::Tangent { origin } => (direction < 0
                || Interval::exact(origin).sub(phi).abs_upper() < POLE)
                .then_some(false),
            RadiusProfile::Perspective { origin, scale, .. } => (direction < 0
                || phi.sub(Interval::exact(origin)).abs_upper() < POLE)
                .then_some(scale < 0.0),
        }
    }

    fn radial_preimage(&self, target: Interval, phi: Interval) -> Option<Interval> {
        match self.profile {
            RadiusProfile::Equidistant(latitude) => {
                latitude.preimage(1, Interval::exact(self.parameters[1]).sub(target), phi)
            },
            RadiusProfile::Linear => Some(widen(Interval::exact(self.parameters[1]).sub(target))),
            RadiusProfile::Tangent { origin }
                if Interval::exact(origin).sub(phi).abs_upper() >= POLE =>
            {
                Some(phi)
            },
            RadiusProfile::Perspective { origin, .. }
                if phi.sub(Interval::exact(origin)).abs_upper() >= POLE =>
            {
                Some(phi)
            },
            RadiusProfile::Tangent { .. } | RadiusProfile::Perspective { .. } => {
                let increasing =
                    matches!(self.profile, RadiusProfile::Perspective { scale, .. } if scale < 0.0);
                monotone_preimage(if increasing { target } else { target.neg() }, phi, |phi| {
                    self.radial(Interval::exact(phi))
                        .map(|value| if increasing { value } else { value.neg() })
                })
            },
        }
    }

    fn plane(&self, longitude: Interval, rho: Interval) -> Option<[Interval; 2]> {
        let [sine, cosine] = sin_cos_bounds(longitude.mul(Interval::exact(self.parameters[0])))?;
        Some(
            [
                rho.mul(sine),
                Interval::exact(self.parameters[2]).sub(rho.mul(cosine)),
            ]
            .map(widen),
        )
    }

    /// Actual inverse's unsigned radius and signed angular branch.
    fn inverse(&self, input: [Interval; 2]) -> (Interval, Option<Interval>) {
        let [n, _, origin] = self.parameters;
        let y = Interval::exact(origin).sub(input[1]);
        let rho = radius(input[0], y);
        let sign = Interval::exact(n.signum());
        let longitude =
            angle(input[0].mul(sign), y.mul(sign)).map(|value| value.div(Interval::exact(n)));
        (rho, longitude)
    }

    /// Finite-success enclosure, with complete-domain and common-bank facts separate.
    pub(in crate::crs) fn image(
        &self,
        direction: i32,
        input: [Interval; 4],
    ) -> Option<ProjectionImage> {
        let input = [input[0], input[1]];
        if !finite(input) {
            return None;
        }
        if direction > 0 {
            if input[1].abs_upper() > POLE {
                return None;
            }
            let rho = self.radial(input[1])?;
            let xy = self.plane(input[0], rho)?;
            let domain = finite(xy);
            let bank = domain
                && !rho.contains_zero()
                && input[1].abs_upper() < POLE
                && input[0].abs_upper() < PI
                && input[0]
                    .mul(Interval::exact(self.parameters[0]))
                    .abs_upper()
                    < PI;
            let reversed = self.scalar_reversed(1, input[1], rho).map(|latitude| {
                latitude ^ (rho.lower().is_sign_negative() != self.parameters[0].is_sign_negative())
            });
            return Some(ProjectionImage {
                xy,
                reversed: reversed.filter(|_| bank),
                domain_admitted: domain,
            });
        }
        // Native execution chooses this branch before evaluating pj_inv_mlfn.
        if matches!(self.profile, RadiusProfile::Equidistant(_))
            && input[0].lower() == 0.0
            && input[0].upper() == 0.0
            && same_topological_coordinate(input[1].lower(), self.parameters[2])
            && same_topological_coordinate(input[1].upper(), self.parameters[2])
        {
            return Some(ProjectionImage {
                xy: [
                    Interval::exact(0.0),
                    Interval::exact(POLE.copysign(self.parameters[0])),
                ],
                reversed: None,
                domain_admitted: true,
            });
        }
        let (rho, longitude) = self.inverse(input);
        let signed_rho = rho.mul(Interval::exact(self.parameters[0].signum()));
        let mut phi = self.inverse_latitude(signed_rho)?;
        if rho.contains_zero() && matches!(self.profile, RadiusProfile::Equidistant(_)) {
            let pole = POLE.copysign(self.parameters[0]);
            phi = Interval::from_bounds(phi.lower().min(pole), phi.upper().max(pole));
        }
        let angular_bank = longitude.is_some();
        let longitude = longitude.unwrap_or_else(|| {
            Interval::from_bounds(
                -PI / self.parameters[0].abs(),
                PI / self.parameters[0].abs(),
            )
        });
        let xy = [longitude, phi];
        let domain = finite(xy) && phi.abs_upper() <= POLE;
        let bank = domain
            && angular_bank
            && rho.lower() > 0.0
            && longitude.abs_upper() < PI
            && phi.abs_upper() < POLE;
        Some(ProjectionImage {
            xy,
            reversed: self.scalar_reversed(-1, phi, signed_rho).filter(|_| bank),
            domain_admitted: domain,
        })
    }

    /// Reverse the actual directional scalar; retain input at apex, cuts or folds.
    pub(in crate::crs) fn source_cover(
        &self,
        direction: i32,
        input: [Interval; 4],
        target: [Interval; 2],
    ) -> Option<[Interval; 2]> {
        let source = [input[0], input[1]];
        if !finite(source) || !finite(target) {
            return None;
        }
        if direction > 0 {
            if input[1].abs_upper() > POLE {
                return None;
            }
            let rho = self.radial(input[1])?;
            if rho.contains_zero()
                || input[0]
                    .mul(Interval::exact(self.parameters[0]))
                    .abs_upper()
                    >= PI
            {
                return Some(source);
            }
            let allowance = 16.0 * ROUNDING * (1.0 + rho.abs_upper() + self.parameters[2].abs());
            if !allowance.is_finite() {
                return Some(source);
            }
            let target =
                target.map(|value| value.add(Interval::from_bounds(-allowance, allowance)));
            let sign = Interval::exact(if rho.lower() > 0.0 { 1.0 } else { -1.0 });
            let y = Interval::exact(self.parameters[2]).sub(target[1]);
            let Some(longitude) = angle(target[0].mul(sign), y.mul(sign)) else {
                return Some(source);
            };
            let target_radius = radius(target[0], y).mul(sign);
            Some([
                widen(longitude.div(Interval::exact(self.parameters[0]))),
                self.radial_preimage(target_radius, input[1])?,
            ])
        } else {
            let (rho, _) = self.inverse(source);
            if rho.contains_zero()
                || target[0]
                    .mul(Interval::exact(self.parameters[0]))
                    .abs_upper()
                    >= PI
            {
                return Some(source);
            }
            let rho = match self.profile {
                RadiusProfile::Equidistant(latitude) => {
                    let meridional = Interval::exact(self.parameters[1])
                        .sub(rho.mul(Interval::exact(self.parameters[0].signum())));
                    Interval::exact(self.parameters[1])
                        .sub(latitude.preimage(-1, target[1], meridional)?)
                },
                RadiusProfile::Linear => self.radial(widen(target[1]))?,
                RadiusProfile::Tangent { .. } | RadiusProfile::Perspective { .. } => {
                    let increasing = matches!(self.profile, RadiusProfile::Perspective { scale, .. } if scale < 0.0);
                    let input = rho.mul(Interval::exact(self.parameters[0].signum()));
                    monotone_preimage(
                        if increasing {
                            target[1]
                        } else {
                            target[1].neg()
                        },
                        input,
                        |rho| {
                            self.inverse_latitude(Interval::exact(rho))
                                .map(|phi| if increasing { phi } else { phi.neg() })
                        },
                    )?
                },
            };
            // The native inverse chooses radius sign from n, independently of
            // any forward branch that could have reached this plane coordinate.
            if rho.contains_zero()
                || rho.lower().is_sign_negative() != self.parameters[0].is_sign_negative()
            {
                return Some(source);
            }
            self.plane(widen(target[0]), rho)
        }
    }

    /// Compatibility of already-regular uses, including one scalar latitude bank.
    pub(in crate::crs) fn common_bank(&self, direction: i32, input: [Interval; 4]) -> bool {
        if direction > 0 {
            input[0].abs_upper() < PI
                && input[0]
                    .mul(Interval::exact(self.parameters[0]))
                    .abs_upper()
                    < PI
                && self
                    .radial(input[1])
                    .and_then(|rho| self.scalar_reversed(1, input[1], rho))
                    .is_some()
        } else {
            let (rho, _) = self.inverse([input[0], input[1]]);
            let rho = rho.mul(Interval::exact(self.parameters[0].signum()));
            self.inverse_latitude(rho)
                .and_then(|phi| self.scalar_reversed(-1, phi, rho))
                .is_some()
        }
    }
}

fn finite(value: [Interval; 2]) -> bool {
    value
        .into_iter()
        .all(|axis| axis.lower().is_finite() && axis.upper().is_finite())
}

fn tangent(value: Interval) -> Option<Interval> {
    let [sine, cosine] = sin_cos_bounds(value)?;
    (!cosine.contains_zero()).then(|| widen(sine.div(cosine)))
}

fn arctangent(value: Interval) -> Interval {
    widen(Interval::from_bounds(
        value.lower().atan(),
        value.upper().atan(),
    ))
}
