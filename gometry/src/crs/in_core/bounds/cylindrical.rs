//! Separable longitude and latitude-channel facts of native cylindrical constructors.

use super::ProjectionImage;
use super::latitude::{Latitude, POLE, ROUNDING, monotone_preimage, widen};
use crate::geometry::interval::Interval;

/// Positive native longitude scale, directional latitude channel and framing.
#[derive(Clone, Copy)]
pub(in crate::crs) struct Cylindrical {
    longitude: f64,
    latitude: Latitude,
    origin: f64,
    /// Native forward scalar multiplier and divisor, before subtracting origin.
    factors: [f64; 2],
    ordinate: Ordinate,
}

/// Raw affine channels of the captured identity-latitude cylindrical kernel.
///
/// Forward Y multiplies, divides, then subtracts its origin. Inverse Y adds
/// that origin, multiplies by the divisor, then divides by the multiplier.
/// Native preparation/finalization and rounded coordinate evaluation are separate.
pub(in crate::crs) struct AffineChannels {
    /// Forward raw X multiplier; inverse raw X divides by this captured value.
    pub(in crate::crs) longitude_scale: f64,
    /// Forward raw latitude numerator, applied before the divisor.
    pub(in crate::crs) latitude_multiplier: f64,
    /// Forward raw latitude denominator; inverse multiplies by this value first.
    pub(in crate::crs) latitude_divisor: f64,
    /// Raw Y origin subtracted forward and added before inverse scaling.
    pub(in crate::crs) latitude_origin: f64,
}

/// Actual latitude channel and its inverse endpoint handling.
#[derive(Clone, Copy)]
enum Ordinate {
    /// Native angular or meridional-distance scalar.
    Latitude,
    /// Normalized analytic q with plain-asin inverse.
    Authalic,
    /// Native spherical sine with its captured endpoint excess allowance.
    Sine { tolerance: f64 },
    /// Central cylindrical tangent with its native pole collar.
    Central { pole_tolerance: f64 },
    /// Miller's logarithmic forward and saturating exponential inverse.
    Miller,
    /// Gall's half-angle tangent and independently rounded inverse multipliers.
    Gall { latitude: f64, longitude: f64 },
}

impl Cylindrical {
    /// Lend linear channels only when the actual latitude algorithm is identity.
    ///
    /// This is an algebraic kernel relation, not a domain, numerical-success or
    /// independent-field loan. Native frames and longitude guards remain with
    /// the held stage walk.
    pub(in crate::crs) fn affine_channels(&self) -> Option<AffineChannels> {
        (matches!(self.ordinate, Ordinate::Latitude) && matches!(self.latitude, Latitude::Identity))
            .then_some(AffineChannels {
                longitude_scale: self.longitude,
                latitude_multiplier: self.factors[0],
                latitude_divisor: self.factors[1],
                latitude_origin: self.origin,
            })
    }

    /// Decode the actual callback's positive scales and directional scalar profile.
    pub(in crate::crs) fn capture(raw: proj_sys::GometryProjCylindrical) -> Option<Self> {
        let ordinate = match raw.latitude_mode {
            0 => Ordinate::Latitude,
            1 => Ordinate::Authalic,
            2 if raw.inverse_tolerance.is_finite() && raw.inverse_tolerance >= 0.0 => {
                Ordinate::Sine {
                    tolerance: raw.inverse_tolerance,
                }
            },
            3 if raw.inverse_tolerance.is_finite() && raw.inverse_tolerance >= 0.0 => {
                Ordinate::Central {
                    pole_tolerance: raw.inverse_tolerance,
                }
            },
            4 => Ordinate::Miller,
            5 if [
                raw.inverse_latitude_multiplier,
                raw.inverse_longitude_multiplier,
            ]
            .into_iter()
            .all(|value| value.is_finite() && value > 0.0) =>
            {
                Ordinate::Gall {
                    latitude: raw.inverse_latitude_multiplier,
                    longitude: raw.inverse_longitude_multiplier,
                }
            },
            _ => return None,
        };
        (raw.longitude_scale.is_finite()
            && raw.longitude_scale > 0.0
            && raw.latitude_origin.is_finite()
            && [raw.latitude_multiplier, raw.latitude_divisor]
                .into_iter()
                .all(|value| value.is_finite() && value > 0.0))
        .then_some(Self {
            longitude: raw.longitude_scale,
            latitude: Latitude::capture(raw.latitude)?,
            origin: raw.latitude_origin,
            factors: [raw.latitude_multiplier, raw.latitude_divisor],
            ordinate,
        })
    }

    fn scalar_range(&self, direction: i32, input: Interval) -> Option<Interval> {
        match self.ordinate {
            Ordinate::Latitude => self.latitude.range(direction, input),
            Ordinate::Authalic | Ordinate::Sine { .. } => {
                self.latitude.ordinate_range(direction, input)
            },
            Ordinate::Central { .. } | Ordinate::Miller | Ordinate::Gall { .. } => {
                let low = self.elementary_point(direction, input.lower());
                let high = self.elementary_point(direction, input.upper());
                Some(widen(Interval::from_bounds(low.lower(), high.upper())))
            },
        }
    }

    fn scalar_preimage(
        &self,
        direction: i32,
        target: Interval,
        input: Interval,
    ) -> Option<Interval> {
        match self.ordinate {
            Ordinate::Latitude => self.latitude.preimage(direction, target, input),
            Ordinate::Authalic | Ordinate::Sine { .. } => {
                self.latitude.ordinate_preimage(direction, target, input)
            },
            Ordinate::Central { .. } | Ordinate::Miller | Ordinate::Gall { .. } => {
                monotone_preimage(target, input, |value| {
                    Some(self.elementary_point(direction, value))
                })
            },
        }
    }

    /// Endpoint arithmetic of the captured monotone scalar, never a position executor.
    fn elementary_point(&self, direction: i32, value: f64) -> Interval {
        let scalar = match self.ordinate {
            Ordinate::Central { .. } => {
                if direction > 0 {
                    value.tan()
                } else {
                    value.atan()
                }
            },
            Ordinate::Miller => {
                if direction > 0 {
                    (std::f64::consts::FRAC_PI_4 + value * 0.4).tan().ln() * 1.25
                } else {
                    2.5 * ((value * 0.8).exp().atan() - std::f64::consts::FRAC_PI_4)
                }
            },
            Ordinate::Gall { .. } => {
                if direction > 0 {
                    (value * 0.5).tan()
                } else {
                    2.0 * value.atan()
                }
            },
            Ordinate::Latitude | Ordinate::Authalic | Ordinate::Sine { .. } => {
                unreachable!("auxiliary latitude has its own scalar owner")
            },
        };
        widen(Interval::exact(scalar))
    }

    /// Undo the forward scalar's ordered native multiplier/divisor.
    fn undo_forward(&self, input: Interval) -> Interval {
        input
            .add(Interval::exact(self.origin))
            .mul(Interval::exact(self.factors[1]))
            .div(Interval::exact(self.factors[0]))
    }

    /// Preserve the actual inverse's independently rounded multiplier.
    fn prepare_inverse(&self, input: Interval) -> Interval {
        if let Ordinate::Gall { latitude, .. } = self.ordinate {
            input
                .add(Interval::exact(self.origin))
                .mul(Interval::exact(latitude))
        } else {
            self.undo_forward(input)
        }
    }

    fn finish_forward(&self, input: Interval) -> Interval {
        input
            .mul(Interval::exact(self.factors[0]))
            .div(Interval::exact(self.factors[1]))
            .sub(Interval::exact(self.origin))
    }

    /// Compose directional scalar algorithms without equating native finite
    /// domain with one literal longitude/latitude bank.
    pub(in crate::crs) fn image(
        &self,
        direction: i32,
        input: [Interval; 4],
    ) -> Option<ProjectionImage> {
        if !input[..2]
            .iter()
            .all(|value| value.lower().is_finite() && value.upper().is_finite())
        {
            return None;
        }
        let (xy, scalar_domain) = if direction > 0 {
            if input[1].abs_upper() > POLE {
                return None;
            }
            (
                [
                    widen(input[0].mul(Interval::exact(self.longitude))),
                    widen(self.finish_forward(self.scalar_range(1, input[1])?)),
                ],
                match self.ordinate {
                    Ordinate::Central { pole_tolerance } => {
                        input[1].abs_upper() < POLE - pole_tolerance - ROUNDING
                    },
                    Ordinate::Latitude
                    | Ordinate::Authalic
                    | Ordinate::Sine { .. }
                    | Ordinate::Miller
                    | Ordinate::Gall { .. } => true,
                },
            )
        } else {
            let argument = self.prepare_inverse(input[1]);
            let (argument, domain) = match self.ordinate {
                Ordinate::Latitude => (argument, true),
                Ordinate::Authalic => (
                    clipped(argument),
                    argument.abs_upper() <= 1.0 - ROUNDING
                        // The actual callback forms 2*y before multiplying by k0.
                        && input[1].add(Interval::exact(self.origin)).abs_upper()
                            <= f64::MAX * 0.5,
                ),
                Ordinate::Sine { tolerance } => (
                    clipped(argument),
                    argument.abs_upper() <= 1.0 + tolerance - ROUNDING,
                ),
                Ordinate::Central { .. } | Ordinate::Miller | Ordinate::Gall { .. } => {
                    (argument, true)
                },
            };
            let mut phi = self.scalar_range(-1, argument)?;
            if matches!(
                self.ordinate,
                Ordinate::Authalic | Ordinate::Sine { .. } | Ordinate::Central { .. }
            ) {
                phi = Interval::from_bounds(phi.lower().max(-POLE), phi.upper().min(POLE));
            }
            (
                [
                    widen(if let Ordinate::Gall { longitude, .. } = self.ordinate {
                        input[0].mul(Interval::exact(longitude))
                    } else {
                        input[0].div(Interval::exact(self.longitude))
                    }),
                    phi,
                ],
                domain,
            )
        };
        let geographic = if direction > 0 {
            [input[0], input[1]]
        } else {
            xy
        };
        let admitted = scalar_domain
            && xy
                .iter()
                .all(|axis| axis.lower().is_finite() && axis.upper().is_finite())
            && geographic[1].abs_upper() <= POLE;
        let regular = admitted
            && geographic[0].abs_upper() < std::f64::consts::PI
            && geographic[1].abs_upper() < POLE;
        let scalar_reversed = self.scalar_reversed(direction, input[1]);
        Some(ProjectionImage {
            xy,
            reversed: scalar_reversed.filter(|_| regular),
            domain_admitted: admitted,
        })
    }

    fn scalar_reversed(&self, direction: i32, input: Interval) -> Option<bool> {
        if matches!(self.ordinate, Ordinate::Latitude | Ordinate::Authalic) {
            let argument = if direction > 0 {
                input
            } else {
                let argument = self.prepare_inverse(input);
                if matches!(self.ordinate, Ordinate::Authalic) {
                    super::latitude::asin(clipped(argument))?
                } else {
                    argument
                }
            };
            self.latitude.reversed(direction, argument)
        } else {
            Some(false)
        }
    }

    /// Scalar order across already admitted pieces, independent of gap domain.
    pub(in crate::crs) fn common_bank(&self, direction: i32, input: [Interval; 4]) -> bool {
        self.scalar_reversed(direction, input[1]) == Some(false)
    }

    /// Invert only the captured scalar directional relation and its rounding.
    pub(in crate::crs) fn source_cover(
        &self,
        direction: i32,
        input: [Interval; 4],
        target: [Interval; 2],
    ) -> Option<[Interval; 2]> {
        if !input[..2]
            .iter()
            .chain(&target)
            .all(|value| value.lower().is_finite() && value.upper().is_finite())
            || direction > 0 && input[1].abs_upper() > POLE
        {
            return None;
        }
        let (longitude, latitude) = if direction > 0 {
            (
                widen(target[0]).div(Interval::exact(self.longitude)),
                self.scalar_preimage(1, self.undo_forward(widen(target[1])), input[1])?,
            )
        } else {
            let prepared = self.prepare_inverse(input[1]);
            let prepared = if matches!(self.ordinate, Ordinate::Authalic | Ordinate::Sine { .. }) {
                clipped(prepared)
            } else {
                prepared
            };
            let mut ordinate = self.scalar_preimage(-1, target[1], prepared)?;
            if let Ordinate::Sine { tolerance } = self.ordinate {
                if target[1].lower() <= -POLE {
                    ordinate = Interval::from_bounds(
                        ordinate.lower().min(-1.0 - tolerance - ROUNDING),
                        ordinate.upper(),
                    );
                }
                if target[1].upper() >= POLE {
                    ordinate = Interval::from_bounds(
                        ordinate.lower(),
                        ordinate.upper().max(1.0 + tolerance + ROUNDING),
                    );
                }
            }
            (
                if let Ordinate::Gall { longitude, .. } = self.ordinate {
                    widen(target[0]).div(Interval::exact(longitude))
                } else {
                    widen(target[0]).mul(Interval::exact(self.longitude))
                },
                if let Ordinate::Gall { latitude, .. } = self.ordinate {
                    ordinate
                        .div(Interval::exact(latitude))
                        .sub(Interval::exact(self.origin))
                } else {
                    self.finish_forward(ordinate)
                },
            )
        };
        Some([widen(longitude), widen(latitude)])
    }
}

const fn clipped(value: Interval) -> Interval {
    Interval::from_bounds(
        value.lower().clamp(-1.0, 1.0),
        value.upper().clamp(-1.0, 1.0),
    )
}
