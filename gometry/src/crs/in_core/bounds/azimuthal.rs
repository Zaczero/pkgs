//! Spherical/authalic radial-map facts with actual azimuthal execution guards.
//!
//! The equal-area radial relation is shared. Native collar/snap profiles and
//! the fixed stable one-puncture profile remain distinct from its topology.

use super::conic::{angle, radius};
use super::latitude::{Latitude, POLE, ROUNDING, asin, widen};
use super::{ProjectionImage, sin_cos_bounds};
use crate::geometry::interval::Interval;

const PI: f64 = std::f64::consts::PI;
// Angular cover for native inverse evaluation and its retained finite series.
const INVERSE_ALLOWANCE: f64 = 2e-10;

/// Actual native azimuthal aspect, not inferred from a nearly equal input.
#[derive(Clone, Copy, PartialEq)]
pub(in crate::crs) enum Aspect {
    /// Constructor-selected north-polar radial formula.
    North,
    /// Constructor-selected south-polar radial formula.
    South,
    /// Constructor-selected equatorial formula, including its centre branch.
    Equatorial,
    /// Constructor-selected oblique formula and its captured centre vector.
    Oblique,
}

/// Excluded native collar or the fixed stable single-point guard.
#[derive(Clone, Copy, PartialEq)]
pub(in crate::crs) enum Guard {
    /// Positive native lower bound on one plus the auxiliary-sphere dot product.
    Dot(f64),
    /// Native excluded angular band around the configured opposite latitude.
    Polar { latitude: f64, tolerance: f64 },
    /// Fixed stable executor's physical antipode, without a numerical collar.
    Point { latitude: f64 },
}

/// Constructor-backed spherical radial relation and its numerical profile.
#[derive(Clone, Copy, PartialEq)]
pub(in crate::crs) struct Azimuthal {
    /// Actual directional geodetic/auxiliary-latitude algorithms, in radians.
    pub(in crate::crs) latitude: Latitude,
    /// Actual constructor mode; near-special modes retain their native choice.
    pub(in crate::crs) aspect: Aspect,
    /// Captured auxiliary-sphere sine at the effective centre.
    pub(in crate::crs) sin_center: f64,
    /// Captured nonnegative auxiliary-sphere cosine at the effective centre.
    pub(in crate::crs) cos_center: f64,
    /// Positive X/Y multipliers from normalized radius-two coordinates.
    pub(in crate::crs) scale: [f64; 2],
    /// Actual complete forward exclusion, distinct from a source's membership.
    pub(in crate::crs) guard: Guard,
    /// Configured geodetic centre latitude returned by the actual inverse snap.
    pub(in crate::crs) center_latitude: f64,
    /// Native inverse centre threshold in normalized radial coordinates.
    pub(in crate::crs) snap: f64,
    /// Native polar forward zeroing threshold as normalized squared radius.
    pub(in crate::crs) radial_floor: f64,
}

/// Radial inverse relation before any directional auxiliary-latitude algorithm.
struct RadialInverse {
    longitude: Interval,
    latitude: Interval,
    admitted: bool,
    center_possible: bool,
}

impl Azimuthal {
    /// Decode copied parameters issued by the matching native callback owner.
    pub(in crate::crs) fn capture(raw: proj_sys::GometryProjAzimuthal) -> Option<Self> {
        let aspect = match raw.mode {
            0 => Aspect::North,
            1 => Aspect::South,
            2 => Aspect::Equatorial,
            3 => Aspect::Oblique,
            _ => return None,
        };
        if !raw.scale.into_iter().all(|v| v.is_finite() && v > 0.0)
            || ![
                raw.sin_center,
                raw.cos_center,
                raw.threshold,
                raw.polar_latitude,
                raw.snap,
                raw.radial_floor,
            ]
            .into_iter()
            .all(f64::is_finite)
            || raw.threshold <= 0.0
            || raw.radial_floor < 0.0
            || raw.snap < 0.0
            || raw.cos_center < 0.0
        {
            return None;
        }
        let guard = match aspect {
            Aspect::North | Aspect::South => Guard::Polar {
                latitude: raw.polar_latitude,
                tolerance: raw.threshold,
            },
            Aspect::Equatorial | Aspect::Oblique => Guard::Dot(raw.threshold),
        };
        Some(Self {
            latitude: Latitude::capture(raw.latitude)?,
            aspect,
            sin_center: raw.sin_center,
            cos_center: raw.cos_center,
            scale: raw.scale,
            guard,
            center_latitude: if raw.latitude.kind == 0 && matches!(aspect, Aspect::Equatorial) {
                0.0
            } else {
                raw.polar_latitude
            },
            snap: raw.snap,
            radial_floor: raw.radial_floor,
        })
    }

    /// Complete native guard expression: positive is admitted; zero is excluded.
    /// This is a primitive cap/point relation, never selected-source membership.
    pub(in crate::crs) fn guard_range(&self, input: [Interval; 2]) -> Option<Interval> {
        if input[1].abs_upper() > POLE {
            return None;
        }
        match self.guard {
            Guard::Dot(threshold) => {
                let beta = self.latitude.range(1, input[1])?;
                let [sb, cb] = sin_cos_bounds(beta)?;
                let cl = sin_cos_bounds(input[0])?[1];
                Some(widen(
                    Interval::exact(1.0 - threshold)
                        .add(sb.mul(Interval::exact(self.sin_center)))
                        .add(cb.mul(cl).mul(Interval::exact(self.cos_center))),
                ))
            },
            Guard::Polar {
                latitude,
                tolerance,
            } => {
                let value = input[1].add(Interval::exact(latitude));
                let low = if value.contains_zero() {
                    0.0
                } else {
                    value.lower().abs().min(value.upper().abs())
                };
                Some(widen(Interval::from_bounds(
                    low - tolerance,
                    value.abs_upper() - tolerance,
                )))
            },
            Guard::Point { latitude } => {
                // The fixed stable profile rejects its actual configured
                // antipode, independently of the auxiliary-latitude series.
                let dphi = input[1].add(Interval::exact(latitude));
                let first = ((input[0].lower() - PI) / std::f64::consts::TAU).ceil();
                let last = ((input[0].upper() - PI) / std::f64::consts::TAU).floor();
                let polar = matches!(self.aspect, Aspect::North | Aspect::South);
                if !dphi.contains_zero() || !polar && first > last {
                    Some(Interval::exact(1.0))
                } else {
                    Some(Interval::from_bounds(-1.0, 1.0))
                }
            },
        }
    }

    fn beta(&self, latitude: Interval) -> Option<Interval> {
        if latitude.abs_upper() > POLE {
            return None;
        }
        let value = self.latitude.range(1, latitude)?;
        Some(Interval::from_bounds(
            value.lower().max(-POLE),
            value.upper().min(POLE),
        ))
    }

    fn forward(&self, input: [Interval; 2]) -> Option<[Interval; 2]> {
        let beta = self.beta(input[1])?;
        self.forward_radial([input[0], beta])
    }

    /// Spherical radial relation, with auxiliary conversion owned by its caller.
    fn forward_radial(&self, input: [Interval; 2]) -> Option<[Interval; 2]> {
        let [sb, cb] = sin_cos_bounds(input[1])?;
        let [sl, cl] = sin_cos_bounds(input[0])?;
        let xy = match self.aspect {
            Aspect::North | Aspect::South => {
                let sign = self.sin_center;
                let squared = Interval::exact(2.0)
                    .mul(Interval::exact(1.0).sub(sb.mul(Interval::exact(sign))));
                let r = Interval::from_bounds(squared.lower().max(0.0), squared.upper().max(0.0))
                    .sqrt();
                [r.mul(sl), r.mul(cl).mul(Interval::exact(-sign))]
            },
            Aspect::Equatorial | Aspect::Oblique => {
                let d = Interval::exact(1.0)
                    .add(sb.mul(Interval::exact(self.sin_center)))
                    .add(cb.mul(cl).mul(Interval::exact(self.cos_center)));
                if d.lower() <= 0.0 {
                    return None;
                }
                let r = Interval::exact(2.0).div(d).sqrt();
                [
                    r.mul(cb).mul(sl),
                    r.mul(
                        Interval::exact(self.cos_center)
                            .mul(sb)
                            .sub(Interval::exact(self.sin_center).mul(cb).mul(cl)),
                    ),
                ]
            },
        };
        let [x, y] = xy;
        let [x_scale, y_scale] = self.scale;
        Some([
            widen(x.mul(Interval::exact(x_scale))),
            widen(y.mul(Interval::exact(y_scale))),
        ])
    }

    /// A cap enclosing a complete radial rectangle, including its origin.
    fn inverse_radial(&self, input: [Interval; 2]) -> Option<RadialInverse> {
        let x = input[0].div(Interval::exact(self.scale[0]));
        let y = input[1].div(Interval::exact(self.scale[1]));
        let rho = radius(x, y);
        if !rho.upper().is_finite() || rho.upper() >= 2.0 - ROUNDING {
            return None;
        }
        let c = widen(Interval::from_bounds(
            2.0 * (rho.lower().max(0.0) * 0.5).asin(),
            2.0 * (rho.upper() * 0.5).asin(),
        ));
        let center = self.sin_center.atan2(self.cos_center);
        let cap = Interval::from_bounds(
            (center - c.upper()).max(-POLE),
            (center + c.upper()).min(POLE),
        );
        let (longitude, beta, admitted) = match self.aspect {
            Aspect::North => (
                angle(x, y.neg()),
                Interval::from_bounds(POLE - c.upper(), POLE - c.lower()),
                true,
            ),
            Aspect::South => (
                angle(x, y),
                Interval::from_bounds(-POLE + c.lower(), -POLE + c.upper()),
                true,
            ),
            Aspect::Equatorial | Aspect::Oblique => {
                // Cancel the common rho analytically, retaining a bounded
                // relation at the represented centre instead of dividing 0/0.
                let squared = rho.mul(rho);
                let cosine = Interval::exact(1.0).sub(squared.mul(Interval::exact(0.5)));
                let sine_over_rho = Interval::exact(1.0)
                    .sub(squared.mul(Interval::exact(0.25)))
                    .sqrt();
                let sine = Interval::exact(self.sin_center);
                let slope = sine_over_rho.mul(Interval::exact(self.cos_center));
                let mut ab = cosine.mul(sine).add(y.mul(slope));
                if ab.abs_upper() >= 1.0 - ROUNDING && self.sin_center != 0.0 {
                    // The independent terms above can pair y at its poleward
                    // edge with rho at the origin. Complete the square at that
                    // edge p: ab = tangent - sine * (x² + (y-p)²) / 2. Thus
                    // the tangent bounds the upper endpoint in the north and
                    // the lower in the south, without assuming monotonicity.
                    let north = self.sin_center > 0.0;
                    let p = Interval::exact(if north { y.upper() } else { y.lower() });
                    let tangent = widen(
                        Interval::exact(1.0)
                            .add(p.mul(p).mul(Interval::exact(0.5)))
                            .mul(sine)
                            .add(y.mul(slope.sub(p.mul(sine)))),
                    );
                    ab = if north {
                        Interval::from_bounds(ab.lower(), ab.upper().min(tangent.upper()))
                    } else {
                        Interval::from_bounds(ab.lower().max(tangent.lower()), ab.upper())
                    };
                }
                let beta = asin(ab).unwrap_or(cap);
                let mut longitude = angle(
                    x.mul(sine_over_rho),
                    cosine
                        .mul(Interval::exact(self.cos_center))
                        .sub(y.mul(sine_over_rho).mul(Interval::exact(self.sin_center))),
                )
                .or_else(|| {
                    (c.upper() < POLE && cap.abs_upper() < POLE).then(|| {
                        let spread = (c.upper().sin() / self.cos_center).min(1.0).asin();
                        widen(Interval::from_bounds(-spread, spread))
                    })
                });
                if rho.lower() <= self.snap + ROUNDING {
                    let snapped = if matches!(self.latitude, Latitude::Identity)
                        && matches!(self.aspect, Aspect::Oblique)
                    {
                        angle(
                            x.mul(sine_over_rho).mul(Interval::exact(self.cos_center)),
                            cosine.sub(Interval::exact(self.sin_center * self.sin_center)),
                        )
                    } else {
                        Some(Interval::exact(0.0))
                    };
                    longitude = longitude.zip(snapped).map(|(a, b)| {
                        Interval::from_bounds(a.lower().min(b.lower()), a.upper().max(b.upper()))
                    });
                }
                // Native nonpolar inverse calls plain asin; fixed execution
                // explicitly admits and clamps its own small overshoot.
                let allowance = if matches!(self.guard, Guard::Point { .. }) {
                    1e-12
                } else {
                    -ROUNDING
                };
                let admitted = rho.upper() < self.snap
                    || ab.lower() >= -1.0 - allowance && ab.upper() <= 1.0 + allowance;
                (longitude, beta, admitted)
            },
        };
        let longitude = longitude.unwrap_or(Interval::from_bounds(-PI, PI));
        Some(RadialInverse {
            longitude,
            latitude: beta,
            admitted,
            center_possible: rho.lower() <= self.snap + ROUNDING,
        })
    }

    /// The actual inverse latitude programme and its centre branch.
    fn inverse(&self, input: [Interval; 2]) -> Option<([Interval; 2], bool, bool)> {
        let radial = self.inverse_radial(input)?;
        let RadialInverse {
            longitude,
            latitude: beta,
            admitted,
            center_possible,
        } = radial;
        let phi = self.latitude.range(-1, beta)?;
        let margin = INVERSE_ALLOWANCE + self.snap;
        let mut phi = Interval::from_bounds(
            (phi.lower() - margin).max(-POLE),
            (phi.upper() + margin).min(POLE),
        );
        if center_possible {
            phi = Interval::from_bounds(
                phi.lower().min(self.center_latitude),
                phi.upper().max(self.center_latitude),
            );
        }
        let regular = admitted
            && self.latitude.reversed(-1, beta) == Some(false)
            && longitude.abs_upper() < PI
            && phi.abs_upper() < POLE
            && beta.abs_upper() < POLE - INVERSE_ALLOWANCE;
        Some(([longitude, phi], admitted, regular))
    }

    /// Outer finite-success image and independent domain/literal-bank facts.
    pub(in crate::crs) fn common_bank(&self, direction: i32, input: [Interval; 4]) -> bool {
        let latitude = if direction > 0 {
            input[1]
        } else {
            let Some(radial) = self.inverse_radial([input[0], input[1]]) else {
                return false;
            };
            radial.latitude
        };
        self.latitude.reversed(direction, latitude) == Some(false)
    }

    /// Outer finite-success image and independent domain/literal-bank facts.
    pub(in crate::crs) fn image(
        &self,
        direction: i32,
        input: [Interval; 4],
    ) -> Option<ProjectionImage> {
        if !input[..2]
            .iter()
            .all(|v| v.lower().is_finite() && v.upper().is_finite())
        {
            return None;
        }
        let input = [input[0], input[1]];
        if direction > 0 {
            let domain = self.guard_range(input)?.lower() > 0.0;
            let xy = if domain {
                self.forward(input)?
            } else {
                // Bound native finite successes using the actual denominator
                // collar, not the ideal disk alone near its ill-conditioned rim.
                let limit = match self.guard {
                    Guard::Dot(t) => 2.0 * (2.0 / t).sqrt(),
                    Guard::Polar { .. } => 4.0,
                    Guard::Point { .. } => return None,
                };
                self.scale
                    .map(|scale| widen(Interval::from_bounds(-limit * scale, limit * scale)))
            };
            let regular = domain
                && input[0].abs_upper() < PI
                && input[1].abs_upper() < POLE
                && self.latitude.reversed(1, input[1]) == Some(false);
            Some(ProjectionImage {
                xy,
                reversed: regular.then_some(false),
                domain_admitted: domain,
            })
        } else if let Some((xy, admitted, regular)) = self.inverse(input) {
            Some(ProjectionImage {
                xy,
                reversed: regular.then_some(false),
                domain_admitted: admitted,
            })
        } else {
            let latitude = if matches!(self.latitude, Latitude::AuthalicNewton { .. }) {
                // The generic finite Newton callback has no latitude clamp or
                // convergence error. An unqualified iteration is not an outer
                // success promise confined to the physical latitude interval.
                Interval::from_bounds(f64::NEG_INFINITY, f64::INFINITY)
            } else {
                Interval::from_bounds(-POLE, POLE)
            };
            Some(ProjectionImage {
                xy: [Interval::from_bounds(-PI, PI), latitude],
                reversed: None,
                domain_admitted: false,
            })
        }
    }

    /// Bound actual directional preimages, retaining a complete input when
    /// cancellation or a radial boundary defeats a useful inverse enclosure.
    pub(in crate::crs) fn source_cover(
        &self,
        direction: i32,
        input: [Interval; 4],
        target: [Interval; 2],
    ) -> Option<[Interval; 2]> {
        if direction > 0 {
            // Reverse the actual forward latitude polynomial. Calling the
            // separately approximated inverse latitude would not establish a
            // preimage of the forward executor.
            //
            // Near the native cancellation collar, forward arithmetic can
            // leave the ideal radius-two disk. Inflate in output coordinates
            // before using the radial inverse, or retain the complete input.
            let error = match self.guard {
                Guard::Dot(threshold) => {
                    let minimum = (self.guard_range([input[0], input[1]])?.lower() + threshold)
                        .max(threshold);
                    8.0 * ROUNDING / minimum
                },
                Guard::Polar { .. } if !matches!(self.latitude, Latitude::Identity) => {
                    (16.0 * ROUNDING + self.radial_floor).sqrt()
                },
                Guard::Polar { .. } => 16.0 * ROUNDING,
                Guard::Point { .. } => {
                    let [sine, cosine] = sin_cos_bounds(self.beta(input[1])?)?;
                    let dot = sine
                        .mul(Interval::exact(self.sin_center))
                        .add(
                            cosine
                                .mul(sin_cos_bounds(input[0])?[1])
                                .mul(Interval::exact(self.cos_center)),
                        )
                        .add(Interval::exact(1.0));
                    if dot.lower() <= ROUNDING {
                        return Some([input[0], input[1]]);
                    }
                    8.0 * ROUNDING / dot.lower()
                },
            };
            let expand = |lane: Interval, scale: f64| {
                let margin = error * scale;
                widen(lane.add(Interval::from_bounds(-margin, margin)))
            };
            let [x, y] = target;
            let [x_scale, y_scale] = self.scale;
            let target = [expand(x, x_scale), expand(y, y_scale)];
            let Some(inverse) = self.inverse_radial(target) else {
                return Some([input[0], input[1]]);
            };
            Some([
                super::polar::longitude_cover(input[0], inverse.longitude),
                self.latitude.preimage(1, inverse.latitude, input[1])?,
            ])
        } else {
            // Reverse the actual inverse latitude series instead of assuming
            // the native forward/inverse auxiliary algorithms cancel. Its
            // monotone bank is the auxiliary latitude reached by this supplied
            // plane window, not the entire sphere: a finite Newton programme can
            // be regular here without supplying a whole-pole inverse law.
            let Some(radial) = self.inverse_radial([input[0], input[1]]) else {
                return Some([input[0], input[1]]);
            };
            // Keep the same native inverse allowance as the forward enclosure
            // when reversing the auxiliary-latitude programme.
            let allowance = INVERSE_ALLOWANCE + self.snap;
            let latitude = target[1].add(Interval::from_bounds(-allowance, allowance));
            let beta = self.latitude.preimage(-1, latitude, radial.latitude)?;
            let cosine = beta.abs_upper().min(POLE).cos().max(ROUNDING.sqrt());
            let margin = 8.0 * ROUNDING / cosine;
            let beta = Interval::from_bounds(
                (beta.lower() - margin).max(-POLE),
                (beta.upper() + margin).min(POLE),
            );
            let longitude = if beta.abs_upper() >= POLE - ROUNDING.sqrt() {
                Interval::from_bounds(-PI, PI)
            } else {
                target[0].add(Interval::from_bounds(-margin, margin))
            };
            let Some(mut cover) = self.forward_radial([longitude, beta]) else {
                return Some([input[0], input[1]]);
            };
            if target[1].lower() <= self.center_latitude
                && self.center_latitude <= target[1].upper()
            {
                for (axis, scale) in cover.iter_mut().zip(self.scale) {
                    let radius = self.snap * scale;
                    *axis = widen(Interval::from_bounds(
                        axis.lower().min(-radius),
                        axis.upper().max(radius),
                    ));
                }
            }
            Some(cover)
        }
    }
}
