//! Finite auxiliary-latitude relations and optional local monotone banks.
//!
//! Finite Fourier coefficients describe their native polynomial, not an exact
//! ellipsoid inverse. Analytic authalic ordinates retain their own forward
//! formula and actual directional inverse coefficients.

use super::sin_cos_bounds;
use crate::crs::in_core::kernel::is_literal_pole;
use crate::geometry::interval::Interval;

/// Latitude endpoint of the auxiliary and geodetic sphere, in radians.
pub(in crate::crs) const POLE: f64 = std::f64::consts::FRAC_PI_2;
/// Working allowance for finite-series and transcendental evaluation.
pub(in crate::crs) const ROUNDING: f64 = 512.0 * f64::EPSILON;

/// Widen a working scalar enclosure at its value's magnitude.
pub(in crate::crs) fn widen(value: Interval) -> Interval {
    // An unbounded outer enclosure must not become NaN through infinity-infinity.
    if !value.lower().is_finite() || !value.upper().is_finite() {
        return value;
    }
    let error = ROUNDING * (1.0 + value.abs_upper());
    Interval::from_bounds(
        (value.lower() - error).next_down(),
        (value.upper() + error).next_up(),
    )
}

/// Actual positive meridional scale and directional latitude algorithms.
#[derive(Clone, Copy, PartialEq)]
pub(in crate::crs) enum Latitude {
    /// Spherical specialization with no auxiliary conversion.
    Identity,
    /// Captured directional sine series and positive rectifying multiplier.
    Fourier {
        scale: f64,
        forward: [f64; 6],
        inverse: [f64; 6],
    },
    /// Analytic authalic forward q/qp, paired with its actual inverse series.
    Authalic { es: f64, qp: f64, inverse: [f64; 6] },
    /// Installed native AEA's safeguarded inverse, with no applicable APA series.
    AuthalicBracket { es: f64, qp: f64 },
    /// Analytic forward and the native ten-step Newton inverse with its seed.
    AuthalicNewton { es: f64, qp: f64, seed: [f64; 6] },
}

impl Latitude {
    /// Decode actual finite coefficients; a map's monotone bank is a separate fact.
    pub(in crate::crs) fn capture(raw: proj_sys::GometryProjLatitude) -> Option<Self> {
        match raw.kind {
            0 => Some(Self::Identity),
            1 if raw.scale > 0.0
                && raw.scale.is_finite()
                && raw
                    .forward
                    .into_iter()
                    .chain(raw.inverse)
                    .all(f64::is_finite) =>
            {
                Some(Self::Fourier {
                    scale: raw.scale,
                    forward: raw.forward,
                    inverse: raw.inverse,
                })
            },
            2 if (0.0..1.0).contains(&raw.eccentricity_squared)
                && raw.qp > 0.0
                && raw.qp.is_finite()
                && regular(&raw.inverse) =>
            {
                Some(Self::Authalic {
                    es: raw.eccentricity_squared,
                    qp: raw.qp,
                    inverse: raw.inverse,
                })
            },
            3 if (0.0..1.0).contains(&raw.eccentricity_squared)
                && raw.qp > 0.0
                && raw.qp.is_finite() =>
            {
                Some(Self::AuthalicBracket {
                    es: raw.eccentricity_squared,
                    qp: raw.qp,
                })
            },
            4 if (0.0..1.0).contains(&raw.eccentricity_squared)
                && raw.qp > 0.0
                && raw.qp.is_finite()
                && raw.inverse.into_iter().all(f64::is_finite) =>
            {
                Some(Self::AuthalicNewton {
                    es: raw.eccentricity_squared,
                    qp: raw.qp,
                    seed: raw.inverse,
                })
            },
            _ => None,
        }
    }

    /// Fixed ordinary-ellipsoid analytic forward and actual inverse series.
    pub(in crate::crs) fn fixed_authalic(es: f64, qp: f64, inverse: [f64; 6]) -> Option<Self> {
        ((0.0..=0.02).contains(&es) && es > 0.0 && qp > 0.0 && qp.is_finite() && regular(&inverse))
            .then_some(Self::Authalic { es, qp, inverse })
    }

    fn point(&self, direction: i32, value: f64) -> Option<Interval> {
        let input = Interval::exact(value);
        match *self {
            Self::Identity => Some(input),
            Self::Fourier {
                scale,
                forward,
                inverse,
            } => {
                if direction > 0 {
                    Some(series(input, &forward)?.mul(Interval::exact(scale)))
                } else {
                    series(input.div(Interval::exact(scale)), &inverse)
                }
            },
            Self::Authalic { es, qp, inverse } => {
                if direction < 0 {
                    return series(input, &inverse);
                }
                if is_literal_pole(value) || es == 0.0 {
                    return Some(input);
                }
                let q = normalized_authalic(value, es, qp)?;
                // The fixed executor clamps this analytic q/qp before asin.
                asin(Interval::from_bounds(
                    q.lower().clamp(-1.0, 1.0),
                    q.upper().clamp(-1.0, 1.0),
                ))
            },
            Self::AuthalicBracket { es, qp } => {
                if direction > 0 {
                    let q = normalized_authalic(value, es, qp)?;
                    asin(Interval::from_bounds(
                        q.lower().clamp(-1.0, 1.0),
                        q.upper().clamp(-1.0, 1.0),
                    ))
                } else {
                    bracketed_authalic_inverse(sin_cos_bounds(input)?[0], es, qp)
                }
            },
            Self::AuthalicNewton { es, qp, seed } => {
                if direction > 0 {
                    let q = normalized_authalic(value, es, qp)?;
                    asin(Interval::from_bounds(
                        q.lower().clamp(-1.0, 1.0),
                        q.upper().clamp(-1.0, 1.0),
                    ))
                } else {
                    authalic_newton(input, es, qp, seed).map(|(value, _)| value)
                }
            },
        }
    }

    /// Complete finite-series range; a local monotone bank enables endpoint bounds.
    pub(in crate::crs) fn range(&self, direction: i32, input: Interval) -> Option<Interval> {
        if !input.lower().is_finite() || !input.upper().is_finite() {
            return None;
        }
        if direction < 0
            && let Self::AuthalicNewton { es, qp, seed } = *self
        {
            return authalic_newton(input, es, qp, seed).map(|(value, _)| value);
        }
        if self.reversed(direction, input).is_none()
            && let Self::Fourier {
                scale,
                forward,
                inverse,
            } = self
        {
            return if direction > 0 {
                Some(series(input, forward)?.mul(Interval::exact(*scale)))
            } else {
                series(input.div(Interval::exact(*scale)), inverse)
            };
        }
        let low = self.point(direction, input.lower())?;
        let high = self.point(direction, input.upper())?;
        Some(widen(Interval::from_bounds(
            low.lower().min(high.lower()),
            low.upper().max(high.upper()),
        )))
    }

    /// Orientation of the actual directional scalar on this complete interval.
    /// Finite execution does not require this optional monotonicity proof.
    pub(in crate::crs) fn reversed(&self, direction: i32, input: Interval) -> Option<bool> {
        if direction < 0
            && let Self::AuthalicNewton { es, qp, seed } = *self
        {
            let (_, derivative) = authalic_newton(input, es, qp, seed)?;
            return if derivative.lower() > 0.0 {
                Some(false)
            } else if derivative.upper() < 0.0 {
                Some(true)
            } else {
                None
            };
        }
        let Self::Fourier {
            scale,
            forward,
            inverse,
        } = self
        else {
            return Some(false);
        };
        let (input, coefficients) = if direction > 0 {
            (input, forward)
        } else {
            (input.div(Interval::exact(*scale)), inverse)
        };
        if regular(coefficients) {
            return Some(false);
        }
        let mut derivative = Interval::exact(1.0);
        for (index, coefficient) in coefficients.iter().enumerate() {
            let frequency = 2.0 * index.wrapping_add(1) as f64;
            let angle = input.mul(Interval::exact(frequency));
            derivative = derivative.add(
                sin_cos_bounds(angle)?[1]
                    .mul(Interval::exact(frequency).mul(Interval::exact(*coefficient))),
            );
        }
        let derivative = widen(derivative);
        if derivative.lower() > 0.0 {
            Some(false)
        } else if derivative.upper() < 0.0 {
            Some(true)
        } else {
            None
        }
    }

    /// Reverse the actual directional polynomial, not a separately executed PJ.
    pub(in crate::crs) fn preimage(
        &self,
        direction: i32,
        target: Interval,
        input: Interval,
    ) -> Option<Interval> {
        if matches!(self, Self::Identity) {
            return Some(widen(target));
        }
        match self.reversed(direction, input) {
            Some(false) => monotone_preimage(target, input, |value| self.point(direction, value)),
            Some(true) => monotone_preimage(target.neg(), input, |value| {
                self.point(direction, value).map(Interval::neg)
            }),
            None => Some(input),
        }
    }

    /// Actual normalized authalic ordinate q/qp (sin(phi) on a sphere), or its
    /// directional inverse algorithm. The projection owns pole snaps/clamps.
    pub(in crate::crs) fn ordinate_range(
        &self,
        direction: i32,
        input: Interval,
    ) -> Option<Interval> {
        if direction > 0 && input.abs_upper() > POLE {
            return None;
        }
        if direction < 0 && matches!(self, Self::AuthalicNewton { .. }) {
            return self.range(-1, asin(input)?);
        }
        let low = self.ordinate_point(direction, input.lower())?;
        let high = self.ordinate_point(direction, input.upper())?;
        Some(widen(Interval::from_bounds(low.lower(), high.upper())))
    }

    fn ordinate_point(&self, direction: i32, value: f64) -> Option<Interval> {
        match *self {
            Self::Identity => {
                if direction > 0 {
                    Some(sin_cos_bounds(Interval::exact(value))?[0])
                } else {
                    asin(Interval::exact(value))
                }
            },
            Self::Authalic { es, qp, .. } | Self::AuthalicNewton { es, qp, .. } => {
                if direction > 0 {
                    normalized_authalic(value, es, qp)
                } else {
                    self.range(-1, asin(Interval::exact(value))?)
                }
            },
            Self::AuthalicBracket { es, qp } => {
                if direction > 0 {
                    normalized_authalic(value, es, qp)
                } else {
                    bracketed_authalic_inverse(Interval::exact(value), es, qp)
                }
            },
            Self::Fourier { .. } => None,
        }
    }

    /// Preimage of the actual directional normalized-ordinate algorithm.
    pub(in crate::crs) fn ordinate_preimage(
        &self,
        direction: i32,
        target: Interval,
        input: Interval,
    ) -> Option<Interval> {
        if direction < 0
            && let Self::AuthalicBracket { es, qp } = *self
        {
            // The native bracket chooses a representable sine by its q residual.
            // Transport that residual in q, avoiding a nested inverse search.
            let phi = Interval::from_bounds(
                target.lower().clamp(-POLE, POLE),
                target.upper().clamp(-POLE, POLE),
            );
            let sine = sin_cos_bounds(phi)?[0];
            let candidates = Interval::from_bounds(
                sine.lower().next_down().max(-1.0),
                sine.upper().next_up().min(1.0),
            );
            return Some(widen(normalized_authalic_sine(candidates, es, qp)));
        }
        monotone_preimage(target, input, |value| self.ordinate_point(direction, value))
    }
}

/// Enclose the actual generic authalic inverse, including every possible early
/// stop. Its derivative follows that same finite algorithm, not the derivative
/// of an ideal inverse or the unrelated safeguarded AEA root.
fn authalic_newton(
    beta: Interval,
    es: f64,
    qp: f64,
    seed: [f64; 6],
) -> Option<(Interval, Interval)> {
    let mut phi = series(beta, &seed)?;
    let mut derivative = Interval::exact(1.0);
    for (index, coefficient) in seed.into_iter().enumerate() {
        let frequency = 2.0 * index.wrapping_add(1) as f64;
        derivative = derivative.add(
            sin_cos_bounds(beta.mul(Interval::exact(frequency)))?[1]
                .mul(Interval::exact(frequency * coefficient)),
        );
    }
    let [sb, cb] = sin_cos_bounds(beta)?;
    if es == 0.0 {
        // In the non-series native branch the atanh(e*sin(phi))/e correction
        // is NaN at e=0; its explicit unordered stop returns the seed unchanged.
        return Some((phi, derivative));
    }
    let q = sb.mul(Interval::exact(qp / (1.0 - es)));
    let dq = cb.mul(Interval::exact(qp / (1.0 - es)));
    let e = Interval::exact(es).sqrt();
    let mut stopped: Option<(Interval, Interval)> = None;
    let hull = |a: Interval, b: Interval| {
        Interval::from_bounds(a.lower().min(b.lower()), a.upper().max(b.upper()))
    };
    for _ in 0..10 {
        let [s, c] = sin_cos_bounds(phi)?;
        if c.lower() <= 0.0 || phi.abs_upper() >= POLE {
            return None;
        }
        let d = Interval::exact(1.0).sub(Interval::exact(es).mul(s).mul(s));
        if d.lower() <= 0.0 {
            return None;
        }
        let esine = e.mul(s);
        let logarithm = Interval::from_bounds(esine.lower().atanh(), esine.upper().atanh());
        let residual = q.sub(s.div(d)).sub(logarithm.div(e));
        let factor = d.mul(d).div(Interval::exact(2.0).mul(c));
        let correction = widen(factor.mul(residual));
        let factor_derivative = Interval::exact(-2.0 * es)
            .mul(s)
            .mul(d)
            .add(d.mul(d).mul(s).div(Interval::exact(2.0).mul(c).mul(c)));
        // For this Newton map A=1/q'(phi), so its partial derivative
        // in phi is A'(phi)*residual. Preserve that cancellation instead of
        // expanding phi + correction into two independent interval copies.
        let partial_phi = factor_derivative.mul(residual);
        let next_derivative = partial_phi.mul(derivative).add(factor.mul(dq));
        if correction.lower() < 1e-15 && correction.upper() > -1e-15 {
            stopped = Some(match stopped {
                None => (phi, derivative),
                Some((value, slope)) => (hull(value, phi), hull(slope, derivative)),
            });
        }
        if correction.abs_upper() < 1e-15 {
            break;
        }
        let beta_mid = beta.lower().midpoint(beta.upper());
        let phi_mid = phi.lower().midpoint(phi.upper());
        let (s, c) = phi_mid.sin_cos();
        let e = es.sqrt();
        let d = 1.0 - es * (s * s);
        let delta =
            (d * d) / (2.0 * c) * (beta_mid.sin() * qp / (1.0 - es) - s / d - (e * s).atanh() / e);
        let center = phi_mid + delta;
        let beta_radius = (beta.upper() - beta.lower()) * 0.5;
        let phi_radius = (phi.upper() - phi.lower()) * 0.5;
        let error = factor.mul(dq).abs_upper() * beta_radius + partial_phi.abs_upper() * phi_radius;
        phi = widen(Interval::from_bounds(center - error, center + error));
        derivative = widen(next_derivative);
    }
    let (value, slope) = stopped.map_or((phi, derivative), |(value, slope)| {
        (hull(value, phi), hull(slope, derivative))
    });
    (value.abs_upper() <= POLE
        && value.lower().is_finite()
        && value.upper().is_finite()
        && slope.lower().is_finite()
        && slope.upper().is_finite())
    .then_some((value, slope))
}

/// Bound the safeguarded native root through its monotone q relation. The native
/// quarter-bracket safeguard reaches adjacent representable sines and chooses
/// the best residual. Enclose in sine space and retain both adjacent candidates
/// before asin; near a pole one sine ULP need not be a small q residual.
fn bracketed_authalic_inverse(target: Interval, es: f64, qp: f64) -> Option<Interval> {
    let result = monotone_preimage(target, Interval::from_bounds(-1.0, 1.0), |sine| {
        Some(widen(normalized_authalic_sine(
            Interval::exact(sine),
            es,
            qp,
        )))
    })?;
    Some(Interval::from_bounds(
        result.lower().next_down().max(-1.0).asin(),
        result.upper().next_up().min(1.0).asin(),
    ))
}

/// Normalized analytic authalic ordinate with the owner's spherical branch.
fn normalized_authalic(value: f64, es: f64, qp: f64) -> Option<Interval> {
    let input = Interval::exact(value);
    let sine = sin_cos_bounds(input)?[0];
    if es == 0.0 {
        return Some(sine);
    }
    if is_literal_pole(value) {
        return Some(Interval::exact(value.signum()));
    }
    Some(normalized_authalic_sine(sine, es, qp))
}

fn normalized_authalic_sine(sine: Interval, es: f64, qp: f64) -> Interval {
    if es == 0.0 {
        return sine;
    }
    let e = Interval::exact(es).sqrt();
    let esine = e.mul(sine);
    let logarithm = Interval::from_bounds(esine.lower().atanh(), esine.upper().atanh());
    let result = sine
        .div(Interval::exact(1.0).sub(esine.mul(esine)))
        .add(logarithm.div(e))
        .mul(Interval::exact(1.0 - es))
        .div(Interval::exact(qp));
    if result.lower().is_finite() && result.upper().is_finite() {
        result
    } else {
        // A loose enclosure at extreme flattening is absence of pruning power,
        // not a different inverse or a reason to substitute zero coefficients.
        Interval::from_bounds(f64::NEG_INFINITY, f64::INFINITY)
    }
}

/// Dual-sided inversion of a monotone scalar relation with working uncertainty.
pub(super) fn monotone_preimage(
    target: Interval,
    input: Interval,
    point: impl Fn(f64) -> Option<Interval>,
) -> Option<Interval> {
    if !input.lower().is_finite() || !input.upper().is_finite() {
        return None;
    }
    let target = widen(target);
    let mut lower = [input.lower(), input.upper()];
    let mut upper = lower;
    for _ in 0..48 {
        let mid = lower[0].midpoint(lower[1]);
        if point(mid)?.upper() < target.lower() {
            lower[0] = mid;
        } else {
            lower[1] = mid;
        }
        let mid = upper[0].midpoint(upper[1]);
        if point(mid)?.lower() > target.upper() {
            upper[1] = mid;
        } else {
            upper[0] = mid;
        }
    }
    Some(widen(Interval::from_bounds(lower[0], upper[1])))
}

fn regular(coefficients: &[f64; 6]) -> bool {
    coefficients.iter().all(|c| c.is_finite())
        && coefficients
            .iter()
            .enumerate()
            .map(|(i, c)| 2.0 * i.wrapping_add(1) as f64 * c.abs())
            .sum::<f64>()
            < 1.0 - ROUNDING
}

fn series(input: Interval, coefficients: &[f64; 6]) -> Option<Interval> {
    let mut output = input;
    for (index, coefficient) in coefficients.iter().enumerate() {
        let angle = input.mul(Interval::exact(2.0 * index.wrapping_add(1) as f64));
        output = output.add(sin_cos_bounds(angle)?[0].mul(Interval::exact(*coefficient)));
    }
    Some(widen(output))
}

/// Plain asin enclosure; callers own any executor-specific clamp.
pub(in crate::crs) fn asin(input: Interval) -> Option<Interval> {
    if input.lower() < -1.0 || input.upper() > 1.0 {
        return None;
    }
    let low = input.lower().asin();
    let high = input.upper().asin();
    Some(widen(Interval::from_bounds(low, high)))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn unbounded_working_enclosures_remain_unbounded_instead_of_nan() {
        let value = widen(Interval::from_bounds(f64::NEG_INFINITY, f64::INFINITY));
        assert_eq!(value.lower(), f64::NEG_INFINITY);
        assert_eq!(value.upper(), f64::INFINITY);
        assert!(value.contains_zero());
    }
}
