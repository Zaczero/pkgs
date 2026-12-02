//! Captured sinusoidal latitude relations and native finite-iteration profiles.
//!
//! General spherical constructors share an implicit scalar relation; the
//! ellipsoidal callback instead uses its actual meridional series and normal
//! radius. Native convergence and pole/asin guards remain separate from banks.

use super::latitude::{Latitude, POLE, ROUNDING, asin, widen};
use super::{ProjectionImage, sin_cos_bounds};
use crate::geometry::interval::Interval;

mod scaled_sine;
use scaled_sine::ScaledSine;

/// Constructor-backed actual spherical or ellipsoidal execution profile.
#[derive(Clone, Copy)]
enum Profile {
    Sphere {
        m: f64,
        n: f64,
        scale: [f64; 2],
        iterations: i32,
        tolerance: f64,
        asin_limit: f64,
    },
    Ellipsoid {
        es: f64,
        latitude: Latitude,
        pole_tolerance: f64,
    },
    /// Always-guarded sine latitude, including a genuine n=1 callback.
    ScaledSine(ScaledSine),
}

/// One real callback pair and the coefficients it actually consumes.
#[derive(Clone, Copy)]
pub(in crate::crs) struct Sinusoidal(Profile);

impl Sinusoidal {
    /// Decode only the actual callback's initialized finite coefficients.
    pub(in crate::crs) fn capture(raw: proj_sys::GometryProjSinusoidal) -> Option<Self> {
        let profile = match raw.mode {
            0 if raw.parameters[0].is_finite()
                && raw.parameters[0] >= 0.0
                && raw.parameters[1].is_finite()
                && raw.parameters[1] > 0.0
                && raw
                    .scale
                    .into_iter()
                    .all(|value| value.is_finite() && value > 0.0)
                && raw.iterations > 0
                && raw.loop_tolerance.is_finite()
                && raw.loop_tolerance > 0.0
                && raw.asin_limit.is_finite()
                && raw.asin_limit >= 1.0 =>
            {
                Profile::Sphere {
                    m: raw.parameters[0],
                    n: raw.parameters[1],
                    scale: raw.scale,
                    iterations: raw.iterations,
                    tolerance: raw.loop_tolerance,
                    asin_limit: raw.asin_limit,
                }
            },
            1 if raw.eccentricity_squared.is_finite()
                && raw.eccentricity_squared < 1.0
                && raw.pole_tolerance.is_finite()
                && raw.pole_tolerance > 0.0 =>
            {
                Profile::Ellipsoid {
                    es: raw.eccentricity_squared,
                    latitude: Latitude::capture(raw.latitude)?,
                    pole_tolerance: raw.pole_tolerance,
                }
            },
            2 => Profile::ScaledSine(ScaledSine::capture(raw)?),
            _ => return None,
        };
        Some(Self(profile))
    }

    /// Compatibility of already-regular uses, without admitting their discarded
    /// XY hull. A finite meridional series still needs one common scalar bank.
    pub(in crate::crs) fn common_bank(&self, direction: i32, input: [Interval; 4]) -> bool {
        match self.0 {
            Profile::Sphere { .. } | Profile::ScaledSine(_) => true,
            Profile::Ellipsoid { latitude, .. } => latitude.reversed(direction, input[1]).is_some(),
        }
    }

    fn theta_at(m: f64, n: f64, phi: f64) -> Option<Interval> {
        if phi == 0.0 {
            return Some(Interval::exact(phi));
        }
        let goal = Interval::exact(n).mul(sin_cos_bounds(Interval::exact(phi.abs()))?[0]);
        let relation = |theta: f64| -> Option<Interval> {
            Some(
                Interval::exact(m)
                    .mul(Interval::exact(theta))
                    .add(sin_cos_bounds(Interval::exact(theta))?[0]),
            )
        };
        if relation(POLE)?.lower() < goal.upper() {
            return None;
        }
        let mut below = [0.0, POLE];
        let mut above = below;
        for _ in 0..48 {
            let midpoint = below[0].midpoint(below[1]);
            if relation(midpoint)?.upper() < goal.lower() {
                below[0] = midpoint;
            } else {
                below[1] = midpoint;
            }
            let midpoint = above[0].midpoint(above[1]);
            if relation(midpoint)?.lower() > goal.upper() {
                above[1] = midpoint;
            } else {
                above[0] = midpoint;
            }
        }
        let theta = Interval::from_bounds(below[0], above[1]);
        Some(if phi < 0.0 { theta.neg() } else { theta })
    }

    fn sphere_theta(
        m: f64,
        n: f64,
        phi: Interval,
        iterations: i32,
        tolerance: f64,
        asin_limit: f64,
    ) -> Option<(Interval, bool)> {
        if phi.abs_upper() > POLE {
            return None;
        }
        if phi.lower() == 0.0 && phi.upper() == 0.0 {
            return Some((phi, true));
        }
        if m == 0.0 {
            if matches!(n, 1.0) {
                return Some((phi, true));
            }
            let goal = Interval::exact(n).mul(sin_cos_bounds(phi)?[0]);
            return Some((clamped_asin(goal)?, goal.abs_upper() <= asin_limit));
        }
        let theta = Interval::from_bounds(
            Self::theta_at(m, n, phi.lower())?.lower(),
            Self::theta_at(m, n, phi.upper())?.upper(),
        );
        // For a nonnegative initial latitude below its root, m*u+sin(u) is
        // increasing and concave on [0,theta]. Native Newton stays below the
        // root. Above-root seeds instead need their first update's lower bound;
        // they must not inherit a below-root iteration argument.
        let outer = Interval::exact(phi.abs_upper());
        let [sine, cosine] = sin_cos_bounds(outer)?;
        let seed = Interval::exact(n)
            .sub(Interval::exact(1.0))
            .mul(sine)
            .sub(Interval::exact(m).mul(outer));
        let below_root = n >= 1.0 && seed.lower() >= 0.0;
        // A first update is nonnegative iff n >= 1-phi*cot(phi).
        // phi*cot(phi) decreases on [0,pi/2], so its outer endpoint
        // settles every input in both hemispheres without sampled seeds.
        let nonnegative_update = n >= 1.0
            || Interval::exact(n)
                .sub(Interval::exact(1.0))
                .mul(sine)
                .add(outer.mul(cosine))
                .lower()
                >= 0.0;
        let initial_error = if below_root {
            theta.abs_upper()
        } else {
            theta.abs_upper().max(phi.abs_upper())
        };
        let derivative = if below_root {
            Interval::exact(m).add(sin_cos_bounds(theta)?[1]).lower()
        } else if nonnegative_update {
            Interval::exact(m)
                .add(sin_cos_bounds(Interval::from_bounds(0.0, initial_error))?[1])
                .lower()
        } else {
            // A negative first iterate is still ordinary native behavior.
            // Its quadratic error bound must stay inside the same pole-to-pole
            // derivative band and contract thereafter before lending success.
            let arithmetic = 16.0 * ROUNDING * (1.0 + m + n) / m;
            let first_error = initial_error * initial_error / (2.0 * m) + arithmetic;
            let next_error = first_error * first_error / (2.0 * m) + arithmetic;
            if theta.abs_upper() + first_error >= POLE || next_error > first_error {
                return None;
            }
            m
        };
        if derivative <= 0.0 {
            return None;
        }
        let arithmetic = 16.0 * ROUNDING * (1.0 + m + n) / derivative;
        let mut error = initial_error;
        for _ in 1..iterations {
            error = error * error / (2.0 * derivative) + arithmetic;
            if error * (m + 1.0) / derivative + arithmetic < tolerance * 0.5 {
                // Native may terminate before the iteration used by this
                // uniform bound. An update below tolerance implies root error
                // at most (m+1)*tolerance/derivative BEFORE that last Newton
                // update; retain its quadratic residual for every early exit.
                let residual = tolerance * tolerance * (m + 1.0) * (m + 1.0)
                    / (2.0 * derivative * derivative * derivative)
                    + arithmetic;
                return Some((theta.add(Interval::from_bounds(-residual, residual)), true));
            }
        }
        None
    }

    fn sphere_inverse(m: f64, n: f64, theta: Interval) -> Option<(Interval, Interval)> {
        let sine = sin_cos_bounds(theta)?[0];
        let ratio = if m != 0.0 {
            Interval::exact(m)
                .mul(theta)
                .add(sine)
                .div(Interval::exact(n))
        } else if !matches!(n, 1.0) {
            sine.div(Interval::exact(n))
        } else {
            return Some((theta, Interval::exact(0.0)));
        };
        let phi = clamped_asin(ratio)?;
        Some((phi, ratio))
    }

    /// Actual directional arithmetic and finite native success, separately
    /// qualified from a single open-latitude/literal-longitude geometric bank.
    pub(in crate::crs) fn image(
        &self,
        direction: i32,
        input: [Interval; 4],
    ) -> Option<ProjectionImage> {
        if !finite([input[0], input[1]]) {
            return None;
        }
        let (xy, domain, orientation) = match self.0 {
            Profile::ScaledSine(profile) => return profile.image(direction, input),
            Profile::Sphere {
                m,
                n,
                scale,
                iterations,
                tolerance,
                asin_limit,
            } => {
                let (theta, phi, admitted) = if direction > 0 {
                    let (theta, admitted) =
                        Self::sphere_theta(m, n, input[1], iterations, tolerance, asin_limit)?;
                    (theta, input[1], admitted)
                } else {
                    let theta = input[1].div(Interval::exact(scale[1]));
                    let (phi, ratio) = Self::sphere_inverse(m, n, theta)?;
                    (theta, phi, ratio.abs_upper() <= asin_limit)
                };
                let width = Interval::exact(m).add(sin_cos_bounds(theta)?[1]);
                let x = if direction > 0 {
                    Interval::exact(scale[0]).mul(input[0]).mul(width)
                } else {
                    input[0].div(Interval::exact(scale[0]).mul(width))
                };
                let y = if direction > 0 {
                    Interval::exact(scale[1]).mul(theta)
                } else {
                    phi
                };
                let domain =
                    admitted && finite([x, y]) && (direction > 0 || !width.contains_zero());
                let bank =
                    width.lower() > 0.0 && phi.abs_upper() < POLE && theta.abs_upper() < POLE;
                ([widen(x), widen(y)], domain, bank.then_some(false))
            },
            Profile::Ellipsoid {
                es,
                latitude,
                pole_tolerance,
            } => {
                let phi = if direction > 0 {
                    input[1]
                } else {
                    latitude.range(-1, input[1])?
                };
                if direction > 0 && phi.abs_upper() > POLE {
                    return None;
                }
                let [sine, cosine] = sin_cos_bounds(phi)?;
                let denominator = Interval::exact(1.0).sub(Interval::exact(es).mul(sine).mul(sine));
                let root = denominator.sqrt();
                let mut x = if direction > 0 {
                    input[0].mul(cosine).div(root)
                } else {
                    input[0].mul(root).div(cosine)
                };
                let mut domain = denominator.lower() > 0.0;
                if direction < 0 {
                    if phi.abs_upper() >= POLE {
                        if phi.lower() >= POLE || phi.upper() <= -POLE {
                            x = Interval::exact(0.0);
                        } else {
                            x = Interval::from_bounds(x.lower().min(0.0), x.upper().max(0.0));
                        }
                        domain &= phi.abs_upper() - pole_tolerance < POLE;
                    } else {
                        domain &= !cosine.contains_zero();
                    }
                }
                let y = if direction > 0 {
                    latitude.range(1, phi)?
                } else {
                    phi
                };
                domain &= finite([x, y]);
                let orientation = latitude
                    .reversed(direction, input[1])
                    .filter(|_| phi.abs_upper() < POLE);
                ([widen(x), widen(y)], domain, orientation)
            },
        };
        let longitude = if direction > 0 { input[0] } else { xy[0] };
        let reversed =
            orientation.filter(|_| domain && longitude.abs_upper() < std::f64::consts::PI);
        Some(ProjectionImage {
            xy,
            reversed,
            domain_admitted: domain,
        })
    }

    /// Conservative same-family source relevance. Unknown native iteration,
    /// denominator or pole bands retain complete input rather than an empty set.
    pub(in crate::crs) fn source_cover(
        &self,
        direction: i32,
        input: [Interval; 4],
        target: [Interval; 2],
    ) -> Option<[Interval; 2]> {
        if !finite([input[0], input[1]]) || !finite(target) {
            return None;
        }
        match self.0 {
            Profile::ScaledSine(profile) => profile.source_cover(direction, input, target),
            Profile::Sphere {
                m: 0.0,
                n: 1.0,
                scale,
                ..
            } => {
                let phi = if direction > 0 {
                    widen(target[1]).div(Interval::exact(scale[1]))
                } else {
                    widen(target[1])
                };
                if phi.abs_upper() >= POLE {
                    return Some([input[0], input[1]]);
                }
                let width = Interval::exact(scale[0]).mul(sin_cos_bounds(phi)?[1]);
                Some(if direction > 0 {
                    [widen(target[0]).div(width), widen(phi)]
                } else {
                    [
                        widen(target[0]).mul(width),
                        widen(phi.mul(Interval::exact(scale[1]))),
                    ]
                })
            },
            Profile::Ellipsoid { es, latitude, .. } => {
                let phi = if direction > 0 {
                    latitude.preimage(1, widen(target[1]), input[1])?
                } else {
                    widen(target[1])
                };
                if phi.abs_upper() >= POLE {
                    return Some([input[0], input[1]]);
                }
                let [sine, cosine] = sin_cos_bounds(phi)?;
                let root = Interval::exact(1.0)
                    .sub(Interval::exact(es).mul(sine).mul(sine))
                    .sqrt();
                let width = cosine.div(root);
                Some(if direction > 0 {
                    [widen(target[0]).div(width), phi]
                } else {
                    [
                        widen(target[0]).mul(width),
                        latitude.preimage(-1, phi, input[1])?,
                    ]
                })
            },
            Profile::Sphere { .. } => Some([input[0], input[1]]),
        }
    }
}

fn finite(xy: [Interval; 2]) -> bool {
    xy.into_iter()
        .all(|axis| axis.lower().is_finite() && axis.upper().is_finite())
}

fn clamped_asin(value: Interval) -> Option<Interval> {
    asin(Interval::from_bounds(
        value.lower().clamp(-1.0, 1.0),
        value.upper().clamp(-1.0, 1.0),
    ))
}
