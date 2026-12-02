//! Captured orthographic aspects, native forward guards and inverse profiles.
//!
//! Finite visibility, an injective visible-hemisphere bank and optional source
//! transport are separate facts. Native centre/radial clamps remain explicit.

use super::azimuthal::Aspect;
use super::conic::{angle, radius};
use super::latitude::{POLE, ROUNDING, asin, widen};
use super::{ProjectionImage, sin_cos_bounds};
use crate::error::Result;
use crate::geometry::ExactRational;
use crate::geometry::interval::Interval;

mod oblique;

const PI: f64 = std::f64::consts::PI;

/// The real native constructor's aspect, rotation, scale and numeric guard.
#[derive(Clone, Copy)]
pub(in crate::crs) struct Orthographic {
    aspect: Aspect,
    center: [f64; 2],
    rotation: [f64; 2],
    ellipse: Option<Ellipse>,
    scale: f64,
    origin: f64,
    tolerance: f64,
    inverse_rounding: f64,
    inverse_domain_tolerance: f64,
}

/// Parameters initialized by the actual ellipsoidal callback constructor.
#[derive(Clone, Copy)]
struct Ellipse {
    es: f64,
    one_es: f64,
    axis_ratio: f64,
    frame: [f64; 3],
}

impl Orthographic {
    /// Linear rows of the native normal projection before rotation/scale.
    ///
    /// The spherical law is linear on unit normals. The ellipsoidal forward
    /// expression is `L*n / sqrt(nx²+ny²+(1-es)*nz²) + constant`.
    /// Its denominator is positive and homogeneous because capture establishes
    /// `es < 1`. On an original carrier plane, rank two of `L` therefore proves
    /// injection: equal images give positively proportional unit normals.
    ///
    /// Derive `1-es` from the actual forward expression, rather than using the
    /// separately rounded `one_es` constant consumed by native inverse branches.
    /// Native finite evaluation and complete-current-use admission remain separate.
    pub(in crate::crs) fn original_curve_rows(&self) -> Result<[[ExactRational; 3]; 2]> {
        let [sine, cosine] = self.normal_center();
        let cosine = ExactRational::from_f64(cosine);
        let z = if let Some(ellipse) = self.ellipse {
            ExactRational::one()
                .try_subtract(&ExactRational::from_f64(ellipse.es))?
                .try_product(&cosine)?
        } else {
            cosine
        };
        Ok([
            [
                ExactRational::zero(),
                ExactRational::one(),
                ExactRational::zero(),
            ],
            [ExactRational::from_f64(-sine), ExactRational::zero(), z],
        ])
    }

    /// Configured native centre used only to nominate a verified excluded site.
    pub(in crate::crs) const fn center_latitude(&self) -> f64 {
        self.origin
    }

    /// Actual normal-plane coefficients, preserving the native spherical aspect.
    pub(in crate::crs) const fn normal_center(&self) -> [f64; 2] {
        if self.ellipse.is_some() {
            self.center
        } else {
            self.sphere_center()
        }
    }

    /// Normal-space native allowance, preserving the polar angular guard and
    /// configured centre rather than substituting the oblique dot-product test.
    pub(in crate::crs) fn normal_allowance(&self) -> Option<Interval> {
        if self.ellipse.is_none() && matches!(self.aspect, Aspect::North | Aspect::South) {
            let angle = Interval::exact(POLE)
                .sub(Interval::exact(self.origin.abs()))
                .add(Interval::exact(self.tolerance));
            Some(sin_cos_bounds(angle)?[0])
        } else {
            Some(Interval::exact(self.tolerance))
        }
    }

    /// The stronger closed visible hemisphere, separate from native EPS10.
    pub(in crate::crs) fn geometric_guard_range(&self, input: [Interval; 2]) -> Option<Interval> {
        let normal = Self::normals(input)?;
        let [sine, cosine] = self.normal_center().map(Interval::exact);
        Some(sine.mul(normal[2]).add(cosine.mul(normal[0])))
    }

    /// Decode coefficients only after the native owner validated its callbacks.
    pub(in crate::crs) fn capture(raw: proj_sys::GometryProjOrthographic) -> Option<Self> {
        let aspect = match raw.mode {
            0 => Aspect::North,
            1 => Aspect::South,
            2 => Aspect::Equatorial,
            3 => Aspect::Oblique,
            _ => return None,
        };
        if !raw
            .center
            .into_iter()
            .chain(raw.rotation)
            .all(f64::is_finite)
            || !raw.scale.is_finite()
            || raw.scale <= 0.0
            || !raw.origin_latitude.is_finite()
            || raw.origin_latitude.abs() > POLE
            || !raw.tolerance.is_finite()
            || raw.tolerance < 0.0
            || !raw.inverse_rounding.is_finite()
            || raw.inverse_rounding <= 0.0
            || !raw.inverse_domain_tolerance.is_finite()
            || raw.inverse_domain_tolerance <= 0.0
        {
            return None;
        }
        let ellipse = match raw.ellipsoidal {
            0 => None,
            1 if raw.eccentricity_squared.is_finite()
                && raw.eccentricity_squared < 1.0
                && raw.one_minus_eccentricity_squared.is_finite()
                && raw.one_minus_eccentricity_squared > 0.0
                && raw.axis_ratio.is_finite()
                && raw.axis_ratio > 0.0
                && raw.ellipse.into_iter().all(f64::is_finite) =>
            {
                Some(Ellipse {
                    es: raw.eccentricity_squared,
                    one_es: raw.one_minus_eccentricity_squared,
                    axis_ratio: raw.axis_ratio,
                    frame: raw.ellipse,
                })
            },
            _ => return None,
        };
        Some(Self {
            aspect,
            center: raw.center,
            rotation: raw.rotation,
            ellipse,
            scale: raw.scale,
            origin: raw.origin_latitude,
            tolerance: raw.tolerance,
            inverse_rounding: raw.inverse_rounding,
            inverse_domain_tolerance: raw.inverse_domain_tolerance,
        })
    }

    /// Effective spherical aspect, distinct from the configured inverse snap site.
    const fn sphere_center(&self) -> [f64; 2] {
        match self.aspect {
            Aspect::North => [1.0, 0.0],
            Aspect::South => [-1.0, 0.0],
            Aspect::Equatorial => [0.0, 1.0],
            Aspect::Oblique => self.center,
        }
    }

    fn rotate(&self, xy: [Interval; 2], inverse: bool) -> [Interval; 2] {
        let [s, c] = self.rotation.map(Interval::exact);
        let scale = Interval::exact(self.scale);
        if inverse {
            [
                c.mul(xy[0]).add(s.mul(xy[1])).div(scale),
                s.neg().mul(xy[0]).add(c.mul(xy[1])).div(scale),
            ]
        } else {
            [
                xy[0].mul(c).sub(xy[1].mul(s)).mul(scale),
                xy[0].mul(s).add(xy[1].mul(c)).mul(scale),
            ]
        }
    }

    fn normals(input: [Interval; 2]) -> Option<[Interval; 3]> {
        let [sl, cl] = sin_cos_bounds(input[0])?;
        let [sp, cp] = sin_cos_bounds(input[1])?;
        Some([cp.mul(cl), cp.mul(sl), sp])
    }

    /// Native forward visibility, positive on the admitted side including its
    /// actual numerical collar. It is not alone an injective geometry bank.
    pub(in crate::crs) fn guard_range(&self, input: [Interval; 2]) -> Option<Interval> {
        let normal = Self::normals(input)?;
        let tolerance = Interval::exact(self.tolerance);
        if self.ellipse.is_none() && matches!(self.aspect, Aspect::North | Aspect::South) {
            let relative = input[1].sub(Interval::exact(self.origin));
            let absolute = Interval::from_bounds(
                if relative.contains_zero() {
                    0.0
                } else {
                    relative.lower().abs().min(relative.upper().abs())
                },
                relative.abs_upper(),
            );
            return Some(Interval::exact(POLE).sub(absolute.sub(tolerance)));
        }
        let [s, c] = self.normal_center();
        Some(
            Interval::exact(s)
                .mul(normal[2])
                .add(Interval::exact(c).mul(normal[0]))
                .add(tolerance),
        )
    }

    fn forward(&self, input: [Interval; 2]) -> Option<ProjectionImage> {
        if input[1].abs_upper() > POLE {
            return None;
        }
        let normal = Self::normals(input)?;
        let [s, c] = self.normal_center();
        let dot = Interval::exact(s)
            .mul(normal[2])
            .add(Interval::exact(c).mul(normal[0]));
        let mut xy = [
            normal[1],
            Interval::exact(c)
                .mul(normal[2])
                .sub(Interval::exact(s).mul(normal[0])),
        ];
        if let Some(Ellipse {
            es,
            frame: [nu0, _, _],
            ..
        }) = self.ellipse
        {
            let nu = normal_radius(normal[2], es);
            xy = [
                nu.mul(xy[0]),
                nu.mul(xy[1]).add(
                    Interval::exact(es)
                        .mul(
                            Interval::exact(nu0)
                                .mul(Interval::exact(s))
                                .sub(nu.mul(normal[2])),
                        )
                        .mul(Interval::exact(c)),
                ),
            ];
        }
        let xy = self.rotate(xy, false).map(widen);
        let domain = self.guard_range(input)?.lower() >= 0.0 && finite(xy);
        let bank =
            domain && dot.lower() > 0.0 && input[0].abs_upper() < PI && input[1].abs_upper() < POLE;
        Some(ProjectionImage {
            xy,
            reversed: bank.then_some(false),
            domain_admitted: domain,
        })
    }

    /// Native spherical inverse, including snap and radial/polar clamps.
    fn inverse_sphere(&self, input: [Interval; 2]) -> Option<ProjectionImage> {
        let xy = self.rotate(input, true);
        if !finite(xy) {
            return None;
        }
        let rho = radius(xy[0], xy[1]);
        let domain = rho.upper() <= 1.0 + self.tolerance - ROUNDING;
        if rho.upper() <= self.tolerance {
            return Some(ProjectionImage {
                xy: [Interval::exact(0.0), Interval::exact(self.origin)],
                reversed: None,
                domain_admitted: domain,
            });
        }
        if rho.lower() <= self.tolerance {
            return Some(ProjectionImage {
                xy: [
                    Interval::from_bounds(-PI, PI),
                    Interval::from_bounds(-POLE, POLE),
                ],
                reversed: None,
                domain_admitted: domain,
            });
        }
        let sinc = Interval::from_bounds(rho.lower().min(1.0), rho.upper().min(1.0));
        let argument = Interval::exact(1.0).sub(sinc.mul(sinc));
        let cosc =
            Interval::from_bounds(argument.lower().max(0.0), argument.upper().max(0.0)).sqrt();
        let (phi, longitude) = match self.aspect {
            Aspect::North | Aspect::South => {
                let phi = Interval::from_bounds(sinc.upper().acos(), sinc.lower().acos());
                let sign = if matches!(self.aspect, Aspect::North) {
                    1.0
                } else {
                    -1.0
                };
                (
                    phi.mul(Interval::exact(sign)),
                    angle(xy[0], xy[1].mul(Interval::exact(-sign))),
                )
            },
            Aspect::Equatorial => {
                let phi = clipped_asin(xy[1].mul(sinc).div(rho))?;
                (phi, angle(xy[0].mul(sinc), cosc.mul(rho)))
            },
            Aspect::Oblique => {
                let [s, c] = self.center.map(Interval::exact);
                let value = cosc.mul(s).add(xy[1].mul(sinc).mul(c).div(rho));
                (
                    clipped_asin(value)?,
                    angle(xy[0].mul(sinc).mul(c), cosc.sub(s.mul(value)).mul(rho)),
                )
            },
        };
        let angular_bank = longitude.is_some();
        let longitude = longitude.unwrap_or_else(|| Interval::from_bounds(-PI, PI));
        let phi = Interval::from_bounds(phi.lower().max(-POLE), phi.upper().min(POLE));
        let bank = domain
            && angular_bank
            && rho.upper() < 1.0 - ROUNDING
            && phi.abs_upper() < POLE
            && longitude.abs_upper() < PI;
        Some(ProjectionImage {
            xy: [longitude, phi],
            reversed: bank.then_some(false),
            domain_admitted: domain,
        })
    }

    /// Native polar and equatorial ellipsoidal inverses have distinct guards
    /// and clamps; neither inherits the spherical radial execution profile.
    fn inverse_ellipse(&self, input: [Interval; 2], ellipse: Ellipse) -> Option<ProjectionImage> {
        let xy = self.rotate(input, true);
        if !finite(xy) {
            return None;
        }
        match self.aspect {
            Aspect::North | Aspect::South => {
                let rh2 = square(xy[0]).add(square(xy[1]));
                let boundary = 1.0 - self.inverse_rounding;
                let mut domain = rh2.upper().is_finite() && rh2.upper() - 1.0 <= self.tolerance;
                let phi = if rh2.lower() >= boundary {
                    Interval::exact(0.0)
                } else {
                    let below =
                        Interval::from_bounds(rh2.lower().max(0.0), rh2.upper().min(boundary));
                    let denominator =
                        Interval::exact(1.0).sub(Interval::exact(ellipse.es).mul(below));
                    let cos2 = below.mul(Interval::exact(ellipse.one_es)).div(denominator);
                    let cos2 = if denominator.lower() > 0.0 {
                        Interval::from_bounds(cos2.lower().max(0.0), cos2.upper())
                    } else {
                        cos2
                    };
                    domain &= cos2.lower() >= 0.0 && cos2.upper() <= 1.0;
                    let cosine = Interval::from_bounds(
                        cos2.lower().clamp(0.0, 1.0),
                        cos2.upper().clamp(0.0, 1.0),
                    )
                    .sqrt();
                    let phi = widen(Interval::from_bounds(
                        cosine.upper().min(1.0).acos(),
                        cosine.lower().max(0.0).acos(),
                    ));
                    let mut phi =
                        Interval::from_bounds(phi.lower().max(0.0), phi.upper().min(POLE));
                    if rh2.upper() >= boundary {
                        phi = Interval::from_bounds(0.0, phi.upper());
                    }
                    phi
                };
                let sign = if matches!(self.aspect, Aspect::North) {
                    1.0
                } else {
                    -1.0
                };
                let longitude = angle(xy[0], xy[1].mul(Interval::exact(-sign)));
                let bank =
                    domain && rh2.upper() < boundary && longitude.is_some() && phi.upper() < POLE;
                Some(ProjectionImage {
                    xy: [
                        longitude.unwrap_or_else(|| Interval::from_bounds(-PI, PI)),
                        phi.mul(Interval::exact(sign)),
                    ],
                    reversed: bank.then_some(false),
                    domain_admitted: domain,
                })
            },
            Aspect::Equatorial => self.inverse_equatorial(xy, ellipse),
            Aspect::Oblique => oblique::image(self, xy, ellipse),
        }
    }

    fn inverse_equatorial(&self, xy: [Interval; 2], ellipse: Ellipse) -> Option<ProjectionImage> {
        let radial = square(xy[0]).add(square(xy[1].mul(Interval::exact(ellipse.axis_ratio))));
        let mut domain = radial.upper() <= 1.0 + self.inverse_domain_tolerance;
        // The actual quotient/square/reciprocal is monotone in |Y| while its
        // denominator is positive. Endpoint evaluation preserves its overflow
        // to an infinite square and hence a finite zero reciprocal near Y=0.
        let sinphi2 = |y: f64| {
            if y == 0.0 {
                return Some(0.0);
            }
            let ratio = ellipse.one_es / y;
            let denominator = ratio * ratio + ellipse.es;
            let denominator = (denominator > 0.0).then_some(denominator)?;
            Some(1.0 / denominator)
        };
        let abs_y_lower = if xy[1].contains_zero() {
            0.0
        } else {
            xy[1].lower().abs().min(xy[1].upper().abs())
        };
        let sine2 = Interval::from_bounds(
            sinphi2(abs_y_lower)?.next_down().max(0.0),
            sinphi2(xy[1].abs_upper())?.next_up(),
        );
        let pole_boundary = 1.0 - self.inverse_domain_tolerance;
        let phi = clipped_asin(sine2.sqrt())?;
        let phi = Interval::from_bounds(phi.lower().max(0.0), phi.upper().min(POLE));
        let phi = if sine2.upper() >= pole_boundary {
            Interval::from_bounds(phi.lower(), POLE)
        } else {
            phi
        };
        let phi = if xy[1].lower() >= 0.0 {
            phi
        } else if xy[1].upper() <= 0.0 {
            phi.neg()
        } else {
            Interval::from_bounds(-phi.upper(), phi.upper())
        };
        if sine2.lower() > pole_boundary {
            return Some(ProjectionImage {
                xy: [Interval::exact(0.0), phi],
                reversed: None,
                domain_admitted: domain,
            });
        }
        let below = Interval::from_bounds(sine2.lower(), sine2.upper().min(pole_boundary));
        let sinlam = xy[0].mul(
            Interval::exact(1.0)
                .sub(Interval::exact(ellipse.es).mul(below))
                .div(Interval::exact(1.0).sub(below))
                .sqrt(),
        );
        domain &= sinlam.lower().is_finite() && sinlam.upper().is_finite();
        let lambda = clipped_asin(sinlam)?;
        let clamp_boundary = (1.0 - self.inverse_rounding).next_down();
        let mut lambda = Interval::from_bounds(
            if sinlam.lower() <= -clamp_boundary {
                -POLE
            } else {
                lambda.lower()
            },
            if sinlam.upper() >= clamp_boundary {
                POLE
            } else {
                lambda.upper()
            },
        );
        if sine2.upper() > pole_boundary {
            lambda = Interval::from_bounds(lambda.lower().min(0.0), lambda.upper().max(0.0));
        }
        let bank = domain
            && sine2.upper() < pole_boundary
            && sinlam.abs_upper() < clamp_boundary
            && phi.abs_upper() < POLE;
        Some(ProjectionImage {
            xy: [lambda, phi],
            reversed: bank.then_some(false),
            domain_admitted: domain,
        })
    }

    /// Directional facts from the captured execution profile.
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
            self.forward(input)
        } else {
            self.ellipse.map_or_else(
                || self.inverse_sphere(input),
                |ellipse| self.inverse_ellipse(input, ellipse),
            )
        }
    }

    /// Conservative source relevance without confusing native inverse snapping
    /// with the forward map's inverse.
    pub(in crate::crs) fn source_cover(
        &self,
        direction: i32,
        input: [Interval; 4],
        target: [Interval; 2],
    ) -> Option<[Interval; 2]> {
        if !finite([input[0], input[1]]) || !finite(target) {
            return None;
        }
        if let Some(ellipse) = self.ellipse {
            if direction < 0 {
                if self
                    .inverse_ellipse([input[0], input[1]], ellipse)?
                    .reversed
                    .is_none()
                {
                    return Some([input[0], input[1]]);
                }
                let image = self.forward(target.map(widen))?;
                let margin = 64.0 * ROUNDING * (1.0 + self.scale) * (1.0 + ellipse.es.abs())
                    / ellipse.one_es.min(1.0);
                return Some(
                    image
                        .xy
                        .map(|v| v.add(Interval::from_bounds(-margin, margin))),
                );
            }
            if self
                .forward([input[0], input[1]])
                .is_none_or(|image| image.reversed.is_none())
            {
                return Some([input[0], input[1]]);
            }
            let sine = sin_cos_bounds(input[1])?[0];
            let nu = normal_radius(sine, ellipse.es).abs_upper();
            // Roundoff in sin(phi) and the ordered radius denominator is
            // amplified by nu³ near a strongly flattened pole. A margin based
            // only on the final coordinate magnitude would miss that effect.
            let normal_sensitivity = nu + ellipse.es.abs() * nu * nu * nu;
            let magnitude = 1.0
                + normal_sensitivity * (3.0 + ellipse.es.abs())
                + ellipse.es.abs() * ellipse.frame[0].abs();
            let margin = 32.0 * ROUNDING * (1.0 + self.scale) * magnitude;
            if !margin.is_finite() {
                return Some([input[0], input[1]]);
            }
            let target = target.map(|axis| axis.add(Interval::from_bounds(-margin, margin)));
            return Some(
                self.ellipsoidal_front_preimage(target, ellipse)
                    .unwrap_or([input[0], input[1]]),
            );
        }
        if direction > 0 {
            if self
                .forward([input[0], input[1]])
                .is_none_or(|image| image.reversed.is_none())
            {
                return Some([input[0], input[1]]);
            }
            let margin = 16.0 * ROUNDING * (1.0 + self.scale);
            if !margin.is_finite() {
                return Some([input[0], input[1]]);
            }
            let target = target.map(|value| value.add(Interval::from_bounds(-margin, margin)));
            let xy = self.rotate(target, true);
            let rho = radius(xy[0], xy[1]);
            if rho.upper() >= 1.0 {
                return Some([input[0], input[1]]);
            }
            let root = Interval::exact(1.0).sub(rho.mul(rho)).sqrt();
            let [s, c] = self.sphere_center().map(Interval::exact);
            let Some(longitude) = angle(xy[0], c.mul(root).sub(s.mul(xy[1]))) else {
                return Some([input[0], input[1]]);
            };
            let phi = clipped_asin(s.mul(root).add(c.mul(xy[1])))?;
            Some([widen(longitude), widen(phi)])
        } else {
            let xy = self.rotate([input[0], input[1]], true);
            let rho = radius(xy[0], xy[1]);
            if rho.lower() <= self.tolerance
                || rho.upper() >= 1.0 - ROUNDING
                || target[1].abs_upper() >= POLE - ROUNDING
            {
                return Some([input[0], input[1]]);
            }
            let image = self.forward(target.map(widen))?;
            let margin = 32.0 * ROUNDING * (1.0 + self.scale);
            Some(
                image
                    .xy
                    .map(|value| value.add(Interval::from_bounds(-margin, margin))),
            )
        }
    }

    /// Geometric inverse of the captured FORWARD on its proved front bank.
    ///
    /// This optional source restriction does not execute or qualify the native
    /// oblique inverse's spherical seed, Newton loop or convergence. An uncertain
    /// ellipse/limb/cut simply retains the original source at the caller.
    fn ellipsoidal_front_preimage(
        &self,
        target: [Interval; 2],
        ellipse: Ellipse,
    ) -> Option<[Interval; 2]> {
        let [rotation_sine, rotation_cosine] = self.rotation.map(Interval::exact);
        let rotation_norm = square(rotation_sine).add(square(rotation_cosine));
        if rotation_norm.lower() <= 0.0 {
            return None;
        }
        let xy = self
            .rotate(target, true)
            .map(|axis| axis.div(rotation_norm));
        if !finite(xy) {
            return None;
        }
        self.unrotated_front_preimage(xy, ellipse)
    }

    /// Front root in the unrotated normal-coordinate plane. Forward transport
    /// supplies its exact inverse rotation; native inverse admission instead
    /// supplies the actual inverse callback's prepared Newton right-hand side.
    fn unrotated_front_preimage(
        &self,
        xy: [Interval; 2],
        ellipse: Ellipse,
    ) -> Option<[Interval; 2]> {
        let [sine, cosine] = self.center.map(Interval::exact);
        let norm = square(sine).add(square(cosine));
        let one_es = Interval::exact(1.0).sub(Interval::exact(ellipse.es));
        if norm.lower() <= 0.0 || one_es.lower() <= 0.0 {
            return None;
        }
        let offset = Interval::exact(ellipse.es)
            .mul(Interval::exact(ellipse.frame[0]))
            .mul(sine)
            .mul(cosine);
        let vertical = xy[1].sub(offset);
        // One plane preimage plus the projection's kernel direction. Intersect
        // that line with the positive ellipsoid quadratic; the plus root has
        // nonnegative native normal visibility.
        let base_x = sine.neg().mul(vertical).div(norm);
        let base_z = cosine.mul(vertical).div(norm);
        let a = square(cosine).add(square(sine).div(one_es));
        let b = Interval::exact(2.0).mul(base_x.mul(cosine).add(base_z.mul(sine).div(one_es)));
        let c = square(base_x)
            .add(square(xy[0]))
            .add(square(base_z).div(one_es))
            .sub(Interval::exact(1.0));
        let discriminant = square(b).sub(Interval::exact(4.0).mul(a).mul(c));
        if a.lower() <= 0.0 || !discriminant.upper().is_finite() || discriminant.upper() < 0.0 {
            return None;
        }
        let root =
            Interval::from_bounds(discriminant.lower().max(0.0), discriminant.upper()).sqrt();
        let parameter = b.neg().add(root).div(Interval::exact(2.0).mul(a));
        let normal_x = base_x.add(cosine.mul(parameter));
        let normal_z = base_z.add(sine.mul(parameter)).div(one_es);
        let longitude = angle(xy[0], normal_x)?;
        let latitude = angle(normal_z, radius(normal_x, xy[0]))?;
        Some([widen(longitude), widen(latitude)])
    }
}

fn finite(value: [Interval; 2]) -> bool {
    value
        .into_iter()
        .all(|axis| axis.lower().is_finite() && axis.upper().is_finite())
}

/// Native forward normal radius, with its physical denominator endpoints.
fn normal_radius(sine: Interval, es: f64) -> Interval {
    let denominator = Interval::exact(1.0).sub(Interval::exact(es).mul(sine).mul(sine));
    // Native sin lies in [-1,1]. Keep an interval ULP at a represented pole
    // from inventing a negative denominator absent from the actual operation.
    let one_es = 1.0 - es;
    let denominator = Interval::from_bounds(
        denominator.lower().max(one_es.min(1.0)),
        denominator.upper().min(one_es.max(1.0)),
    );
    Interval::exact(1.0).div(denominator.sqrt())
}

/// Ordered native square bounds, preserving nonnegativity across an axis zero.
fn square(value: Interval) -> Interval {
    let lower = if value.contains_zero() {
        0.0
    } else {
        let magnitude = value.lower().abs().min(value.upper().abs());
        (magnitude * magnitude).next_down().max(0.0)
    };
    let magnitude = value.abs_upper();
    Interval::from_bounds(lower, (magnitude * magnitude).next_up())
}

fn clipped_asin(value: Interval) -> Option<Interval> {
    asin(Interval::from_bounds(
        value.lower().clamp(-1.0, 1.0),
        value.upper().clamp(-1.0, 1.0),
    ))
}
