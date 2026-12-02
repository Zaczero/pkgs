//! Directional banks of the fixed Gauss-sphere double stereographic constructor.
//!
//! These relations use its retained coefficients. Coordinate evaluation and the
//! inverse's twenty-step stopping rule remain with the admitted fixed kernel.

use super::conic::{angle, radius};
use super::latitude::{POLE, widen};
use super::{ProjectionImage, conformal, sin_cos_bounds};
use crate::crs::in_core::kernel::is_literal_pole;
use crate::geometry::interval::Interval;

/// Positive Gauss-sphere scale, centre, and actual fixed inverse profile.
#[derive(Clone, Copy)]
pub(in crate::crs) struct Sterea {
    /// Positive longitude multiplier of the Gauss sphere.
    pub(in crate::crs) c: f64,
    /// Positive multiplier of tan(pi/4 + conformal_latitude/2).
    pub(in crate::crs) k: f64,
    /// Nonnegative eccentricity used by the actual power/fixed-point formulas.
    pub(in crate::crs) e: f64,
    /// Sine/cosine of the constructor's Gauss-sphere central latitude.
    pub(in crate::crs) center: [f64; 2],
    /// Twice the Gauss radius times k0, in actual unframed output units.
    pub(in crate::crs) radius: f64,
}

impl Sterea {
    /// Decode the actual native Gauss allocation after callback-owner checking.
    pub(in crate::crs) fn capture(raw: proj_sys::GometryProjSterea) -> Option<Self> {
        let [c, k, e] = raw.gauss;
        (c.is_finite()
            && c > 0.0
            && k.is_finite()
            && k > 0.0
            && (0.0..1.0).contains(&e)
            && raw.center.into_iter().all(f64::is_finite)
            && raw.radius.is_finite()
            && raw.radius > 0.0)
            .then_some(Self {
                c,
                k,
                e,
                center: raw.center,
                radius: raw.radius,
            })
    }

    /// Ordinary directional image and one common principal Gauss-sphere bank.
    pub(in crate::crs) fn image(
        &self,
        direction: i32,
        input: [Interval; 4],
    ) -> Option<ProjectionImage> {
        let [x, y, ..] = input;
        if ![x, y]
            .into_iter()
            .all(|v| v.lower().is_finite() && v.upper().is_finite())
        {
            return None;
        }
        let c = Interval::exact(self.c);
        let k = Interval::exact(self.k.ln());
        let e = Interval::exact(self.e);
        let r = Interval::exact(self.radius);
        let [s0, c0] = self.center.map(Interval::exact);
        let xy = if direction > 0 {
            let longitude = x.mul(c);
            if y.abs_upper() > POLE {
                return None;
            }
            // Qualify the actual tan/power/product arrangement, not just its
            // stable isometric equivalent. Extreme Gauss constructors can
            // overflow one factor while underflowing another to zero.
            let sine = sin_cos_bounds(y)?[0];
            let sine = Interval::from_bounds(sine.lower().max(-1.0), sine.upper().min(1.0));
            let exponent = 0.5 * self.c * self.e;
            let ratio = |s: f64| ((1.0 - self.e * s) / (1.0 + self.e * s)).powf(exponent);
            let largest_power = (0.5 * y.upper() + std::f64::consts::FRAC_PI_4)
                .tan()
                .powf(self.c);
            let largest_product = self.k * largest_power * ratio(sine.lower());
            if !largest_product.is_finite() || ratio(sine.upper()) <= 0.0 {
                return None;
            }
            let endpoint = |value: f64| {
                if is_literal_pole(value) {
                    Some(Interval::exact(value))
                } else {
                    let psi = conformal::isometric(Interval::exact(value), e)?
                        .mul(c)
                        .add(k);
                    Some(Interval::from_bounds(
                        psi.lower().sinh().atan(),
                        psi.upper().sinh().atan(),
                    ))
                }
            };
            let low = endpoint(y.lower())?;
            let high = endpoint(y.upper())?;
            let beta = Interval::from_bounds(low.lower().max(-POLE), high.upper().min(POLE));
            let [s, co] = sin_cos_bounds(beta)?;
            let [sl, cl] = sin_cos_bounds(longitude)?;
            let denominator = Interval::exact(1.0).add(s0.mul(s)).add(c0.mul(co).mul(cl));
            if denominator.lower() <= 0.0 {
                return None;
            }
            [
                r.mul(co).mul(sl).div(denominator),
                r.mul(c0.mul(s).sub(s0.mul(co).mul(cl))).div(denominator),
            ]
        } else {
            let u = x.div(r);
            let v = y.div(r);
            let squared = u.mul(u).add(v.mul(v));
            let axial = Interval::exact(1.0).sub(squared);
            let nx = c0.mul(axial).sub(Interval::exact(2.0).mul(s0).mul(v));
            let ny = Interval::exact(2.0).mul(u);
            let nz = s0.mul(axial).add(Interval::exact(2.0).mul(c0).mul(v));
            let longitude = angle(ny, nx)?;
            let beta = angle(nz, radius(nx, ny))?;
            if beta.abs_upper() >= POLE || longitude.abs_upper() >= std::f64::consts::PI {
                return None;
            }
            let psi = conformal::isometric(beta, Interval::exact(0.0))?
                .sub(k)
                .div(c);
            let phi = conformal::latitude(psi, e);
            // The fixed inverse starts at chi and contracts on this complete
            // ordinary bank. Preserve its actual twenty iterations and tolerance.
            let q = self.e * self.e / (1.0 - self.e * self.e);
            let residual = (1.0 + q) * (phi.abs_upper() + beta.abs_upper()) * q.powi(19);
            if !(q < 1.0 && residual < 1e-14) || phi.abs_upper() >= POLE {
                return None;
            }
            [longitude.div(c), phi]
        };
        let xy = xy.map(widen);
        let bank = if direction > 0 {
            x.mul(c).abs_upper() < std::f64::consts::PI && y.abs_upper() < POLE
        } else {
            true
        };
        xy.into_iter()
            .all(|v| v.lower().is_finite() && v.upper().is_finite())
            .then_some(ProjectionImage {
                xy,
                reversed: bank.then_some(false),
                domain_admitted: true,
            })
    }

    /// Optional reverse transport on this same principal branch.
    pub(in crate::crs) fn source_cover(
        &self,
        direction: i32,
        input: [Interval; 4],
        target: [Interval; 2],
    ) -> Option<[Interval; 2]> {
        if self.image(direction, input)?.reversed.is_none() {
            return Some([input[0], input[1]]);
        }
        let margin = Interval::from_bounds(-2e-10, 2e-10);
        let target = target.map(|v| v.add(margin));
        let opposite = self.image(direction.checked_neg()?, [
            target[0], target[1], input[2], input[3],
        ])?;
        Some(opposite.xy.map(|v| v.add(margin)))
    }
}
