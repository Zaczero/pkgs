//! Signed equal-area cone geometry with actual native/fixed inverse profiles.
//!
//! AEA and LEAC share their resolved cone and analytic authalic ordinate.
//! Installed native and fixed executors validate the inverse ratio even at the
//! apex. Native bracketing/series and fixed framing remain distinct.

use super::conic::{angle, radius};
use super::latitude::{Latitude, POLE, ROUNDING, widen};
use super::{ProjectionImage, sin_cos_bounds};
use crate::geometry::interval::Interval;

const PI: f64 = std::f64::consts::PI;

/// The actual inverse's pole and endpoint handling.
#[derive(Clone, Copy)]
pub(in crate::crs) enum InverseRule {
    /// Installed native inverse validates the ratio, including at zero radius.
    Native { tolerance: f64 },
    /// Fixed inverse validates even its apex and clamps small endpoint excess.
    Fixed { tolerance: f64 },
}

/// Actual signed cone coefficients and its directional scalar latitude owner.
#[derive(Clone, Copy)]
pub(in crate::crs) struct EqualAreaCone {
    /// Actual analytic normalized-q forward and directional inverse series.
    pub(in crate::crs) latitude: Latitude,
    /// Native n, c, dd and rho0, in the inner radial coordinate system.
    pub(in crate::crs) parameters: [f64; 4],
    /// Ordered inverse q divisors; forward uses their product.
    pub(in crate::crs) q_factors: [f64; 2],
    /// Native classic framing owns a; the fixed kernel applies it internally.
    pub(in crate::crs) plane_scale: f64,
    /// Constructor/executor-specific endpoint and apex semantics.
    pub(in crate::crs) inverse: InverseRule,
}

impl EqualAreaCone {
    /// Decode constructor-owned coefficients without identifying a family by name.
    pub(in crate::crs) fn capture(raw: proj_sys::GometryProjEqualAreaCone) -> Option<Self> {
        if !raw.inverse_tolerance.is_finite() || raw.inverse_tolerance < 0.0 {
            return None;
        }
        let inverse = InverseRule::Native {
            tolerance: raw.inverse_tolerance,
        };
        let result = Self {
            latitude: Latitude::capture(raw.latitude)?,
            parameters: raw.parameters,
            q_factors: [
                raw.sine_multiplier,
                if raw.latitude.kind != 0 {
                    raw.latitude.qp
                } else {
                    1.0
                },
            ],
            plane_scale: 1.0,
            inverse,
        };
        result.valid().then_some(result)
    }

    fn valid(&self) -> bool {
        let [n, _, dd, _] = self.parameters;
        self.parameters.into_iter().all(f64::is_finite)
            && n != 0.0
            && dd != 0.0
            && n.is_sign_negative() == dd.is_sign_negative()
            && self.q_factors[0].is_finite()
            && self.q_factors[0] != 0.0
            && self.q_factors[0].is_sign_negative() == n.is_sign_negative()
            && self.q_factors[1].is_finite()
            && self.q_factors[1] > 0.0
            && self.plane_scale.is_finite()
            && self.plane_scale > 0.0
    }

    fn radial(&self, ordinate: Interval) -> (Interval, bool) {
        let [_, c, dd, _] = self.parameters;
        let squared = Interval::exact(c).sub(
            ordinate
                .mul(Interval::exact(self.q_factors[1]))
                .mul(Interval::exact(self.q_factors[0])),
        );
        let admitted = squared.lower() >= 0.0;
        (
            Interval::from_bounds(squared.lower().max(0.0), squared.upper().max(0.0))
                .sqrt()
                .mul(Interval::exact(dd)),
            admitted,
        )
    }

    fn forward_ordinate(&self, longitude: Interval, ordinate: Interval) -> Option<[Interval; 2]> {
        let [n, _, _, origin] = self.parameters;
        let (rho, _) = self.radial(ordinate);
        let [sine, cosine] = sin_cos_bounds(longitude.mul(Interval::exact(n)))?;
        Some(
            [rho.mul(sine), Interval::exact(origin).sub(rho.mul(cosine))]
                .map(|value| widen(value.mul(Interval::exact(self.plane_scale)))),
        )
    }

    /// Actual signed radius and inverse q arithmetic, before pole handling.
    fn inverse_ordinate(&self, input: [Interval; 2]) -> (Interval, Interval, Option<Interval>) {
        let [n, c, dd, origin] = self.parameters;
        let x = input[0].div(Interval::exact(self.plane_scale));
        let y = Interval::exact(origin).sub(input[1].div(Interval::exact(self.plane_scale)));
        let rho = radius(x, y);
        let scaled = rho
            .mul(Interval::exact(n.signum()))
            .div(Interval::exact(dd));
        let squared = Interval::from_bounds(
            (scaled.lower().max(0.0) * scaled.lower().max(0.0))
                .next_down()
                .max(0.0),
            (scaled.upper().max(0.0) * scaled.upper().max(0.0)).next_up(),
        );
        let qs = Interval::exact(c)
            .sub(squared)
            .div(Interval::exact(self.q_factors[0]));
        let q = qs.div(Interval::exact(self.q_factors[1]));
        let longitude = angle(
            x.mul(Interval::exact(n.signum())),
            y.mul(Interval::exact(n.signum())),
        )
        .map(|angle| angle.div(Interval::exact(n)));
        (q, rho, longitude)
    }

    /// Complete finite-success envelope with separate native domain and bank facts.
    pub(in crate::crs) fn image(
        &self,
        direction: i32,
        input: [Interval; 4],
    ) -> Option<ProjectionImage> {
        if !self.valid() || !finite([input[0], input[1]]) {
            return None;
        }
        let input = [input[0], input[1]];
        if direction > 0 {
            let q = self.latitude.ordinate_range(1, input[1])?;
            let (rho, admitted) = self.radial(q);
            let xy = self.forward_ordinate(input[0], q)?;
            let theta = input[0].mul(Interval::exact(self.parameters[0]));
            let domain = admitted && finite(xy);
            let regular = domain
                && !rho.contains_zero()
                && input[1].abs_upper() < POLE
                && input[0].abs_upper() < PI
                && theta.abs_upper() < PI;
            return Some(ProjectionImage {
                xy,
                reversed: regular.then_some(false),
                domain_admitted: domain,
            });
        }
        let (q, rho, longitude) = self.inverse_ordinate(input);
        let clipped = Interval::from_bounds(q.lower().clamp(-1.0, 1.0), q.upper().clamp(-1.0, 1.0));
        let mut phi = self.latitude.ordinate_range(-1, clipped)?;
        let (InverseRule::Native { tolerance } | InverseRule::Fixed { tolerance }) = self.inverse;
        let domain = q.abs_upper().is_finite() && q.abs_upper() <= 1.0 + tolerance;
        let unsnapped = q.abs_upper() < 1.0 - ROUNDING.max(tolerance);
        phi = Interval::from_bounds(phi.lower().max(-POLE), phi.upper().min(POLE));
        let angular_bank = longitude.is_some();
        let raw_longitude = longitude.unwrap_or_else(|| {
            let bound = PI / self.parameters[0].abs();
            Interval::from_bounds(-bound, bound)
        });
        let regular = domain
            && angular_bank
            && unsnapped
            && rho.lower() > 0.0
            && raw_longitude.abs_upper() < PI
            && phi.abs_upper() < POLE;
        let longitude = if matches!(self.inverse, InverseRule::Fixed { .. })
            && raw_longitude.abs_upper() > PI
        {
            Interval::from_bounds(-PI, PI)
        } else {
            raw_longitude
        };
        let xy = [longitude, phi];
        Some(ProjectionImage {
            xy,
            reversed: regular.then_some(false),
            domain_admitted: domain && finite(xy),
        })
    }

    /// Bound preimages through the actual directional latitude relation.
    /// Apex/cut/pole-clamp uncertainty retains the complete supplied input.
    pub(in crate::crs) fn source_cover(
        &self,
        direction: i32,
        input: [Interval; 4],
        target: [Interval; 2],
    ) -> Option<[Interval; 2]> {
        if !self.valid() {
            return None;
        }
        if direction > 0 {
            if input[0]
                .mul(Interval::exact(self.parameters[0]))
                .abs_upper()
                >= PI
            {
                return Some([input[0], input[1]]);
            }
            let q = self.latitude.ordinate_range(1, input[1])?;
            let (rho, _) = self.radial(q);
            let allowance = 16.0
                * ROUNDING
                * (1.0 + rho.abs_upper() + self.parameters[3].abs())
                * self.plane_scale;
            if !allowance.is_finite() {
                return Some([input[0], input[1]]);
            }
            let target = target.map(|axis| axis.add(Interval::from_bounds(-allowance, allowance)));
            let (q, _, longitude) = self.inverse_ordinate(target);
            let Some(longitude) = longitude else {
                return Some([input[0], input[1]]);
            };
            let latitude = self.latitude.ordinate_preimage(1, q, input[1])?;
            Some([longitude, latitude])
        } else {
            if matches!(self.inverse, InverseRule::Fixed { .. })
                && self
                    .inverse_ordinate([input[0], input[1]])
                    .2
                    .is_none_or(|longitude| longitude.abs_upper() >= PI)
            {
                // Fixed execution has an inner adjlon before frame finalization.
                // Its other cone sectors cannot be discarded by forwarding only
                // one canonical target longitude.
                return Some([input[0], input[1]]);
            }
            if target[1].abs_upper() >= POLE - ROUNDING {
                return Some([input[0], input[1]]);
            }
            let [_, c, dd, origin] = self.parameters;
            let magnitude = radius(
                input[0].div(Interval::exact(self.plane_scale)),
                Interval::exact(origin).sub(input[1].div(Interval::exact(self.plane_scale))),
            )
            .div(Interval::exact(dd.abs()))
            .abs_upper();
            let margin = 16.0 * ROUNDING * (1.0 + c.abs() + magnitude * magnitude)
                / self.q_factors[0].abs()
                / self.q_factors[1];
            if !margin.is_finite() {
                return Some([input[0], input[1]]);
            }
            let q = self
                .latitude
                .ordinate_preimage(-1, target[1], Interval::from_bounds(-1.0, 1.0))?
                .add(Interval::from_bounds(-margin, margin));
            self.forward_ordinate(target[0], q)
                .or(Some([input[0], input[1]]))
        }
    }
}

fn finite(values: [Interval; 2]) -> bool {
    values
        .into_iter()
        .all(|value| value.lower().is_finite() && value.upper().is_finite())
}
