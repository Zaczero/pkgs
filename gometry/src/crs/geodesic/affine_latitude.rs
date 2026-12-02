//! Admitted affine latitude profiles, independent of longitude traversal.
//!
//! Pole-relative evaluation retains small colatitudes and end-relative source
//! parameters. Native Chart and literal coordinate paths share this latitude
//! profile even when their longitude branches differ.

use crate::geographic::{GeographicFrame, Latitude};

/// Angular extent used by the existing short-curve quadrature admission.
pub(super) const ONE_DEGREE: f64 = std::f64::consts::PI / 180.0;

/// Native latitude endpoints and the physical orientation of their affine path.
///
/// The cached native difference may overflow for unusually small angular units;
/// endpoint-scaled evaluation then retains the finite angular path.
#[derive(Clone, Copy, Debug)]
pub(super) struct AffineLatitude {
    start: f64,
    end: f64,
    delta: f64,
    pole: f64,
    signed_unit: f64,
}

impl AffineLatitude {
    /// Borrow the coordinate admission rule without changing stored records.
    pub(super) fn from_admitted(frame: GeographicFrame, start: f64, end: f64) -> Self {
        let start = Latitude::from_admitted(frame, start).get();
        let end = Latitude::from_admitted(frame, end).get();
        Self {
            start,
            end,
            delta: end - start,
            pole: frame.pole().abs(),
            signed_unit: frame.latitude_radians_per_unit() * frame.latitude_orientation_sign(),
        }
    }

    /// Original admitted start latitude in native angular units.
    pub(super) const fn start(&self) -> f64 {
        self.start
    }

    /// Original admitted end latitude in native angular units.
    pub(super) const fn end(&self) -> f64 {
        self.end
    }

    /// Rounded native end-minus-start difference, possibly infinite.
    pub(super) const fn delta(&self) -> f64 {
        self.delta
    }

    /// Positive native coordinate magnitude of either chart pole.
    pub(super) const fn pole(&self) -> f64 {
        self.pole
    }

    /// Radians per native unit, positive toward physical north.
    pub(super) const fn signed_unit(&self) -> f64 {
        self.signed_unit
    }

    /// Physical latitude rate per unit affine source parameter.
    pub(super) fn radians_rate(&self) -> f64 {
        if self.delta.is_finite() {
            self.delta * self.signed_unit
        } else {
            self.end * self.signed_unit - self.start * self.signed_unit
        }
    }

    /// Evaluate an admitted original fraction without rounding its latitude.
    ///
    /// The smaller of latitude and colatitude is evaluated first; sub-binary64
    /// angular factors remain rational so a later metric coefficient can recover
    /// their scale. Returned sine follows physical north and cosine is nonnegative.
    pub(super) fn sincos_exact(
        &self,
        parameter: &crate::geometry::ExactRational,
    ) -> crate::error::Result<[crate::geometry::ExactRational; 2]> {
        use crate::geometry::ExactRational;

        let start = ExactRational::from_f64(self.start);
        let latitude = start.try_add(
            &ExactRational::from_f64(self.end)
                .try_subtract(&start)?
                .try_product(parameter)?,
        )?;
        self.sincos_at_native(&latitude)
    }

    /// Condition a native latitude already admitted within the closed pole bounds.
    ///
    /// Endpoint-relative local continuation establishes these bounds before
    /// calling; this does not extend the affine source's original-fraction API.
    pub(super) fn sincos_at_native(
        &self,
        latitude: &crate::geometry::ExactRational,
    ) -> crate::error::Result<[crate::geometry::ExactRational; 2]> {
        use crate::geometry::ExactRational;
        use crate::geometry::numerics::product::ExactSign;

        let native_negative = latitude.sign() == ExactSign::Negative;
        let negative_magnitude;
        let magnitude = if native_negative {
            negative_magnitude = ExactRational::zero().try_subtract(latitude)?;
            &negative_magnitude
        } else {
            latitude
        };
        let colatitude = ExactRational::from_f64(self.pole).try_subtract(magnitude)?;
        let from_pole = colatitude.try_cmp(magnitude)?.is_le();
        let angle = if from_pole { &colatitude } else { magnitude }
            .try_product(&ExactRational::from_f64(self.signed_unit.abs()))?;
        let [sine, cosine] = if angle
            .try_cmp(&ExactRational::from_f64(f64::EPSILON.sqrt()))?
            .is_le()
        {
            [angle, ExactRational::one()]
        } else {
            let (sine, cosine) = angle.round()?.sin_cos();
            [
                ExactRational::from_f64(sine),
                ExactRational::from_f64(cosine),
            ]
        };
        let [sine, cosine] = if from_pole {
            [cosine, sine]
        } else {
            [sine, cosine]
        };
        let sine = if native_negative == self.signed_unit.is_sign_negative() {
            sine
        } else {
            ExactRational::zero().try_subtract(&sine)?
        };
        Ok([sine, cosine])
    }

    /// Admit the short affine-curve Gauss rule, including its pole and
    /// ellipsoid-axis conditioning.
    ///
    /// Rates are radians per original affine parameter; longitude retains the
    /// caller's complete traversal rather than a canonical endpoint difference.
    pub(super) fn admits_gl4(
        &self,
        longitude_rate: f64,
        latitude_rate: f64,
        axis_ratio: f64,
    ) -> bool {
        let colatitude0 = (self.pole - self.start.abs()) * self.signed_unit.abs();
        let colatitude1 = (self.pole - self.end.abs()) * self.signed_unit.abs();
        let crosses_equator =
            (self.start <= 0.0 && self.end >= 0.0) || (self.end <= 0.0 && self.start >= 0.0);
        let max_cos_latitude = if crosses_equator {
            1.0
        } else {
            colatitude0.max(colatitude1).sin()
        };
        let extent = latitude_rate
            .abs()
            .max(longitude_rate.abs() * max_cos_latitude);
        let colatitude = colatitude0.min(colatitude1);
        // Geodetic radii can change on an angular scale set by the axis
        // ratio, even far from a coordinate pole on a prolate ellipsoid.
        let eccentric_scale = axis_ratio.max(axis_ratio.recip());
        extent * eccentric_scale <= ONE_DEGREE && extent / colatitude <= 0.1
    }

    /// Sine/cosine of physical latitude from the chosen original endpoint.
    pub(super) fn sincos<const FROM_END: bool>(&self, parameter: f64) -> (f64, f64) {
        if self.delta.is_finite() {
            self.sincos_range::<false, FROM_END>(parameter)
        } else {
            self.sincos_range::<true, FROM_END>(parameter)
        }
    }

    /// Evaluate a quadrature range with its once-classified native span.
    ///
    /// `WIDE` is required when the native difference is infinite. `FROM_END`
    /// interprets the parameter from the original end without forming `1 - t`.
    // The exactly equatorial endpoint selects the incident pole gauge.
    pub(super) fn sincos_range<const WIDE: bool, const FROM_END: bool>(
        &self,
        parameter: f64,
    ) -> (f64, f64) {
        let orientation = 1.0_f64.copysign(self.signed_unit);
        if WIDE {
            let (start, end) = if FROM_END {
                (self.end, self.start)
            } else {
                (self.start, self.end)
            };
            let latitude = crate::geometry::interpolate_subdivision_ordinate(start, end, parameter)
                * orientation;
            let sign = 1.0_f64.copysign(latitude);
            let colatitude = (self.pole - latitude.abs()) * self.signed_unit.abs();
            let (sin, cos) = colatitude.sin_cos();
            return (sign * cos, sin);
        }

        let (latitude0, latitude1, latitude_delta) = if FROM_END {
            (self.end, self.start, -self.delta)
        } else {
            (self.start, self.end, self.delta)
        };
        let latitude0 = latitude0 * orientation;
        let latitude1 = latitude1 * orientation;
        let latitude_delta = latitude_delta * orientation;
        let latitude_unit = self.signed_unit * orientation;
        // At the equator, use the direction of travel to select the pole.
        let anchor_latitude = if latitude0 == 0.0 {
            latitude1
        } else {
            latitude0
        };
        let sign0 = 1.0_f64.copysign(anchor_latitude);
        let sign1 = 1.0_f64.copysign(latitude1);
        let crosses_equator =
            (latitude0 < 0.0 && latitude1 > 0.0) || (latitude1 < 0.0 && latitude0 > 0.0);
        let (anchor, parameter, sign) = if crosses_equator {
            let crossing = -latitude0 / latitude_delta;
            if parameter <= crossing {
                (latitude0, parameter, sign0)
            } else {
                (latitude1, parameter - 1.0, sign1)
            }
        } else {
            (latitude0, parameter, sign0)
        };
        let anchor_colatitude = self.pole - sign * anchor;
        let colatitude = (anchor_colatitude - sign * parameter * latitude_delta) * latitude_unit;
        let (sin_colatitude, cos_colatitude) = colatitude.sin_cos();
        (sign * cos_colatitude, sin_colatitude)
    }
}
