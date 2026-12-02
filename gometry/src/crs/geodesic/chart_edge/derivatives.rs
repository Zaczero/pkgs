//! Affine geographic path velocities, normalized rates and differential bounds.

use geographiclib_rs::Geodesic;

use super::bounds::{lower_product, upper_hypot, upper_product, upper_ratio, upper_sum};
use super::{ChartEdge, ChartEdgeDerivatives};
use crate::error::Result;
use crate::geographic::RetainedChartDisplacement;
use crate::geographic::retained_exact::sites::retained_delta_scaled;
use crate::geometry::interval::Interval as CertifiedInterval;
use crate::geometry::{
    ExactDyadic, SourceCurveDifferential, SourceCurveDifferentialBounds, round_ratio_with_work,
};
use crate::work::Work;

/// Factor angular rate magnitude out of affine-path velocity.
///
/// The returned positive scale has radian units; the normalized longitude/
/// latitude magnitudes have maximum one. A constant path returns `None`.
/// Delaying the scale preserves underflowing angular travel and overflowing
/// literal longitude.
pub(in crate::crs::geodesic) fn normalize_angular_rates(
    longitude: ExactDyadic,
    latitude: ExactDyadic,
    work: &mut impl Work,
) -> Result<Option<(ExactDyadic, [f64; 2])>> {
    let longitude = longitude.abs();
    let latitude = latitude.abs();
    if longitude.cmp_magnitude(&latitude).is_ge() {
        if longitude.is_zero() {
            return Ok(None);
        }
        let north = round_ratio_with_work(&latitude, &longitude, work)?;
        Ok(Some((longitude, [1.0, north])))
    } else {
        let east = round_ratio_with_work(&longitude, &latitude, work)?;
        Ok(Some((latitude, [east, 1.0])))
    }
}

/// East/north metres per chart parameter, from admitted angular coordinates.
///
/// The axis ratio is retained directly: `1 - eccentricity_squared` can round
/// to zero for an oblate ellipsoid with a positive minor axis. The positive
/// square sum also avoids cancellation near a pole.
#[expect(
    clippy::float_cmp,
    reason = "zero rates and pole radii are exact; an axis ratio of one identifies a sphere"
)]
pub(in crate::crs::geodesic) fn chart_velocity(
    semi_major: f64,
    axis_ratio: f64,
    sin_latitude: f64,
    cos_latitude: f64,
    longitude_rate: f64,
    latitude_rate: f64,
) -> (f64, f64) {
    let polar_sine = axis_ratio * sin_latitude;
    let denominator = if axis_ratio == 1.0 {
        1.0
    } else {
        // The exact denominator lies between the two axis factors. Retain
        // its positive lower bound when the trigonometric square sum rounds.
        (cos_latitude * cos_latitude + polar_sine * polar_sine)
            .sqrt()
            .max(axis_ratio.min(1.0))
    };
    let meridian_ratio = axis_ratio / denominator;
    let parallel_ratio = cos_latitude / denominator;
    let latitude_rate = latitude_rate / denominator;
    // On oblate ellipsoids these ratios are at most one. For large axes,
    // multiply them into the axis before a potentially tiny angular rate;
    // for small axes, form the dimensionless velocity before scaling it.
    let east = if parallel_ratio == 0.0 {
        0.0_f64.copysign(longitude_rate)
    } else if semi_major >= 1.0 {
        (semi_major * parallel_ratio) * longitude_rate
    } else {
        semi_major * (parallel_ratio * longitude_rate)
    };
    let north = if latitude_rate == 0.0 {
        0.0_f64.copysign(latitude_rate)
    } else if semi_major >= 1.0 {
        ((semi_major * meridian_ratio) * meridian_ratio) * latitude_rate
    } else {
        semi_major * (meridian_ratio * (meridian_ratio * latitude_rate))
    };
    (east, north)
}

pub(in crate::crs::geodesic) fn chart_edge_differential(
    edge: &ChartEdge,
    geodesic: &Geodesic,
    parameter: f64,
) -> SourceCurveDifferential {
    let differential = edge.derivatives(parameter, geodesic);
    SourceCurveDifferential {
        speed: differential.speed,
        azimuth: differential.azimuth,
    }
}

pub(in crate::crs::geodesic) fn chart_edge_differential_bounds(
    edge: &ChartEdge,
    geodesic: &Geodesic,
) -> SourceCurveDifferentialBounds {
    edge.differential_bounds(geodesic)
}

pub(super) fn retained_longitude_radians(
    longitude: RetainedChartDisplacement,
    axis: crate::geographic::PeriodicAxis,
    orientation: f64,
    native_delta: f64,
) -> f64 {
    let radians_per_unit = axis.radians_per_unit();
    let ordinary = native_delta * radians_per_unit * orientation;
    if ordinary.is_finite() {
        return ordinary;
    }
    retained_delta_scaled(
        longitude.endpoints()[0].get(),
        longitude.endpoints()[1].get(),
        axis.period(),
        longitude.periods(),
        radians_per_unit * orientation,
    )
}

impl ChartEdge {
    /// Whether a nonzero original angular rate lost normal binary64 range.
    pub(in crate::crs::geodesic) fn needs_conditioned_spherical_differential(&self) -> bool {
        (self.longitude_delta_native != 0.0 && !self.longitude_delta.is_normal())
            || (self.latitude.delta() != 0.0 && !self.latitude.radians_rate().is_normal())
    }

    /// Recover a spherical velocity whose angular rates narrowed to zero before
    /// a large surface scale could make its physical speed representable.
    pub(in crate::crs::geodesic) fn conditioned_spherical_differential(
        &self,
        parameter: f64,
        geodesic: &Geodesic,
        extent: f64,
    ) -> Result<SourceCurveDifferential> {
        let [longitude, latitude] = self.exact_angular_rates(&mut crate::work::Unmetered)?;
        let longitude = longitude.try_product(&ExactDyadic::from_f64(
            self.frame.longitude_orientation_sign(),
        ))?;
        let (_, cosine) = self.latitude.sincos::<false>(parameter);
        let axis = ExactDyadic::from_f64(geodesic.a).try_product(&ExactDyadic::from_f64(extent))?;
        let east = longitude
            .try_product(&ExactDyadic::from_f64(cosine))?
            .try_product(&axis)?;
        let north = latitude.try_product(&axis)?;
        let round_signed = |value: ExactDyadic| -> Result<f64> {
            let negative = value.negative;
            let magnitude = crate::geometry::round_nonnegative_distance(value.abs())?;
            Ok(if negative { -magnitude } else { magnitude })
        };
        let east = round_signed(east)?;
        let north = round_signed(north)?;
        Ok(SourceCurveDifferential {
            speed: east.hypot(north),
            azimuth: east.atan2(north),
        })
    }

    /// Bound spherical velocity and covariant acceleration while retaining
    /// sub-binary64 angular rates until the work axis has been applied.
    pub(in crate::crs::geodesic) fn conditioned_spherical_bounds(
        &self,
        geodesic: &Geodesic,
        extent: f64,
    ) -> Result<SourceCurveDifferentialBounds> {
        let [longitude, latitude] = self.exact_angular_rates(&mut crate::work::Unmetered)?;
        let angular = longitude
            .abs()
            .try_add(latitude.abs())?
            .try_product(&ExactDyadic::from_f64(extent.abs()))?;
        let axis = ExactDyadic::from_f64(geodesic.a);
        let speed = angular.try_product(&axis)?;
        // For spherical longitude/latitude coordinates, the covariant
        // acceleration is bounded by R * (|dλ| + |dφ|)^2.
        let acceleration = angular.try_product(&angular)?.try_product(&axis)?;
        let round_upper = |value: ExactDyadic| -> Result<f64> {
            let rounded = crate::geometry::round_nonnegative_distance(value.clone())?;
            if !rounded.is_finite() {
                return Ok(rounded);
            }
            let represented = ExactDyadic::from_f64(rounded);
            Ok(if represented.cmp(&value).is_lt() {
                rounded.next_up()
            } else {
                rounded
            })
        };
        Ok(SourceCurveDifferentialBounds {
            speed: round_upper(speed)?,
            covariant_acceleration: round_upper(acceleration)?,
        })
    }

    pub(in crate::crs::geodesic) fn derivatives(
        self,
        parameter: f64,
        geodesic: &Geodesic,
    ) -> ChartEdgeDerivatives {
        #[cfg(test)]
        let e2 = geodesic.f * (2.0 - geodesic.f);
        let dphi = self.latitude.radians_rate();
        let dlambda = self.longitude_delta;
        let (sin_latitude, cos_latitude) = self.latitude.sincos::<false>(parameter);
        let axis_ratio = 1.0 - geodesic.f;
        let (east, north) = chart_velocity(
            geodesic.a,
            axis_ratio,
            sin_latitude,
            cos_latitude,
            dlambda,
            dphi,
        );
        let speed = east.hypot(north);
        if speed == 0.0 {
            return ChartEdgeDerivatives {
                speed,
                #[cfg(test)]
                acceleration: 0.0,
                azimuth: 0.0,
            };
        }
        #[cfg(test)]
        let east_derivative = -north * sin_latitude * dlambda;
        #[cfg(test)]
        let north_derivative = {
            let polar_sine = axis_ratio * sin_latitude;
            let w2 = cos_latitude * cos_latitude + polar_sine * polar_sine;
            dphi * 3.0 * e2 * sin_latitude * cos_latitude * north / w2
        };
        #[cfg(test)]
        let acceleration = east_derivative.hypot(north_derivative);
        let azimuth = east.atan2(north);
        ChartEdgeDerivatives {
            speed,
            #[cfg(test)]
            acceleration,
            azimuth,
        }
    }

    pub(in crate::crs::geodesic) fn differential_bounds(
        self,
        geodesic: &Geodesic,
    ) -> SourceCurveDifferentialBounds {
        let one = CertifiedInterval::exact(1.0);
        let flattening = CertifiedInterval::exact(geodesic.f);
        let q = flattening.mul(CertifiedInterval::exact(2.0).sub(flattening));
        let c = one.sub(q);
        let d_min = 1.0_f64.min(c.lower());
        let d_min_root = CertifiedInterval::exact(d_min).sqrt();
        let semi_major = CertifiedInterval::exact(geodesic.a);
        let n_max = semi_major.div(d_min_root).upper();
        let m_max = semi_major
            .mul(CertifiedInterval::exact(c.upper()))
            .div(CertifiedInterval::exact(d_min).mul(d_min_root))
            .upper();
        let q_abs = q.max_abs_upper();
        let latitude_rate = if self.latitude.delta().is_finite() {
            let latitude_delta = CertifiedInterval::exact(self.latitude.end())
                .sub(CertifiedInterval::exact(self.latitude.start()))
                .abs_upper();
            CertifiedInterval::exact(latitude_delta)
                .mul(CertifiedInterval::exact(self.latitude.signed_unit().abs()))
                .upper()
        } else {
            let unit = CertifiedInterval::exact(self.latitude.signed_unit());
            CertifiedInterval::exact(self.latitude.end())
                .mul(unit)
                .sub(CertifiedInterval::exact(self.latitude.start()).mul(unit))
                .max_abs_upper()
        };
        let longitude_rate = if self.longitude_delta_native.is_finite() {
            CertifiedInterval::from_bounds(
                self.longitude_delta_native.next_down(),
                self.longitude_delta_native.next_up(),
            )
            .mul(CertifiedInterval::exact(
                self.frame.longitude().radians_per_unit(),
            ))
            .max_abs_upper()
        } else {
            self.longitude_delta.abs().next_up()
        };
        let east_speed = self.east_speed_upper(n_max, longitude_rate);
        let speed = if self.is_parallel() {
            east_speed
        } else {
            upper_hypot(east_speed, upper_product(m_max, latitude_rate))
        };
        let east_north_acceleration = upper_hypot(
            upper_product(latitude_rate, longitude_rate),
            upper_ratio(
                upper_product(
                    upper_product(3.0, q_abs),
                    upper_product(latitude_rate, latitude_rate),
                ),
                lower_product(2.0, d_min),
            ),
        );
        let acceleration = upper_product(m_max, east_north_acceleration);
        let covariant_acceleration = upper_sum(acceleration, upper_product(speed, longitude_rate));
        SourceCurveDifferentialBounds {
            speed,
            covariant_acceleration,
        }
    }
}
