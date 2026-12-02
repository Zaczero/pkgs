//! Source-conditioned geographic travel at the native publication limit.
//!
//! This is the differential limit of selected-surface direct travel. Admission
//! keeps its quadratic correction below native coordinate resolution, including
//! longitude conditioning near a pole.

use super::radius::DiskRadius;
use crate::crs::GeodesicMetric;
use crate::error::Result;
use crate::geometry::{ExactDyadic, ExactRational, Point};

/// Local metric coefficients in selected-semimajor-axis units per native unit.
pub(super) struct NativeTangent {
    /// Positive east-distance coefficient; native axis direction is separate.
    pub(super) longitude: ExactDyadic,
    /// Positive north-distance coefficient.
    pub(super) latitude: ExactDyadic,
    orientation: [f64; 2],
}

impl NativeTangent {
    /// Resolve tiny travel in a local polar frame before narrowing the center.
    ///
    /// For axis ratio `k = 1-f` and colatitude `δ`, the unit ellipsoid has
    /// `W² = k² + (1-k²) sin²δ`, `N = 1/W` and `M = k²/W³`. Both radii
    /// therefore equal `1/k` at the pole, with relative variation
    /// `O((δ/k)²)`. Restrict `δ < 4*EPSILON*k` and unit-axis travel below
    /// `4*EPSILON`: the carried polar angle is below `8*EPSILON*k`, so
    /// metric variation and the polar curvature correction remain below
    /// binary64 working resolution. Radial latitude and longitude remain
    /// source-relative until their native publication.
    pub(super) fn polar_local(
        metric: &GeodesicMetric,
        center: Point,
        radius: DiskRadius,
        direction: Point,
    ) -> Result<Option<(Point, f64)>> {
        let frame = metric.frame;
        let flattening = metric.geodesic.f;
        if center.y.abs() >= frame.pole() || !(0.0..1.0).contains(&flattening) {
            return Ok(None);
        }
        let axis = 1.0 - flattening;
        let native_gap = frame.pole() - center.y.abs();
        let gap = native_gap * frame.latitude_radians_per_unit();
        let gap_limit = 4.0 * f64::EPSILON * axis;
        if !(gap > 0.0 && gap < gap_limit) {
            return Ok(None);
        }
        let length = direction.x.hypot(direction.y).next_up();
        if !length.is_finite()
            || !radius
                .temporary_dyadic()
                .try_product(&ExactDyadic::from_f64(length))?
                .cmp(&ExactDyadic::from_f64(4.0 * f64::EPSILON))
                .is_lt()
        {
            return Ok(None);
        }
        let ratio = ExactRational::new(
            radius
                .temporary_dyadic()
                .try_product(&ExactDyadic::from_f64(axis))?,
            ExactDyadic::from_f64(native_gap)
                .try_product(&ExactDyadic::from_f64(frame.latitude_radians_per_unit()))?,
        )?;
        let hemisphere = center.y.signum() * frame.latitude_orientation_sign();
        let east = ratio.try_product(&ExactRational::from_f64(direction.x))?;
        let north = ExactRational::one().try_subtract(
            &ratio.try_product(&ExactRational::from_f64(hemisphere * direction.y))?,
        )?;
        let (turn, radial) = retained_direction(&east, &north, direction.x)?;
        let latitude = ExactRational::from_f64(frame.pole())
            .try_subtract(
                &ExactRational::from_f64(native_gap)
                    .try_product(&ExactRational::from_dyadic(radial.temporary_dyadic()))?,
            )?
            .try_product(&ExactRational::from_f64(center.y.signum()))?
            .round()?;
        let longitude = turn
            .try_quotient(&ExactRational::from_f64(
                frame.longitude().radians_per_unit(),
            ))?
            .try_product(&ExactRational::from_f64(frame.longitude_orientation_sign()))?
            .try_add(&ExactRational::from_f64(center.x))?
            .round()?;
        let published_turn = ExactRational::from_f64(longitude)
            .try_subtract(&ExactRational::from_f64(center.x))?
            .try_product(&ExactRational::from_f64(
                frame.longitude().radians_per_unit() * frame.longitude_orientation_sign(),
            ))?
            .round()?;
        Ok(Some((
            Point::new_raw_xy(longitude, latitude),
            hemisphere * published_turn,
        )))
    }

    /// Complete generated footprints must satisfy the same differential limit
    /// as their requested radius, including outward native-grid repairs.
    pub(super) fn admits_footprint(
        metric: &GeodesicMetric,
        center: Point,
        points: impl IntoIterator<Item = Point>,
    ) -> Result<bool> {
        let Some(latitude_limit) = latitude_angle_limit(metric, center)? else {
            return Ok(false);
        };
        let longitude_limit = ExactDyadic::from_f64(f64::EPSILON);
        for point in points {
            let longitude = ExactDyadic::from_f64(point.x)
                .try_subtract(ExactDyadic::from_f64(center.x))?
                .abs()
                .try_product(&ExactDyadic::from_f64(
                    metric.frame.longitude().radians_per_unit(),
                ))?;
            let latitude = ExactDyadic::from_f64(point.y)
                .try_subtract(ExactDyadic::from_f64(center.y))?
                .abs()
                .try_product(&ExactDyadic::from_f64(
                    metric.frame.latitude_radians_per_unit(),
                ))?;
            if !longitude.cmp(&longitude_limit).is_lt() || !latitude.cmp(&latitude_limit).is_lt() {
                return Ok(false);
            }
        }
        Ok(true)
    }

    /// Admit the differential when its remainder is below publication scale.
    pub(super) fn new(
        metric: &GeodesicMetric,
        center: Point,
        radius: DiskRadius,
    ) -> Result<Option<Self>> {
        let angle = radius.scaled(1.0);
        if angle >= f64::EPSILON {
            return Ok(None);
        }
        let frame = metric.frame;
        let colatitude = (frame.pole() - center.y.abs()) * frame.latitude_radians_per_unit();
        if colatitude == 0.0 {
            return Ok(None);
        }
        let Some(latitude_limit) = latitude_angle_limit(metric, center)? else {
            return Ok(None);
        };
        let cos_latitude = colatitude.sin();
        let sin_latitude = (center.y * frame.latitude_radians_per_unit()).sin();
        let axis_ratio = 1.0 - metric.geodesic.f;
        // Positive terms retain a nearly flat ellipsoid's polar denominator;
        // 1 - f*(2-f)*sin²φ can round it to zero. Keep the meridional ratio's
        // products wide as well, rather than squaring a large prolate factor.
        let denominator = cos_latitude.hypot(axis_ratio * sin_latitude);
        let inverse = ExactDyadic::from_f64(1.0 / denominator);
        let longitude_per_radian = ExactDyadic::from_f64(cos_latitude).try_product(&inverse)?;
        let ratio = ExactDyadic::from_f64(axis_ratio / denominator);
        let latitude_per_radian = ratio.try_product(&ratio)?.try_product(&inverse)?;
        let retained = radius.temporary_dyadic();
        if !retained
            .cmp(&longitude_per_radian.try_product(&ExactDyadic::from_f64(f64::EPSILON))?)
            .is_lt()
            || !retained
                .cmp(&latitude_per_radian.try_product(&latitude_limit)?)
                .is_lt()
        {
            return Ok(None);
        }
        let longitude = ExactDyadic::from_f64(frame.longitude().radians_per_unit())
            .try_product(&longitude_per_radian)?;
        let latitude = ExactDyadic::from_f64(frame.latitude_radians_per_unit())
            .try_product(&latitude_per_radian)?;
        Ok(Some(Self {
            longitude,
            latitude,
            orientation: [
                frame.longitude_orientation_sign(),
                frame.latitude_orientation_sign(),
            ],
        }))
    }

    /// Native semiaxes before any binary64 coordinate rounding.
    pub(super) fn semiaxes(&self, radius: DiskRadius) -> Result<[ExactRational; 2]> {
        let value = radius.temporary_dyadic();
        Ok([
            ExactRational::new(value.clone(), self.longitude.clone())?,
            ExactRational::new(value, self.latitude.clone())?,
        ])
    }

    /// Direct-travel sample in a unit physical east/north direction.
    ///
    /// Retain displacement through native coordinate addition before rounding;
    /// cancellation can expose bits below the displacement's standalone ULP.
    pub(super) fn at(&self, center: Point, radius: DiskRadius, direction: Point) -> Result<Point> {
        let [longitude, latitude] = self.semiaxes(radius)?;
        let longitude = longitude
            .try_product(&ExactRational::from_f64(direction.x * self.orientation[0]))?
            .try_add(&ExactRational::from_f64(center.x))?
            .round()?;
        let latitude = latitude
            .try_product(&ExactRational::from_f64(direction.y * self.orientation[1]))?
            .try_add(&ExactRational::from_f64(center.y))?
            .round()?;
        Ok(Point::new_raw_xy(longitude, latitude))
    }
}

/// Retain a two-component direction and its magnitude before native unit scaling.
///
/// Normalization occurs after exact cancellation. An angle below binary64
/// range remains rational when later coordinate-unit scaling can expose it.
pub(super) fn retained_direction(
    y: &ExactRational,
    x: &ExactRational,
    zero_sign: f64,
) -> Result<(ExactRational, DiskRadius)> {
    let y_magnitude = DiskRadius::from_rational_magnitude(y)?;
    let x_magnitude = DiskRadius::from_rational_magnitude(x)?;
    let maximum = if y_magnitude.compare(x_magnitude).is_lt() {
        x_magnitude
    } else {
        y_magnitude
    };
    if maximum.is_zero() {
        return Ok((ExactRational::zero(), maximum));
    }
    let sign = |value: &ExactRational| -> Result<f64> {
        Ok(if value.try_cmp(&ExactRational::zero())?.is_lt() {
            -1.0
        } else {
            1.0
        })
    };
    let y_scaled = if y_magnitude.is_zero() {
        0.0_f64.copysign(zero_sign)
    } else {
        sign(y)? * y_magnitude.ratio(maximum)
    };
    let x_scaled = sign(x)? * x_magnitude.ratio(maximum);
    let magnitude = maximum.product(y_scaled.hypot(x_scaled))?;
    let angle = if y_scaled == 0.0 && !y_magnitude.is_zero() {
        let small = y.try_quotient(x)?;
        if sign(x)? < 0.0 {
            ExactRational::from_f64(std::f64::consts::PI.copysign(zero_sign)).try_add(&small)?
        } else {
            small
        }
    } else if x_scaled == 0.0 && !x_magnitude.is_zero() {
        let correction = x.try_quotient(y)?;
        ExactRational::from_f64(std::f64::consts::FRAC_PI_2.copysign(zero_sign))
            .try_subtract(&correction)?
    } else {
        ExactRational::from_f64(y_scaled.atan2(x_scaled))
    };
    Ok((angle, magnitude))
}

/// Latitude travel is conditioned by both the pole distance and the positive
/// semiaxis ratio. Longitude travel separately stays below one angular epsilon.
/// The scaled limit remains positive even when its binary64 display underflows.
fn latitude_angle_limit(metric: &GeodesicMetric, center: Point) -> Result<Option<ExactDyadic>> {
    let colatitude =
        (metric.frame.pole() - center.y.abs()) * metric.frame.latitude_radians_per_unit();
    if colatitude == 0.0 {
        return Ok(None);
    }
    let axis_ratio = 1.0 - metric.geodesic.f;
    let conditioning = colatitude.sin().min(axis_ratio).min(1.0 / axis_ratio);
    Ok(Some(
        ExactDyadic::from_f64(conditioning).try_product(&ExactDyadic::from_f64(f64::EPSILON))?,
    ))
}
