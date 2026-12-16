//! Ellipsoidal rhumb-line (loxodrome) solutions on the CRS ellipsoid.
//!
//! A rhumb line is straight in Mercator space, so the inverse problem reads
//! the isometric-latitude/longitude slope and rescales the Mercator length
//! by the divided difference of rectifying latitude with respect to
//! isometric latitude — GeographicLib's `Rhumb` formulation with the
//! order-6 third-flattening rectifying series (`AuxLatitude.cpp`), which is
//! good to ~10 nm on WGS84. The port keeps the exact closed-form isometric
//! latitude and the series rectifying latitude for Earth-like flattenings.
//! Wider admitted oblate shapes use the geodesic meridian to evaluate and
//! invert rectifying latitude. The east-west limit uses divided differences
//! instead of the collapsing
//! `Δμ/Δψ` quotient. Differential-tested against GeographicLib
//! `RhumbSolve -p 10` vectors in `tests/test_linear_extras.py`.
//!
//! The order-6 sine series (`series`) and the divided-difference slope are
//! evaluated with the Clenshaw / three-term recurrences GeographicLib uses
//! (one `sin_cos` per base angle, then algebraic advancement of the
//! harmonics) instead of a fresh libm `sin`/`cos` per harmonic. The
//! recurrence is a few ULP from a naïve independent-`sin` sum — well below
//! the ~10 nm series-truncation floor and *closer* to GeographicLib, which
//! evaluates the same series the same way (pinned by
//! `tests/test_linear_extras.py` and the Rust unit tests below).
//!
//! Each public operation resolves a prepared per-CRS [`RhumbEllipsoid`] once
//! through the thread-local cache (`with_rhumb`) so a bulk call reuses the
//! order-6 coefficient tables and eccentricity across every row, and the
//! bearing/distance/destination kernels are split so none pays the other's
//! series/slope/`atan2` work.

use std::f64::consts::FRAC_PI_2;

use geographiclib_rs::{DirectGeodesic as _, Geodesic, InverseGeodesic as _};

use crate::crs::RuntimeState;
use crate::crs::cache::{
    CRS_RHUMB_CACHE, CRS_RHUMB_CACHE_CAPACITY, CachedRhumbEllipsoid, ensure_thread_caches_current,
    lru_insert, lru_promote,
};
use crate::crs::error::CrsError;
use crate::crs::geodesic::ensure_geographic_lonlat;
use crate::crs::local::{bearing_from_azimuth, normalize_longitude};
use crate::error::Result;
use crate::geographic::GeodeticPole;

#[derive(Clone, Copy)]
enum RhumbCalculation {
    Bearing,
    Destination,
    Distance,
}

impl RhumbCalculation {
    const fn name(self) -> &'static str {
        match self {
            Self::Bearing => "rhumb bearing",
            Self::Destination => "rhumb destination",
            Self::Distance => "rhumb distance",
        }
    }
}

/// Above this flattening, use the admitted geodesic backend for meridians
/// instead of relying on the rectifying-latitude series.
const MAX_SERIES_FLATTENING: f64 = 1.0 / 150.0;

/// Rhumb working constants for one ellipsoid: eccentricity, rectifying
/// radius, and the order-6 rectifying-latitude series in both directions.
pub(in crate::crs) struct RhumbEllipsoid {
    e2: f64,
    /// Eccentricity `sqrt(e2)`, precomputed once so the per-inverse
    /// `isometric`/`slope` calls never repeat the square root.
    e: f64,
    /// Rectifying radius (meters): meridian length is `pi * radius`.
    radius: f64,
    /// `phi -> mu` series coefficients (geodetic to rectifying).
    to_mu: [f64; 6],
    /// `mu -> phi` series coefficients (rectifying to geodetic).
    to_phi: [f64; 6],
    /// Meridional backend for admitted shapes outside the rhumb series domain.
    meridian: Option<Box<Geodesic>>,
}

impl RhumbEllipsoid {
    /// Exact spherical specialization of the rhumb series.
    const fn sphere(radius: f64) -> Self {
        Self {
            e2: 0.0,
            e: 0.0,
            radius,
            to_mu: [0.0; 6],
            to_phi: [0.0; 6],
            meridian: None,
        }
    }

    #[cfg(test)]
    fn for_crs(crs: &str) -> Result<Self> {
        let state = crate::crs::runtime_state_snapshot()?;
        let shape = super::geodesic::ellipsoid_shape_at(crs, &state)?;
        Self::from_shape(shape)
    }

    fn for_crs_at(crs: &str, state: &RuntimeState) -> Result<Self> {
        let shape = super::geodesic::ellipsoid_shape_at(crs, state)?;
        Self::from_shape(shape)
    }

    fn from_shape(shape: super::geodesic::EllipsoidShape) -> Result<Self> {
        let f = shape.flattening;
        if !(0.0..=super::geodesic::GEODESIC_SERIES_MAX_FLATTENING).contains(&f) {
            return Err(CrsError::message(format!(
                "rhumb operations require an admitted spherical or oblate ellipsoid, got {f}"
            )));
        }
        // Third flattening; every coefficient below is a polynomial in it
        // (GeographicLib `AuxLatitude.cpp`, order 6).
        let n = f / (2.0 - f);
        let n2 = n * n;
        let to_mu = [
            n * (-1.5 + n2 * (9.0 / 16.0 + n2 * (-3.0 / 32.0))),
            n2 * (15.0 / 16.0 + n2 * (-15.0 / 32.0 + n2 * (135.0 / 2048.0))),
            n2 * n * (-35.0 / 48.0 + n2 * (105.0 / 256.0)),
            n2 * n2 * (315.0 / 512.0 + n2 * (-189.0 / 512.0)),
            n2 * n2 * n * (-693.0 / 1280.0),
            n2 * n2 * n2 * (1001.0 / 2048.0),
        ];
        let to_phi = [
            n * (1.5 + n2 * (-27.0 / 32.0 + n2 * (269.0 / 512.0))),
            n2 * (21.0 / 16.0 + n2 * (-55.0 / 32.0 + n2 * (6759.0 / 4096.0))),
            n2 * n * (151.0 / 96.0 + n2 * (-417.0 / 128.0)),
            n2 * n2 * (1097.0 / 512.0 + n2 * (-15543.0 / 2560.0)),
            n2 * n2 * n * (8011.0 / 2560.0),
            n2 * n2 * n2 * (293_393.0 / 61440.0),
        ];
        let e2 = f * (2.0 - f);
        let meridian =
            (f > MAX_SERIES_FLATTENING).then(|| Box::new(Geodesic::new(shape.semi_major.get(), f)));
        let radius = meridian.as_deref().map_or_else(
            || {
                shape.semi_major.get() / (1.0 + n)
                    * (1.0 + n2 * (0.25 + n2 * (1.0 / 64.0 + n2 / 256.0)))
            },
            |geodesic| {
                let quarter_meridian: f64 = geodesic.inverse(0.0, 0.0, 90.0, 0.0);
                quarter_meridian / FRAC_PI_2
            },
        );
        Ok(Self {
            e2,
            e: e2.sqrt(),
            radius,
            to_mu,
            to_phi,
            meridian,
        })
    }

    /// Isometric latitude from latitude in degrees (exact closed form);
    /// signed infinity at the exact poles — `tan(pi/2)` is finite in `f64`,
    /// so the pole must branch on the degree value.
    fn isometric(&self, latitude: f64) -> f64 {
        if GeodeticPole::at_degrees(latitude).is_some() {
            return f64::INFINITY.copysign(latitude);
        }
        let phi = latitude.to_radians();
        phi.tan().asinh() - self.e * (self.e * phi.sin()).atanh()
    }

    /// Rectifying latitude `mu` (radians) from geodetic `phi`.
    fn rectifying(&self, phi: f64) -> f64 {
        let Some(geodesic) = self.meridian.as_deref() else {
            return series(phi, &self.to_mu);
        };
        let latitude = phi.to_degrees().clamp(-90.0, 90.0);
        let distance: f64 = geodesic.inverse(0.0, 0.0, latitude, 0.0);
        distance.copysign(phi) / self.radius
    }

    /// Geodetic latitude `phi` from rectifying `mu`.
    fn geodetic(&self, mu: f64) -> f64 {
        let Some(geodesic) = self.meridian.as_deref() else {
            return series(mu, &self.to_phi);
        };
        let (latitude, _): (f64, f64) = geodesic.direct(0.0, 0.0, 0.0, mu * self.radius);
        latitude.to_radians()
    }

    /// The slope `Dmu/Dpsi` between two latitudes — the factor that turns a
    /// Mercator length into a rectifying (true meter) length. The series
    /// path uses cancellation-free differences. The meridian path uses its
    /// local derivative for separations below binary64's useful scale.
    /// Equal latitudes take the analytic east-west limit.
    fn slope(&self, phi1: f64, phi2: f64) -> f64 {
        let dphi = phi2 - phi1;
        if dphi == 0.0 {
            if let Some(geodesic) = &self.meridian {
                let sine = phi1.sin();
                let denominator = (1.0 - self.e2 * sine * sine).sqrt();
                return geodesic.a / self.radius * phi1.cos() / denominator;
            }
            let mut dmu_dphi = 1.0;
            for (index, coefficient) in self.to_mu.iter().enumerate() {
                let m = 2.0 * index.wrapping_add(1) as f64;
                dmu_dphi += coefficient * m * (m * phi1).cos();
            }
            let sin_phi = phi1.sin();
            let dpsi_dphi = (1.0 - self.e2) / (phi1.cos() * (1.0 - self.e2 * sin_phi * sin_phi));
            return dmu_dphi / dpsi_dphi;
        }
        let (mu_diff, psi_diff) = self.differences(phi1, phi2);
        mu_diff / psi_diff
    }

    /// Cancellation-free rectifying and isometric latitude differences.
    fn differences(&self, phi1: f64, phi2: f64) -> (f64, f64) {
        self.differences_with_delta(phi1, phi2, phi2 - phi1)
    }

    fn differences_with_delta(&self, phi1: f64, phi2: f64, dphi: f64) -> (f64, f64) {
        if dphi == 0.0 {
            return (0.0, 0.0);
        }
        let mid = f64::midpoint(phi1, phi2);
        let mu_diff = self.meridian.as_deref().map_or_else(
            || {
                // Evaluate the sine-series difference without subtracting nearby
                // values; the harmonic sequences use three-term recurrences.
                let cos_a = (2.0 * mid).cos();
                let (sin_b, cos_b) = dphi.sin_cos();
                let two_cos_a = 2.0 * cos_a;
                let two_cos_b = 2.0 * cos_b;
                // cos(k a): C_0 = 1, C_1 = cos a ; sin(k b): S_0 = 0, S_1 = sin b.
                let (mut cos_prev, mut cos_k) = (1.0, cos_a);
                let (mut sin_prev, mut sin_k) = (0.0, sin_b);
                let mut mu_diff = dphi;
                for coefficient in self.to_mu {
                    mu_diff += coefficient * 2.0 * cos_k * sin_k;
                    let cos_next = two_cos_a * cos_k - cos_prev;
                    cos_prev = cos_k;
                    cos_k = cos_next;
                    let sin_next = two_cos_b * sin_k - sin_prev;
                    sin_prev = sin_k;
                    sin_k = sin_next;
                }
                mu_diff
            },
            |geodesic| {
                if dphi.abs() <= f64::EPSILON.sqrt() {
                    // Midpoint integration has relative error O(dphi²); at
                    // this scale it avoids losing a short degree conversion.
                    let sine = mid.sin();
                    let denominator = (1.0 - self.e2 * sine * sine).sqrt();
                    let meridional =
                        geodesic.a * (1.0 - self.e2) / (denominator * denominator * denominator);
                    dphi * (meridional / self.radius)
                } else {
                    let first = phi1.to_degrees().clamp(-90.0, 90.0);
                    let second = phi2.to_degrees().clamp(-90.0, 90.0);
                    let distance: f64 = geodesic.inverse(first, 0.0, second, 0.0);
                    distance.copysign(dphi) / self.radius
                }
            },
        );
        // psi2 - psi1 via the subtraction identities:
        // asinh a - asinh b = asinh(a sqrt(1+b²) - b sqrt(1+a²)), with the
        // same-sign argument rewritten as (a-b)(a+b)/(a sqrt(1+b²) +
        // b sqrt(1+a²)) and tan b - tan a = sin(dphi)/(cos a cos b);
        // atanh u2 - atanh u1 = atanh((u2-u1)/(1 - u1 u2)) with
        // sin b - sin a in product form.
        let (t1, t2) = (phi1.tan(), phi2.tan());
        let (h1, h2) = ((1.0 + t1 * t1).sqrt(), (1.0 + t2 * t2).sqrt());
        let dt = dphi.sin() / (phi1.cos() * phi2.cos());
        let asinh_diff = if t1 * t2 > 0.0 {
            (dt * (t2 + t1) / (t2 * h1 + t1 * h2)).asinh()
        } else {
            (t2 * h1 - t1 * h2).asinh()
        };
        let (u1, u2) = (self.e * phi1.sin(), self.e * phi2.sin());
        let du = self.e * 2.0 * mid.cos() * (dphi / 2.0).sin();
        let atanh_diff = (du / (1.0 - u1 * u2)).atanh();
        (mu_diff, asinh_diff - self.e * atanh_diff)
    }
}

/// Clenshaw evaluation of the sine series `sum_{k=1}^{6} c[k-1] sin(k theta)`.
///
/// One `sin_cos` of the base angle, then the three-term recurrence
/// GeographicLib and the transverse-Mercator kernel (`in_core::tmerc::clens`)
/// use — never a fresh libm `sin` per harmonic.
fn clenshaw_sine(theta: f64, coefficients: &[f64; 6]) -> f64 {
    let (sin_theta, cos_theta) = theta.sin_cos();
    let two_cos = 2.0 * cos_theta;
    let mut h2 = 0.0_f64;
    let mut h1 = coefficients[5];
    let mut h = h1;
    for &coefficient in coefficients[..5].iter().rev() {
        h = -h2 + two_cos * h1 + coefficient;
        h2 = h1;
        h1 = h;
    }
    sin_theta * h
}

/// `theta + sum c[k] sin(2 (k + 1) theta)` — the auxiliary-latitude series,
/// evaluated by Clenshaw over the doubled angle (`sin(k (2 theta))`).
fn series(theta: f64, coefficients: &[f64; 6]) -> f64 {
    theta + clenshaw_sine(2.0 * theta, coefficients)
}

/// Shortest longitude delta `lon1 -> lon2` in degrees, in `(-180, 180]`
/// (an exact 180-degree tie takes the east-going rhumb, like
/// GeographicLib).
fn shortest_lon_delta(lon1: f64, lon2: f64) -> f64 {
    let delta = lon2 - lon1;
    if delta > 180.0 {
        delta - 360.0
    } else if delta <= -180.0 {
        delta + 360.0
    } else {
        delta
    }
}

pub(in crate::crs) fn with_rhumb_at<T>(
    crs: &str,
    state: &RuntimeState,
    f: impl FnOnce(&RhumbEllipsoid) -> Result<T>,
) -> Result<T> {
    ensure_thread_caches_current(state);
    // Resolve a miss before borrowing this cache: building the rhumb
    // ellipsoid consults the geodesic/info caches, whose generation check can
    // clear this cache while another thread changes runtime configuration.
    let hit = CRS_RHUMB_CACHE.with(|cache| {
        let mut cache = cache.borrow_mut();
        lru_promote(&mut cache, |item| item.definition == crs)
    });
    if hit {
        return CRS_RHUMB_CACHE.with(|cache| {
            let cache = cache.borrow();
            f(&cache
                .last()
                .expect("a promoted rhumb ellipsoid is the MRU tail")
                .ellipsoid)
        });
    }

    let entry = CachedRhumbEllipsoid {
        definition: crs.into(),
        ellipsoid: RhumbEllipsoid::for_crs_at(crs, state)?,
    };
    ensure_thread_caches_current(state);
    // The miss path resolves through the CRS-info and geodesic caches, not
    // this thread-local rhumb cache.
    CRS_RHUMB_CACHE.with(|cache| {
        let mut cache = cache.borrow_mut();
        let entry = lru_insert(&mut cache, CRS_RHUMB_CACHE_CAPACITY, entry);
        f(&entry.ellipsoid)
    })
}

/// Rhumb-line distance (meters) between two lon/lat points.
///
/// Distance-only: no `atan2` azimuth is computed.
pub(crate) fn distance_rhumb_crs_at(
    crs: &str,
    lon1: f64,
    lat1: f64,
    lon2: f64,
    lat2: f64,
    state: &RuntimeState,
) -> Result<f64> {
    ensure_geographic_lonlat(lon1, lat1)?;
    ensure_geographic_lonlat(lon2, lat2)?;
    with_rhumb_at(crs, state, |ellipsoid| {
        distance_rhumb_on_ellipsoid(ellipsoid, lon1, lat1, lon2, lat2)
    })
}

/// Rhumb distance on the resolved measuring surface, preserving metric selection.
#[expect(
    clippy::float_cmp,
    reason = "identical latitudes and poles select analytic rhumb paths"
)]
pub(crate) fn distance_rhumb_metric(
    metric: &super::GeodesicMetric,
    lon1: f64,
    lat1: f64,
    lon2: f64,
    lat2: f64,
) -> Result<f64> {
    let Some(radius) = metric.spherical_radius() else {
        return distance_rhumb_crs_at(&metric.crs, lon1, lat1, lon2, lat2, &metric.state);
    };
    ensure_geographic_lonlat(lon1, lat1)?;
    ensure_geographic_lonlat(lon2, lat2)?;
    let delta_lon = shortest_lon_delta(lon1, lon2).abs();
    if delta_lon == 0.0 && lat1 == lat2 {
        return Ok(0.0);
    }
    if delta_lon == 0.0
        || GeodeticPole::at_degrees(lat1).is_some()
        || GeodeticPole::at_degrees(lat2).is_some()
    {
        let angular = (lat2 - lat1).abs().to_radians();
        let scaled = angular * radius.get();
        if angular.is_normal() && scaled.is_normal() {
            return Ok(scaled);
        }
        let delta_lat = crate::geometry::ExactDyadic::from_f64(lat2)
            .try_subtract(crate::geometry::ExactDyadic::from_f64(lat1))?
            .abs()
            .try_product(&crate::geometry::ExactDyadic::from_f64(
                std::f64::consts::PI / 180.0,
            ))?;
        return crate::geometry::round_nonnegative_distance(
            delta_lat.try_product(&crate::geometry::ExactDyadic::from_f64(radius.get()))?,
        );
    }
    if lat1 == lat2 {
        // On a spherical parallel the rhumb is an arc of its latitude circle.
        // Use a wide product when a binary64 intermediate loses range.
        let cosine = lat1.to_radians().cos();
        let angular = delta_lon.to_radians() * cosine;
        let scaled = angular * radius.get();
        if angular.is_normal() && scaled.is_normal() {
            return Ok(scaled);
        }
        let distance = crate::geometry::ExactDyadic::from_f64(delta_lon)
            .try_product(&crate::geometry::ExactDyadic::from_f64(
                std::f64::consts::PI / 180.0,
            ))?
            .try_product(&crate::geometry::ExactDyadic::from_f64(cosine))?
            .try_product(&crate::geometry::ExactDyadic::from_f64(radius.get()))?;
        return crate::geometry::round_nonnegative_distance(distance);
    }
    if !delta_lon.to_radians().is_normal() && !(lat2 - lat1).to_radians().is_normal() {
        // At this scale the sphere is locally Euclidean to much better than
        // binary64 precision; retain both angular displacements until scaling.
        let radians_per_degree =
            crate::geometry::ExactDyadic::from_f64(std::f64::consts::PI / 180.0);
        let delta_lon =
            crate::geometry::ExactDyadic::from_f64(delta_lon).try_product(&radians_per_degree)?;
        let delta_lat = crate::geometry::ExactDyadic::from_f64(lat2)
            .try_subtract(crate::geometry::ExactDyadic::from_f64(lat1))?
            .abs()
            .try_product(&radians_per_degree)?;
        let radius = crate::geometry::ExactDyadic::from_f64(radius.get());
        let east = delta_lon
            .try_product(&crate::geometry::ExactDyadic::from_f64(
                lat1.to_radians().cos(),
            ))?
            .try_product(&radius)?;
        let north = delta_lat.try_product(&radius)?;
        let squared = east
            .try_product(&east)?
            .try_add(north.try_product(&north)?)?;
        return crate::geometry::round_sqrt_ratio(&squared, &crate::geometry::ExactDyadic::one());
    }
    let angular = spherical_rhumb_angular_distance(lon1, lat1, lon2, lat2)?;
    let scaled = angular * radius.get();
    if angular.is_normal() && scaled.is_normal() {
        return Ok(scaled);
    }
    crate::geometry::round_nonnegative_distance(
        crate::geometry::ExactDyadic::from_f64(angular)
            .try_product(&crate::geometry::ExactDyadic::from_f64(radius.get()))?,
    )
}

/// Rhumb length on the unit sphere before applying the physical radius.
fn spherical_rhumb_angular_distance(lon1: f64, lat1: f64, lon2: f64, lat2: f64) -> Result<f64> {
    distance_rhumb_on_ellipsoid(&RhumbEllipsoid::sphere(1.0), lon1, lat1, lon2, lat2)
}

/// A pole has no preferred longitude. A rhumb leaving one must follow the
/// other endpoint's meridian. Keep the start convention for two poles.
pub(crate) const fn rhumb_departure_longitude(lon1: f64, lat1: f64, lon2: f64, lat2: f64) -> f64 {
    if GeodeticPole::at_degrees(lat1).is_some() && GeodeticPole::at_degrees(lat2).is_none() {
        lon2
    } else {
        lon1
    }
}

/// Interpolate a rhumb route on the selected surface.
///
/// The returned fraction is clamped to the source endpoints. On a sphere the
/// route length remains in angular units until the physical distance ratio is
/// known, so an overflowing total does not discard a finite interior step.
pub(crate) fn rhumb_point_between_metric(
    metric: &super::GeodesicMetric,
    lon1: f64,
    lat1: f64,
    lon2: f64,
    lat2: f64,
    distance: f64,
    normalized: bool,
) -> Result<Option<(f64, f64, f64)>> {
    use std::cmp::Ordering;

    use crate::geometry::{ExactDyadic, ExactRational};

    ensure_geographic_lonlat(lon1, lat1)?;
    ensure_geographic_lonlat(lon2, lat2)?;
    let radius = metric.spherical_radius();
    let route_length = if radius.is_some() {
        spherical_rhumb_angular_distance(lon1, lat1, lon2, lat2)?
    } else {
        distance_rhumb_metric(metric, lon1, lat1, lon2, lat2)?
    };
    let ratio = if normalized {
        distance.clamp(0.0, 1.0)
    } else if distance <= 0.0 || route_length.abs().to_bits() == 0 {
        0.0
    } else if let Some(radius) = radius {
        let total = ExactDyadic::from_f64(route_length)
            .try_product(&ExactDyadic::from_f64(radius.get()))?;
        let distance = ExactDyadic::from_f64(distance);
        if distance.cmp(&total) == Ordering::Less {
            ExactRational::from_dyadic(distance)
                .try_quotient(&ExactRational::from_dyadic(total))?
                .round()?
        } else {
            1.0
        }
    } else {
        (distance / route_length).clamp(0.0, 1.0)
    };
    if ratio.abs().to_bits() == 0.0_f64.to_bits() {
        return Ok(Some((lon1, lat1, ratio)));
    }
    if ratio.to_bits() == 1.0_f64.to_bits() {
        return Ok(Some((lon2, lat2, ratio)));
    }
    let lon1 = rhumb_departure_longitude(lon1, lat1, lon2, lat2);
    let bearing = rhumb_bearing_metric(metric, lon1, lat1, lon2, lat2)?;
    let destination = if radius.is_some() {
        rhumb_destination_on_ellipsoid(
            &RhumbEllipsoid::sphere(1.0),
            lon1,
            lat1,
            bearing,
            route_length * ratio,
        )?
    } else {
        rhumb_destination_metric(metric, lon1, lat1, bearing, route_length * ratio)?
    };
    Ok(destination.map(|(lon, lat)| (lon, lat, ratio)))
}

fn distance_rhumb_on_ellipsoid(
    ellipsoid: &RhumbEllipsoid,
    lon1: f64,
    lat1: f64,
    lon2: f64,
    lat2: f64,
) -> Result<f64> {
    let lambda12 = shortest_lon_delta(lon1, lon2).to_radians();
    let phi1 = lat1.to_radians();
    let phi2 = lat2.to_radians();
    let dphi = (lat2 - lat1).to_radians();
    let distance =
        if GeodeticPole::at_degrees(lat1).is_some() || GeodeticPole::at_degrees(lat2).is_some() {
            // At a pole the route is the meridian; Mercator coordinates diverge.
            let (mu_diff, _) = ellipsoid.differences_with_delta(phi1, phi2, dphi);
            mu_diff.abs() * ellipsoid.radius
        } else {
            let (mu_diff, dpsi) = ellipsoid.differences_with_delta(phi1, phi2, dphi);
            let squared = lambda12 * lambda12 + dpsi * dpsi;
            let mercator =
                if squared.is_finite() && (squared != 0.0 || (lambda12 == 0.0 && dpsi == 0.0)) {
                    squared.sqrt()
                } else {
                    lambda12.hypot(dpsi)
                };
            if dpsi == 0.0 {
                mercator * ellipsoid.slope(phi1, phi2) * ellipsoid.radius
            } else {
                mercator * (mu_diff / dpsi) * ellipsoid.radius
            }
        };
    finite(distance, RhumbCalculation::Distance)
}

#[cfg(test)]
pub(crate) fn distance_rhumb_crs(
    crs: &str,
    lon1: f64,
    lat1: f64,
    lon2: f64,
    lat2: f64,
) -> Result<f64> {
    let state = crate::crs::runtime_state_snapshot()?;
    distance_rhumb_crs_at(crs, lon1, lat1, lon2, lat2, &state)
}

/// Constant rhumb bearing (degrees clockwise from north, `0..360`) from one
/// lon/lat point to another.
///
/// Bearing-only: no rectifying series, slope, or distance is computed.
pub(crate) fn rhumb_bearing_crs_at(
    crs: &str,
    lon1: f64,
    lat1: f64,
    lon2: f64,
    lat2: f64,
    state: &RuntimeState,
) -> Result<f64> {
    ensure_geographic_lonlat(lon1, lat1)?;
    ensure_geographic_lonlat(lon2, lat2)?;
    let azimuth = with_rhumb_at(crs, state, |ellipsoid| {
        rhumb_azimuth_on_ellipsoid(ellipsoid, lon1, lat1, lon2, lat2)
    })?;
    Ok(bearing_from_azimuth(azimuth))
}

/// Rhumb bearing on the resolved measuring spheroid.
pub(crate) fn rhumb_bearing_metric(
    metric: &super::GeodesicMetric,
    lon1: f64,
    lat1: f64,
    lon2: f64,
    lat2: f64,
) -> Result<f64> {
    if metric.spherical_radius().is_none() {
        return rhumb_bearing_crs_at(&metric.crs, lon1, lat1, lon2, lat2, &metric.state);
    }
    ensure_geographic_lonlat(lon1, lat1)?;
    ensure_geographic_lonlat(lon2, lat2)?;
    // Bearing depends on flattening, not physical radius.
    let ellipsoid = RhumbEllipsoid::sphere(1.0);
    let azimuth = rhumb_azimuth_on_ellipsoid(&ellipsoid, lon1, lat1, lon2, lat2)?;
    Ok(bearing_from_azimuth(azimuth))
}

fn rhumb_azimuth_on_ellipsoid(
    ellipsoid: &RhumbEllipsoid,
    lon1: f64,
    lat1: f64,
    lon2: f64,
    lat2: f64,
) -> Result<f64> {
    let psi1 = ellipsoid.isometric(lat1);
    let psi2 = ellipsoid.isometric(lat2);
    let lambda12 = shortest_lon_delta(lon1, lon2).to_radians();
    let mut dpsi = psi2 - psi1;
    // Pole isometrics are infinite and must retain their meridian limit.
    #[expect(
        clippy::float_cmp,
        reason = "exact lat equality is the zero-delta short-circuit for isometric"
    )]
    let lats_differ = lat1 != lat2;
    if lats_differ
        && dpsi.is_finite()
        && psi1.is_finite()
        && psi2.is_finite()
        && dpsi.abs() <= 64.0 * f64::EPSILON * psi1.abs().max(psi2.abs()).max(1.0)
    {
        dpsi = ellipsoid
            .differences_with_delta(
                lat1.to_radians(),
                lat2.to_radians(),
                (lat2 - lat1).to_radians(),
            )
            .1;
    }
    finite(lambda12.atan2(dpsi).to_degrees(), RhumbCalculation::Bearing)
}

#[cfg(test)]
pub(crate) fn rhumb_bearing_crs(
    crs: &str,
    lon1: f64,
    lat1: f64,
    lon2: f64,
    lat2: f64,
) -> Result<f64> {
    let state = crate::crs::runtime_state_snapshot()?;
    rhumb_bearing_crs_at(crs, lon1, lat1, lon2, lat2, &state)
}

/// Destination lon/lat along a constant `bearing` for `meters` (direct
/// problem). `None` when the path would cross a pole — the destination
/// longitude is indeterminate there (GeographicLib reports `NaN`).
pub(crate) fn rhumb_destination_crs_at(
    crs: &str,
    lon: f64,
    lat: f64,
    bearing: f64,
    meters: f64,
    state: &RuntimeState,
) -> Result<Option<(f64, f64)>> {
    ensure_geographic_lonlat(lon, lat)?;
    with_rhumb_at(crs, state, |ellipsoid| {
        rhumb_destination_on_ellipsoid(ellipsoid, lon, lat, bearing, meters)
    })
}

/// Rhumb destination on the resolved measuring spheroid.
pub(crate) fn rhumb_destination_metric(
    metric: &super::GeodesicMetric,
    lon: f64,
    lat: f64,
    bearing: f64,
    meters: f64,
) -> Result<Option<(f64, f64)>> {
    let Some(radius) = metric.spherical_radius() else {
        return rhumb_destination_crs_at(&metric.crs, lon, lat, bearing, meters, &metric.state);
    };
    ensure_geographic_lonlat(lon, lat)?;
    rhumb_destination_on_ellipsoid(
        &RhumbEllipsoid::sphere(radius.get()),
        lon,
        lat,
        bearing,
        meters,
    )
}

#[expect(
    clippy::float_cmp,
    reason = "exact pole arrivals and zero eastward travel select their analytic paths"
)]
fn rhumb_destination_on_ellipsoid(
    ellipsoid: &RhumbEllipsoid,
    lon: f64,
    lat: f64,
    bearing: f64,
    meters: f64,
) -> Result<Option<(f64, f64)>> {
    let phi1 = lat.to_radians();
    // Degree-exact components preserve meridional and east-west courses.
    let (sin_alpha, cos_alpha) = crate::crs::sincos_degrees(bearing, 0.0);
    let arc = meters / ellipsoid.radius;
    let east = arc * sin_alpha;
    let mu2 = ellipsoid.rectifying(phi1) + arc * cos_alpha;
    if mu2.abs() > FRAC_PI_2 || (mu2.abs() == FRAC_PI_2 && east != 0.0) {
        return Ok(None);
    }
    let phi2 = ellipsoid.geodetic(mu2);
    let dlon = if east == 0.0 {
        0.0
    } else {
        (east / ellipsoid.slope(phi1, phi2)).to_degrees()
    };
    let lat2 = finite(phi2.to_degrees(), RhumbCalculation::Destination)?.clamp(-90.0, 90.0);
    let lon2 = finite(
        normalize_longitude(lon + dlon),
        RhumbCalculation::Destination,
    )?;
    Ok(Some((lon2, lat2)))
}

#[cfg(test)]
pub(crate) fn rhumb_destination_crs(
    crs: &str,
    lon: f64,
    lat: f64,
    bearing: f64,
    meters: f64,
) -> Result<Option<(f64, f64)>> {
    let state = crate::crs::runtime_state_snapshot()?;
    rhumb_destination_crs_at(crs, lon, lat, bearing, meters, &state)
}

fn finite(value: f64, operation: RhumbCalculation) -> Result<f64> {
    if value.is_finite() {
        Ok(value)
    } else {
        Err(CrsError::invalid(format!(
            "{} calculation failed",
            operation.name()
        )))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native PROJ FFI")]
    fn selected_sphere_rhumb_preserves_scaled_extreme_distances() {
        let mut model = crate::crs::metric_model(Some("OGC:CRS84")).unwrap();
        let crate::crs::MetricModel::Geodesic { sphere, .. } = &mut model else {
            panic!("CRS84 supplies a geographic metric");
        };
        *sphere = Some(crate::crs::SelectedSphere::Radius(
            crate::crs::SphereRadius::new(1e308).unwrap(),
        ));
        let metric = crate::crs::GeodesicMetric::from_model(&model).unwrap();
        assert!(
            distance_rhumb_metric(&metric, 0.0, 0.0, 180.0, 60.0)
                .unwrap()
                .is_infinite()
        );
        let tiny = f64::from_bits(1);
        let one_axis = (tiny * 1e308) * (std::f64::consts::PI / 180.0);
        let meridian = distance_rhumb_metric(&metric, 0.0, 0.0, 0.0, tiny).unwrap();
        let diagonal = distance_rhumb_metric(&metric, 0.0, 0.0, tiny, tiny).unwrap();
        assert!((meridian / one_axis - 1.0).abs() < 1e-12);
        assert!((diagonal / (one_axis * std::f64::consts::SQRT_2) - 1.0).abs() < 1e-12);
    }

    /// Naïve reference: `theta + sum c_k sin(2k theta)` with an independent
    /// libm `sin` per harmonic (the pre-Clenshaw form).
    fn series_naive(theta: f64, coefficients: &[f64; 6]) -> f64 {
        let mut value = theta;
        for (index, coefficient) in coefficients.iter().enumerate() {
            value += coefficient * (2.0 * index.wrapping_add(1) as f64 * theta).sin();
        }
        value
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native PROJ FFI")]
    fn clenshaw_series_matches_the_naive_sum_within_a_few_ulp() {
        let ellipsoid = RhumbEllipsoid::for_crs("EPSG:4326").unwrap();
        let mut max_ulp = 0_i64;
        for step in -155..=155 {
            let theta = f64::from(step) * 0.01;
            for coefficients in [&ellipsoid.to_mu, &ellipsoid.to_phi] {
                let clenshaw = series(theta, coefficients);
                let naive = series_naive(theta, coefficients);
                let ulps = (clenshaw.to_bits() as i64 - naive.to_bits() as i64).abs();
                max_ulp = max_ulp.max(ulps);
                assert!(
                    (clenshaw - naive).abs() <= 8.0 * f64::EPSILON,
                    "theta={theta} clenshaw={clenshaw} naive={naive}"
                );
            }
        }
        // A handful of ULP at most: the recurrence is cancellation-safe here.
        assert!(
            max_ulp <= 4,
            "series drifted {max_ulp} ULP from the naive sum"
        );
    }

    /// Divided-difference slope with an independent libm `sin`/`cos` per
    /// harmonic (the pre-recurrence form of `RhumbEllipsoid::slope`).
    fn slope_naive(ellipsoid: &RhumbEllipsoid, phi1: f64, phi2: f64) -> f64 {
        let dphi = phi2 - phi1;
        let mid = f64::midpoint(phi1, phi2);
        let mut mu_diff = dphi;
        for (index, coefficient) in ellipsoid.to_mu.iter().enumerate() {
            let m = 2.0 * index.wrapping_add(1) as f64;
            mu_diff += coefficient * 2.0 * (m * mid).cos() * (m * dphi / 2.0).sin();
        }
        let (t1, t2) = (phi1.tan(), phi2.tan());
        let (h1, h2) = ((1.0 + t1 * t1).sqrt(), (1.0 + t2 * t2).sqrt());
        let dt = dphi.sin() / (phi1.cos() * phi2.cos());
        let asinh_diff = if t1 * t2 > 0.0 {
            (dt * (t2 + t1) / (t2 * h1 + t1 * h2)).asinh()
        } else {
            (t2 * h1 - t1 * h2).asinh()
        };
        let (u1, u2) = (ellipsoid.e * phi1.sin(), ellipsoid.e * phi2.sin());
        let du = ellipsoid.e * 2.0 * mid.cos() * (dphi / 2.0).sin();
        let atanh_diff = (du / (1.0 - u1 * u2)).atanh();
        mu_diff / (asinh_diff - ellipsoid.e * atanh_diff)
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native PROJ FFI")]
    fn recurrence_slope_matches_the_naive_trig_form() {
        let ellipsoid = RhumbEllipsoid::for_crs("EPSG:4326").unwrap();
        for a in -80..=80 {
            for delta in [1, 5, 25, 60] {
                let phi1 = f64::from(a).to_radians();
                let phi2 = f64::from(a + delta).to_radians();
                let refactored = ellipsoid.slope(phi1, phi2);
                let naive = slope_naive(&ellipsoid, phi1, phi2);
                assert!(
                    (refactored - naive).abs() <= 1e-12 * naive.abs().max(1.0),
                    "phi1={phi1} phi2={phi2} refactored={refactored} naive={naive}"
                );
            }
        }
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native PROJ FFI")]
    fn split_distance_matches_a_naive_full_inverse() {
        // The distance-only kernel must equal a naïve inverse built from the
        // faithful `isometric` plus the pre-refactor series/slope — proof that
        // the Clenshaw/recurrence rewrite did not shift the answer.
        let ellipsoid = RhumbEllipsoid::for_crs("EPSG:4326").unwrap();
        let cases: [(f64, f64, f64, f64); 4] = [
            (-73.7781, 40.6413, -0.4543, 51.4700),
            (2.3522, 48.8566, 139.6917, 35.6895),
            (-58.0, -34.6, 18.4, -33.9),
            (10.0, 0.0, 10.0, 45.0),
        ];
        for &(lon1, lat1, lon2, lat2) in &cases {
            let phi1 = lat1.to_radians();
            let phi2 = lat2.to_radians();
            let psi1 = ellipsoid.isometric(lat1);
            let psi2 = ellipsoid.isometric(lat2);
            let lambda12 = shortest_lon_delta(lon1, lon2).to_radians();
            let dpsi = psi2 - psi1;
            let naive = if psi1.is_infinite() || psi2.is_infinite() {
                (series_naive(phi2, &ellipsoid.to_mu) - series_naive(phi1, &ellipsoid.to_mu)).abs()
                    * ellipsoid.radius
            } else {
                (lambda12 * lambda12 + dpsi * dpsi).sqrt()
                    * slope_naive(&ellipsoid, phi1, phi2)
                    * ellipsoid.radius
            };
            let refactored = distance_rhumb_crs("EPSG:4326", lon1, lat1, lon2, lat2).unwrap();
            assert!(
                (refactored - naive).abs() <= 1e-6 * naive.abs().max(1.0),
                "({lon1},{lat1})->({lon2},{lat2}) refactored={refactored} naive={naive}"
            );
        }
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native PROJ FFI")]
    fn rhumb_destination_round_trips_the_inverse() {
        let (lon0, lat0) = (-73.7781_f64, 40.6413_f64);
        let (lon1, lat1) = (2.3522_f64, 48.8566_f64);
        let distance = distance_rhumb_crs("EPSG:4326", lon0, lat0, lon1, lat1).unwrap();
        let bearing = rhumb_bearing_crs("EPSG:4326", lon0, lat0, lon1, lat1).unwrap();
        let (lon2, lat2) = rhumb_destination_crs("EPSG:4326", lon0, lat0, bearing, distance)
            .unwrap()
            .expect("non-polar rhumb has a destination");
        assert!((lon2 - lon1).abs() < 1e-6, "lon {lon2} vs {lon1}");
        assert!((lat2 - lat1).abs() < 1e-6, "lat {lat2} vs {lat1}");
    }
}
