//! Selected-metric supporting disks for unconstrained surface neighborhoods.
//!
//! A spherical cap seeds a safeguarded ellipsoidal equal-distance solve.
//! Supporting residuals, center conditioning and the selected cap branch are
//! checked separately. A declined solve requests geometric subdivision; it
//! does not certify a seed edge or change the metric used by its consumer.

use geographiclib_rs::DirectGeodesic as _;

use crate::crs::{GeodesicMetric, inverse_distance_azimuths};
use crate::error::Result;
use crate::geographic::GeographicFrame;
use crate::geometry::{GeodesicNumericalPolicy, GeometryErrorKind, Point};

/// Operation-local disk metric, normalized independently of physical radius.
///
/// Equal-distance and opposite-site comparisons are invariant under uniform
/// scale. Keeping the ellipsoid at unit semimajor axis prevents physical metre
/// overflow or underflow from changing mesh incidence.
pub(super) struct SurfaceMetric<'metric> {
    selected: &'metric GeodesicMetric,
    backend: DiskBackend,
}

enum DiskBackend {
    Angular,
    UnitEllipsoid(Box<geographiclib_rs::Geodesic>),
}

impl<'metric> SurfaceMetric<'metric> {
    pub(super) fn new(selected: &'metric GeodesicMetric) -> Self {
        let backend = if selected.geodesic.f.abs() <= 0.0 {
            DiskBackend::Angular
        } else {
            DiskBackend::UnitEllipsoid(Box::new(geographiclib_rs::Geodesic::new(
                1.0,
                selected.geodesic.f,
            )))
        };
        Self { selected, backend }
    }

    /// Selected measuring surface for physical area and tangent evaluation.
    pub(super) const fn selected(&self) -> &'metric GeodesicMetric {
        self.selected
    }

    fn distance(&self, center: Point, site: Point) -> Result<f64> {
        match &self.backend {
            DiskBackend::Angular => {
                let center = self
                    .selected
                    .frame
                    .point_from_geodesic(center)
                    .map_err(|error| GeometryErrorKind::message(error.to_string()))?;
                angular_distance(self.selected.frame, center, site)
            },
            DiskBackend::UnitEllipsoid(backend) => {
                let site = greenwich(self.selected.frame, site)?;
                Ok(inverse_distance_azimuths(backend, center.x, center.y, site.x, site.y).0)
            },
        }
    }
}

/// One resolved small-cap branch bound to its operation's disk metric.
#[derive(Clone, Copy)]
pub(super) struct SurfaceDisk<'metric> {
    metric: &'metric SurfaceMetric<'metric>,
    /// GeographicLib's Greenwich-degree coordinates.
    center: Point,
    /// Angular distance or unit-semimajor-axis ellipsoid distance.
    radius: f64,
    allowance: f64,
}

/// The opposite vertex relative to a resolved metric circumdisk.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum DiskLocation {
    Outside,
    Tied,
    Inside,
}

impl<'metric> SurfaceDisk<'metric> {
    pub(super) fn native_center(&self) -> Result<Point> {
        self.metric
            .selected
            .frame
            .point_from_geodesic(self.center)
            .map_err(|error| GeometryErrorKind::message(error.to_string()))
    }

    /// Resolve the local branch through three admitted original-model corners.
    ///
    /// `None` requests subdivision of an ill-conditioned neighborhood. It is
    /// not an empty-disk result. The caller separately checks the retained
    /// diagonal's embedding and the opposite corner.
    pub(super) fn through(
        metric: &'metric SurfaceMetric<'metric>,
        corners: [Point; 3],
    ) -> Result<Option<Self>> {
        let frame = metric.selected.frame;
        let [a, b, c] = corners;
        let [ka, kb, kc] = corners.map(|point| frame.quotient_vertex(point.x, point.y));
        if ka == kb {
            return Self::through_pair(metric, [a, c]);
        }
        if ka == kc || kb == kc {
            return Self::through_pair(metric, [a, b]);
        }
        let Some(seed) = crate::geographic::source_circumcenter(frame, corners)? else {
            return Ok(None);
        };
        let backend = match &metric.backend {
            DiskBackend::Angular => {
                let distances = corners.map(|point| angular_distance(frame, seed, point));
                let [a, b, c] = distances;
                let [a, b, c] = [a?, b?, c?];
                let low = a.min(b).min(c);
                let high = a.max(b).max(c);
                let floor = 3.0 * GeodesicNumericalPolicy::BACKEND_RELATIVE;
                if high - low > floor {
                    return Ok(None);
                }
                return Ok(Some(Self {
                    metric,
                    center: greenwich(frame, seed)?,
                    radius: 0.5 * low + 0.5 * high,
                    allowance: high - low + floor,
                }));
            },
            DiskBackend::UnitEllipsoid(backend) => backend,
        };
        let [a, b, c] = [
            greenwich(frame, a)?,
            greenwich(frame, b)?,
            greenwich(frame, c)?,
        ];
        let ray = |point: Point| {
            let (slon, clon) = point.x.to_radians().sin_cos();
            let (slat, clat) = point.y.to_radians().sin_cos();
            [clat * clon, clat * slon, slat]
        };
        let center = greenwich(frame, seed)?;
        let normal = ray(center);
        let policy = GeodesicNumericalPolicy::new(1.0);
        let floor = policy.evaluation_allowance(3.0);
        let mut center = center;
        let mut state = samples(backend, center, [a, b, c]);
        let mut residual = state.residual();
        loop {
            let Some(correction) = state.correction() else {
                return Ok(None);
            };
            let position_error = norm2(correction);
            if residual <= floor && position_error <= policy.minimum_gap() {
                let radius = state.minimum_radius() * 0.5 + state.maximum_radius() * 0.5;
                if !radius.is_finite() || radius <= 0.0 {
                    return Ok(None);
                }
                return Ok(Some(Self {
                    metric,
                    center,
                    radius,
                    allowance: residual + 2.0 * position_error + floor,
                }));
            }
            if !residual.is_finite() || !position_error.is_finite() {
                return Ok(None);
            }
            // Successful iterations halve the supporting residual. Backtracking
            // ends at the metric's numerical distance floor, independently of
            // any requested mesh angle or area target.
            let distance = position_error.min(std::f64::consts::FRAC_PI_2);
            if distance <= floor {
                return Ok(None);
            }
            let azimuth = correction[0].atan2(correction[1]).to_degrees();
            let mut step = distance;
            let accepted = loop {
                if step <= floor {
                    break None;
                }
                let (latitude, longitude): (f64, f64) =
                    backend.direct(center.y, center.x, azimuth, step);
                let next = Point::new_raw_xy(longitude, latitude);
                if dot(ray(next), normal) <= 0.0 {
                    step *= 0.5;
                    continue;
                }
                let next_samples = samples(backend, next, [a, b, c]);
                let next_residual = next_samples.residual();
                if next_residual <= residual * 0.5 {
                    break Some((next, next_samples, next_residual));
                }
                step *= 0.5;
            };
            let Some((next, next_samples, next_residual)) = accepted else {
                return Ok(None);
            };
            center = next;
            state = next_samples;
            residual = next_residual;
        }
    }

    /// Exact metric aliases remain separate geometry sites. Their supporting
    /// disk is the minimum two-site disk, or a zero disk for one physical site.
    /// A midpoint of a shortest metric path attains half the endpoint distance;
    /// no curve is introduced into the retained source geometry.
    fn through_pair(
        metric: &'metric SurfaceMetric<'metric>,
        [a, b]: [Point; 2],
    ) -> Result<Option<Self>> {
        let frame = metric.selected.frame;
        let center = if frame.quotient_vertex(a.x, a.y) == frame.quotient_vertex(b.x, b.y) {
            greenwich(frame, a)?
        } else {
            let points = [greenwich(frame, a)?, greenwich(frame, b)?];
            let center = match &metric.backend {
                DiskBackend::Angular => {
                    pair_center(&geographiclib_rs::Geodesic::new(1.0, 0.0), points)
                },
                DiskBackend::UnitEllipsoid(backend) => pair_center(backend, points),
            };
            let Some(center) = center else {
                return Ok(None);
            };
            center
        };
        let [left, right] = [metric.distance(center, a)?, metric.distance(center, b)?];
        let low = left.min(right);
        let high = left.max(right);
        let floor = GeodesicNumericalPolicy::new(1.0).evaluation_allowance(3.0);
        if !low.is_finite() || !high.is_finite() || high - low > floor {
            return Ok(None);
        }
        Ok(Some(Self {
            metric,
            center,
            radius: 0.5 * low + 0.5 * high,
            allowance: high - low + floor,
        }))
    }

    /// Classify only the visible opposite site of an unconstrained edge.
    /// `None` requests a smaller neighborhood when distance is not representable.
    pub(super) fn locate(&self, site: Point) -> Result<Option<DiskLocation>> {
        let distance = self.metric.distance(self.center, site)?;
        if !distance.is_finite() {
            return Ok(None);
        }
        let gap = distance - self.radius;
        Ok(Some(if gap > self.allowance {
            DiskLocation::Outside
        } else if gap < -self.allowance {
            DiskLocation::Inside
        } else {
            DiskLocation::Tied
        }))
    }
}

fn pair_center(backend: &geographiclib_rs::Geodesic, [a, b]: [Point; 2]) -> Option<Point> {
    let (distance, azimuth, _) = inverse_distance_azimuths(backend, a.x, a.y, b.x, b.y);
    if !distance.is_finite() || !azimuth.is_finite() {
        return None;
    }
    let (latitude, longitude): (f64, f64) = backend.direct(a.y, a.x, azimuth, 0.5 * distance);
    (latitude.is_finite() && longitude.is_finite()).then(|| Point::new_raw_xy(longitude, latitude))
}

fn angular_distance(frame: GeographicFrame, a: Point, b: Point) -> Result<f64> {
    match crate::geographic::NormalArc::from_admitted(frame, &[a, b]) {
        Ok(Some(arc)) => crate::geometry::ExactRational::from_dyadic(arc.angle().clone()).round(),
        Ok(None) => Ok(0.0),
        Err(error)
            if matches!(
                error.kind(),
                crate::error::ErrorKind::Geometry(GeometryErrorKind::AntipodalSphericalEdge)
            ) =>
        {
            Ok(std::f64::consts::PI)
        },
        Err(error) => Err(error),
    }
}

/// Distances and east/north unit distance gradients at the common center.
struct DiskSamples([(f64, [f64; 2]); 3]);

impl DiskSamples {
    fn residual(&self) -> f64 {
        self.maximum_radius() - self.minimum_radius()
    }

    fn minimum_radius(&self) -> f64 {
        self.0
            .iter()
            .map(|(distance, _)| *distance)
            .fold(f64::INFINITY, f64::min)
    }

    fn maximum_radius(&self) -> f64 {
        self.0
            .iter()
            .map(|(distance, _)| *distance)
            .fold(0.0, f64::max)
    }

    fn correction(&self) -> Option<[f64; 2]> {
        let [(a, ga), (b, gb), (c, gc)] = self.0;
        let [j00, j01] = [ga[0] - gb[0], ga[1] - gb[1]];
        let [j10, j11] = [ga[0] - gc[0], ga[1] - gc[1]];
        let determinant = j00 * j11 - j01 * j10;
        if determinant.abs() <= 0.0 || !determinant.is_finite() {
            return None;
        }
        let [f0, f1] = [b - a, c - a];
        Some([
            (f0 * j11 - f1 * j01) / determinant,
            (j00 * f1 - j10 * f0) / determinant,
        ])
    }
}

fn samples(metric: &geographiclib_rs::Geodesic, center: Point, corners: [Point; 3]) -> DiskSamples {
    DiskSamples(corners.map(|site| {
        let (distance, azimuth, _) =
            inverse_distance_azimuths(metric, center.x, center.y, site.x, site.y);
        let (east, north) = azimuth.to_radians().sin_cos();
        (distance, [-east, -north])
    }))
}

fn greenwich(frame: GeographicFrame, point: Point) -> Result<Point> {
    frame
        .to_geodesic_point(point)
        .map_err(|error| GeometryErrorKind::message(error.to_string()))
}

fn dot(a: [f64; 3], b: [f64; 3]) -> f64 {
    a[0] * b[0] + a[1] * b[1] + a[2] * b[2]
}

fn norm2(a: [f64; 2]) -> f64 {
    a[0].hypot(a[1])
}

#[cfg(test)]
mod tests {
    use super::*;

    #[rstest::rstest]
    #[case::sphere("+proj=longlat +R=6371000 +type=crs")]
    #[case::ellipsoid("EPSG:4326")]
    fn distinct_literal_sites_can_share_a_metric_location(#[case] crs: &str) {
        let model = crate::crs::metric_model(Some(crs)).unwrap();
        let metric = GeodesicMetric::from_model(&model).unwrap();
        let normalized = SurfaceMetric::new(&metric);
        let corners = [
            Point::new_raw_xy(0.0, 0.0),
            Point::new_raw_xy(360.0, 0.0),
            Point::new_raw_xy(0.0, 10.0),
        ];
        let disk = SurfaceDisk::through(&normalized, corners).unwrap().unwrap();
        for corner in corners {
            assert_eq!(disk.locate(corner).unwrap(), Some(DiskLocation::Tied));
        }
        assert_eq!(
            disk.locate(Point::new_raw_xy(0.0, 5.0)).unwrap(),
            Some(DiskLocation::Inside)
        );
        assert_eq!(
            disk.locate(Point::new_raw_xy(45.0, 5.0)).unwrap(),
            Some(DiskLocation::Outside)
        );
    }

    #[rstest::rstest]
    // Both extremes retain normal squared axes and finite full-surface area.
    #[case::small_scale(1.0e-153)]
    #[case::ordinary_scale(6_378_137.0)]
    #[case::large_scale(1.0e153)]
    fn ellipsoid_disk_incidence_is_independent_of_physical_scale(#[case] radius: f64) {
        let crs = format!("+proj=longlat +a={radius:e} +rf=298.257223563 +type=crs");
        let model = crate::crs::metric_model(Some(&crs)).unwrap();
        let metric = GeodesicMetric::from_model(&model).unwrap();
        assert_eq!(metric.geodesic.a, radius);
        let normalized = SurfaceMetric::new(&metric);
        let corners = [
            Point::new_raw_xy(-20.0, -10.0),
            Point::new_raw_xy(20.0, -10.0),
            Point::new_raw_xy(0.0, 20.0),
        ];
        let disk = SurfaceDisk::through(&normalized, corners).unwrap().unwrap();
        assert_eq!(
            disk.locate(Point::new_raw_xy(0.0, 0.0)).unwrap(),
            Some(DiskLocation::Inside)
        );
        assert_eq!(
            disk.locate(Point::new_raw_xy(120.0, -20.0)).unwrap(),
            Some(DiskLocation::Outside)
        );
    }
}
