//! Whole-surface clearance bounds from attained target sites.

use crate::error::Result;
use crate::geometry::Point;
use crate::geometry::interval::Interval;

/// A conservative upper bound on nearest distance anywhere on a surface.
///
/// Every direction's maximum dot product with the selected sites is at least
/// its dot product with their mean. The mean's norm therefore bounds the
/// largest possible nearest angular distance. Ellipsoids use the
/// principal-radius comparison rather than a spherical distance identity.
pub(crate) struct TargetWitnessCover {
    sum: [Interval; 3],
    count: Interval,
}

impl TargetWitnessCover {
    pub(crate) const fn new() -> Self {
        Self {
            sum: [Interval::exact(0.0); 3],
            count: Interval::exact(0.0),
        }
    }

    pub(crate) fn include_ray(&mut self, ray: [f64; 3]) {
        for (sum, component) in self.sum.iter_mut().zip(ray) {
            *sum = sum.add(Interval::exact(component));
        }
        self.count = self.count.add(Interval::exact(1.0));
    }

    pub(crate) fn include_point(
        &mut self,
        frame: crate::geographic::GeographicFrame,
        point: Point,
    ) -> Result<()> {
        let (longitude, latitude) = frame
            .to_geodesic_xy(point.x, point.y)
            .map_err(|error| crate::geometry::GeometryErrorKind::message(error.to_string()))?;
        let (sine_longitude, cosine_longitude) = longitude.to_radians().sin_cos();
        let (sine_latitude, cosine_latitude) = latitude.to_radians().sin_cos();
        self.include_ray([
            cosine_latitude * cosine_longitude,
            cosine_latitude * sine_longitude,
            sine_latitude,
        ]);
        Ok(())
    }

    pub(crate) fn upper(&self, metric: &crate::crs::GeodesicMetric) -> f64 {
        use crate::geometry::GeodesicMetric as _;
        let angle = if self.count.lower() > 0.0 {
            let squared = self
                .sum
                .into_iter()
                .map(|component| {
                    let mean = component.div(self.count);
                    mean.mul(mean)
                })
                .fold(Interval::exact(0.0), Interval::add);
            let norm = (squared.sqrt().upper() + 64.0 * f64::EPSILON).min(1.0);
            (-norm).acos().next_up()
        } else {
            std::f64::consts::PI
        };
        metric.normal_displacement_upper(angle) + metric.geodesic_numerical_policy().backend_floor()
    }
}
