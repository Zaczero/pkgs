//! Native-frame physical point distances and their clearance objective.
//!
//! Spherical angles retain their source scale until physical multiplication.
//! The bounds keep exact physical-site identity separate from a numerical
//! distance that rounded to zero.

use crate::crs::GeodesicMetric;
use crate::error::Result;
use crate::geometry::clearance::{ClearanceObjective, ClearanceSample, ClearanceSampleBounds};
use crate::geometry::{ExpansionBudget, GeodesicMetric as _, Point};

/// Measure an admitted point pair without narrowing a spherical angle first.
pub(super) fn point_distance(metric: &GeodesicMetric, left: Point, right: Point) -> Result<f64> {
    if let Some(radius) = metric.spherical_radius() {
        return crate::geometry::round_nonnegative_distance(
            crate::crs::spherical_point_distance_wide(metric.frame, radius, left, right)?,
        );
    }
    let distance = metric.segment_length(left, right);
    if distance.is_nan() {
        return Err(crate::crs::CrsError::message(
            "physical point distance is not representable",
        ));
    }
    Ok(distance)
}

/// Bound an admitted native-frame point distance under the metric's policy.
///
/// Distances use the selected semimajor axis's units, including a normalized
/// unit surface. Spherical evaluation retains native angular differences;
/// converting both positions to binary64 degrees first can merge distinct
/// interior latitudes near a pole. Only physical-site identity gives exact zero.
pub(in crate::geometry) fn point_distance_bounds(
    metric: &GeodesicMetric,
    left: Point,
    right: Point,
) -> Result<ClearanceSampleBounds> {
    let estimate = point_distance(metric, left, right)?;
    let coincident = estimate == 0.0
        && if metric.spherical_radius().is_some() {
            metric.frame.same_spherical_site(left, right)?
        } else {
            metric.frame.same_physical_site(left, right)?
        };
    Ok(if coincident {
        ClearanceSampleBounds {
            estimate: 0.0,
            lower: 0.0,
            upper: 0.0,
        }
    } else if estimate.is_infinite() {
        ClearanceSampleBounds {
            estimate,
            lower: if metric.spherical_radius().is_some() {
                f64::MAX
            } else {
                0.0
            },
            upper: f64::INFINITY,
        }
    } else {
        let allowance = metric.point_distance_policy(estimate).backend_floor();
        ClearanceSampleBounds {
            estimate,
            lower: (estimate - allowance).next_down().max(0.0),
            upper: (estimate + allowance).next_up(),
        }
    })
}

/// Distance to one fixed native-frame point under the selected metric.
///
/// The point can be replaced between calls. Values and bounds are physical
/// metres; an exact zero requires original native-site identity.
pub(in crate::geometry) struct CirclePointTarget<'metric> {
    /// Measuring surface and native coordinate frame.
    pub(in crate::geometry) metric: &'metric GeodesicMetric,
    /// Fixed target position for the next evaluation.
    pub(in crate::geometry) point: Point,
}

impl ClearanceObjective for CirclePointTarget<'_> {
    type Witness = ();

    fn evaluate(
        &mut self,
        point: Point,
        _: Option<f64>,
        _: &mut ExpansionBudget,
    ) -> Result<ClearanceSample<()>> {
        Ok(ClearanceSample {
            bounds: point_distance_bounds(self.metric, point, self.point)?,
            witness: (),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn native_interior_pole_neighbor_survives_degree_conversion_collapse() {
        let unit = crate::geographic::AngularFactor::try_new("test angle", 0.11).unwrap();
        let frame = crate::geographic::GeographicFrame::try_new(unit, unit, 0.0).unwrap();
        let pole = Point::new_raw_xy(0.0, frame.pole());
        let interior = Point::new_raw_xy(0.0, frame.pole().next_down());
        assert_eq!(
            frame.to_geodesic_point(interior).unwrap().y,
            frame.to_geodesic_point(pole).unwrap().y,
            "the degree-space inverse cannot distinguish this admitted pair"
        );
        assert!(!frame.same_physical_site(interior, pole).unwrap());
        let metric = GeodesicMetric::from_retained("native angle", frame, 1.0, 0.0, None).unwrap();
        let bounds = point_distance_bounds(&metric, interior, pole).unwrap();
        assert!(bounds.lower > 0.0);
        assert!(bounds.lower <= bounds.estimate && bounds.estimate <= bounds.upper);
        let identical = point_distance_bounds(&metric, pole, pole).unwrap();
        assert_eq!(identical.estimate, 0.0);
        assert_eq!(identical.upper, 0.0);
    }

    #[test]
    fn spherical_point_distances_keep_native_scale_before_radius() {
        let frame = crate::geographic::GeographicFrame::crs84();
        let metric = GeodesicMetric::from_retained("sphere", frame, 1e308, 0.0, None).unwrap();
        let origin = Point::new_raw_xy(0.0, 0.0);
        let spacing = f64::from_bits(1) * 80.0;
        let actual = point_distance(&metric, origin, Point::new_raw_xy(spacing, 0.0)).unwrap();
        let expected = (spacing * 1e308) * (std::f64::consts::PI / 180.0);
        assert!(actual > 0.0 && actual.is_finite());
        assert!((actual / expected - 1.0).abs() < 1e-12);

        let ordinary = GeodesicMetric::from_retained("sphere", frame, 7.0, 0.0, None).unwrap();
        let quarter = point_distance(&ordinary, origin, Point::new_raw_xy(90.0, 0.0)).unwrap();
        assert!((quarter - 7.0 * std::f64::consts::FRAC_PI_2).abs() < 1e-12);
        let pole = Point::new_raw_xy(37.0, 90.0);
        let near_pole = Point::new_raw_xy(-170.0, 70.0);
        let polar_distance = point_distance(&ordinary, pole, near_pole).unwrap();
        assert!((polar_distance - 7.0 * (20.0_f64).to_radians()).abs() < 1e-12);
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native geographic construction")]
    fn rounded_zero_and_physical_identity_remain_distinct() {
        let mut model = crate::crs::metric_model(Some("OGC:CRS84")).unwrap();
        let crate::crs::MetricModel::Geodesic { sphere, .. } = &mut model else {
            panic!("CRS84 supplies a geographic metric");
        };
        *sphere = Some(crate::crs::SelectedSphere::Radius(
            crate::crs::SphereRadius::new(1.0).unwrap(),
        ));
        let metric = GeodesicMetric::from_model(&model).unwrap();
        let mut target = CirclePointTarget {
            metric: &metric,
            point: Point::new_raw_xy(0.0, 0.0),
        };
        let mut work = ExpansionBudget::new("point objective", "refinement");
        let tiny = target
            .evaluate(Point::new_raw_xy(f64::from_bits(1), 0.0), None, &mut work)
            .unwrap();
        assert_eq!(tiny.bounds.estimate, 0.0);
        assert_eq!(tiny.bounds.lower, 0.0);
        assert!(tiny.bounds.upper > 0.0);

        let alias = target
            .evaluate(Point::new_raw_xy(360.0, 0.0), None, &mut work)
            .unwrap();
        assert_eq!(alias.bounds.estimate, 0.0);
        assert_eq!(alias.bounds.lower, 0.0);
        assert_eq!(alias.bounds.upper, 0.0);
    }
}
