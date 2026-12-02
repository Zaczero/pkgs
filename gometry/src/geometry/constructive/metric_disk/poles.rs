//! Strict coordinate-pole values of an unchanged complete metric disk.
//!
//! Source distance and native publication resolution decide these values.
//! Positional sampling quality and a candidate draw radius do not.

use super::radius::DiskRadius;
use crate::crs::GeodesicMetric;
use crate::error::Result;
use crate::geographic::GeographicFrame;
use crate::geometry::Point;
use crate::geometry::distance::point_distance_bounds;

/// One source-selected pole and the strict radial threshold preserving its side.
#[derive(Clone, Copy)]
struct PoleRequirement {
    /// Native coordinate-pole site in the source metric frame.
    point: Point,
    /// Working-distance threshold outside the source/publication uncertainty.
    threshold: DiskRadius,
    /// Geometric cap occupancy, before any complement selection.
    inside: bool,
}

/// Strict native-pole facts of one complete disk, in negative/positive latitude order.
///
/// Indistinguishable and tangent poles have no strict value: their boundary
/// observations and directed ports remain authoritative.
#[derive(Default)]
pub(in crate::geometry::constructive) struct DiskPoleRelations {
    requirements: [Option<PoleRequirement>; 2],
}

impl DiskPoleRelations {
    /// Qualify a source center and selected-semimajor-axis radius on a unit-surface metric.
    pub(in crate::geometry::constructive) fn new(
        center: Point,
        radius: DiskRadius,
        metric: &GeodesicMetric,
    ) -> Result<Self> {
        let mut requirements = [None; 2];
        for (requirement, latitude) in requirements
            .iter_mut()
            .zip([-metric.frame.pole(), metric.frame.pole()])
        {
            let point = Point::new_raw_xy(center.x, latitude);
            let bounds = point_distance_bounds(metric, center, point)?;
            let adjacent = Point::new_raw_xy(
                if point.x >= 0.0 {
                    point.x.next_down()
                } else {
                    point.x.next_up()
                },
                if point.y >= 0.0 {
                    point.y.next_down()
                } else {
                    point.y.next_up()
                },
            );
            let resolution = point_distance_bounds(metric, point, adjacent)?.upper * 8.0;
            let upper = (bounds.upper + resolution).next_up();
            let lower = (bounds.lower - resolution).next_down().max(0.0);
            let selected = if upper.is_finite()
                && radius.compare(DiskRadius::from_parts(upper, 0)?).is_gt()
            {
                Some((true, upper))
            } else if lower.is_finite() && radius.compare(DiskRadius::from_parts(lower, 0)?).is_lt()
            {
                Some((false, lower))
            } else {
                None
            };
            if let Some((inside, threshold)) = selected {
                *requirement = Some(PoleRequirement {
                    point,
                    threshold: DiskRadius::from_parts(threshold, 0)?,
                    inside,
                });
            }
        }
        Ok(Self { requirements })
    }

    /// Whether radial correction retains every strict original pole value.
    pub(super) fn accepts_radius(&self, radius: DiskRadius) -> bool {
        self.requirements.iter().flatten().all(|requirement| {
            let order = radius.compare(requirement.threshold);
            if requirement.inside {
                order.is_gt()
            } else {
                order.is_lt()
            }
        })
    }

    /// Strict geometric cap values, before any consumer's complement selection.
    pub(in crate::geometry::constructive) fn values(&self) -> [Option<(Point, i64)>; 2] {
        self.requirements.map(|requirement| {
            requirement.map(|requirement| (requirement.point, i64::from(requirement.inside)))
        })
    }

    /// Whether a source-selected pole needs the circle's cardinal observations.
    pub(super) fn has_interior(&self) -> bool {
        self.requirements
            .iter()
            .flatten()
            .any(|requirement| requirement.inside)
    }

    /// Required native longitude degree when both pole values are strict.
    ///
    /// This is a traversal constraint on this ordered complete-circle proposal,
    /// not a membership classifier for arbitrary polygon rings.
    pub(super) fn chart_turn(&self, frame: GeographicFrame) -> Option<i64> {
        let [negative, positive] = self.requirements;
        let orientation = frame.orientation();
        let turn = i64::from(positive?.inside).wrapping_sub(i64::from(negative?.inside));
        Some(
            if orientation.longitude_east() == orientation.latitude_north() {
                turn
            } else {
                turn.wrapping_neg()
            },
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::geometry::GeodesicMetric as _;

    #[rstest::rstest]
    #[case::sphere(0.0)]
    #[case::oblate(1.0 / 298.257_223_563)]
    #[cfg_attr(miri, ignore = "PROJ metric construction")]
    fn original_disk_poles_distinguish_strict_values_from_tangent_resolution(
        #[case] flattening: f64,
    ) {
        let frame = GeographicFrame::crs84();
        let metric =
            GeodesicMetric::from_retained("OGC:CRS84", frame, 1.0, flattening, None).unwrap();
        let center = Point::new_raw_xy(0.0, 85.0);
        let north = Point::new_raw_xy(0.0, 90.0);
        let inside = DiskPoleRelations::new(
            center,
            DiskRadius::from_parts(10.0_f64.to_radians(), 0).unwrap(),
            &metric,
        )
        .unwrap();
        assert_eq!(
            inside.values().map(|value| value.map(|(_, value)| value)),
            [Some(0), Some(1)]
        );
        assert!(!inside.accepts_radius(DiskRadius::from_parts(1.4_f64.to_radians(), 0).unwrap()));
        let outside = DiskPoleRelations::new(
            center,
            DiskRadius::from_parts(2.0_f64.to_radians(), 0).unwrap(),
            &metric,
        )
        .unwrap();
        assert_eq!(
            outside.values().map(|value| value.map(|(_, value)| value)),
            [Some(0), Some(0)]
        );
        assert!(!outside.accepts_radius(DiskRadius::from_parts(10.0_f64.to_radians(), 0).unwrap()));
        let distance = metric.segment_length(center, north);
        for radius in [distance, distance.next_up()] {
            let tangent =
                DiskPoleRelations::new(center, DiskRadius::from_parts(radius, 0).unwrap(), &metric)
                    .unwrap();
            assert!(
                tangent.values()[1].is_none(),
                "no strict face proof at the native pole cell"
            );
        }
    }
}
