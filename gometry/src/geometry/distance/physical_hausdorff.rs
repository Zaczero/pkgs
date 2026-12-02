//! Continuous physical clearance over a model-owned selected source.
//!
//! Source adapters retain their canonical complex and original curve sections.
//! The search owns only its refinement frontier. Nearest-target intervals and
//! source covering radii have separate owners; neither an attained estimate nor
//! an unavailable bound is substituted for a completed optimization.

pub(super) use super::physical_point::point_distance;
use crate::error::Result;
use crate::geographic::GeodeticPole;
use crate::geometry::clearance::cover::TargetWitnessCover;
use crate::geometry::{Point, Shape, TopologyDomain};

#[cfg(test)]
pub(crate) mod counters;
mod curve_bounds;
mod linear;
pub(super) use linear::linear_feature_clearance;
pub(super) mod native_area;
mod normal;
#[cfg(test)]
pub(super) use linear::directed_chart_test;
pub(in crate::geometry) use linear::{
    BoundaryProximity, CoverageLinearBoundary, CoverageLinearCurve, boundary_proximity,
    original_affine_cover, original_affine_window_within, original_chart_nearest_between,
    original_exact_point_envelope, original_literal_envelope, original_literal_nearest,
    original_literal_nearest_between, original_point_envelope, selected_chart_gap_is_small,
    selected_literal_gap_is_small,
};
pub(crate) use linear::{LiteralPairSearch, LiteralPointSearch};
pub(super) use linear::{bounding_circle as linear_bounding_circle, inscribed_circle};
pub(super) use normal::bounding_circle as normal_bounding_circle;
#[cfg(test)]
mod tests;

/// Continuous physical Hausdorff in the admitted source's own geometry model.
pub(crate) fn geographic_hausdorff_distance(
    metric: &crate::crs::GeodesicMetric,
    domain: TopologyDomain,
    left: &Shape,
    right: &Shape,
    max_error: Option<f64>,
) -> Result<f64> {
    if let (Shape::Point(left), Shape::Point(right)) = (left, right) {
        return point_distance(metric, *left, *right);
    }
    match domain {
        TopologyDomain::Spherical(frame) => {
            normal::hausdorff(metric, frame, left, right, max_error)
        },
        TopologyDomain::Cartesian | TopologyDomain::Chart(_) => {
            linear::hausdorff(metric, domain, left, right, max_error)
        },
    }
}

/// Cheap record equality for the identity shortcut, without expanding a shared
/// collection tree. Unequal records can still have equal represented support.
fn same_source_records(left: &Shape, right: &Shape) -> bool {
    if std::ptr::eq(left, right) {
        return true;
    }
    if let (Shape::LineString(left), Shape::LineString(right)) = (left, right)
        && left.len() == right.len()
        && left.xs().iter().eq(right.xs().iter().rev())
        && left.ys().iter().eq(right.ys().iter().rev())
    {
        // Reversing an admitted line preserves every original edge and its
        // represented support; Z/M are not coordinates of this metric.
        return true;
    }
    if let (Shape::GeometryCollection(left_members), Shape::GeometryCollection(right_members)) =
        (left, right)
    {
        if std::ptr::eq(left_members.as_ref(), right_members.as_ref()) {
            return true;
        }
        if left.has_repeated_shared_owner() || right.has_repeated_shared_owner() {
            return false;
        }
    }
    left == right
}

/// The oblate surface's diameter, also the Full-to-singleton Hausdorff value.
///
/// This direct meridional result does not extend the spherical antipodal
/// nearest-set identity to general ellipsoidal targets.
fn full_to_point(metric: &crate::crs::GeodesicMetric) -> Result<f64> {
    use crate::geometry::{GeodesicMetric as _, GeometryErrorKind};
    let estimate = if metric.spherical_radius().is_some() {
        std::f64::consts::PI * metric.geodesic.a
    } else {
        let north = metric
            .frame
            .point_from_geodesic(Point::new_raw_xy(0.0, 90.0))
            .map_err(|error| GeometryErrorKind::message(error.to_string()))?;
        let south = metric
            .frame
            .point_from_geodesic(Point::new_raw_xy(0.0, -90.0))
            .map_err(|error| GeometryErrorKind::message(error.to_string()))?;
        metric.segment_length(north, south)
    };
    Ok(estimate)
}

/// Direct Full objectives for one physical point or the two physical poles.
fn full_to_points(metric: &crate::crs::GeodesicMetric, points: &[Point]) -> Result<Option<f64>> {
    use crate::geometry::{GeodesicMetric as _, GeometryErrorKind};

    let Some(first) = points.first() else {
        return Ok(None);
    };
    let first_key = metric.frame.quotient_vertex(first.x, first.y);
    if points
        .iter()
        .all(|point| metric.frame.quotient_vertex(point.x, point.y) == first_key)
    {
        return full_to_point(metric).map(Some);
    }
    let mut north = false;
    let mut south = false;
    for point in points {
        let (_, latitude) = metric
            .frame
            .to_geodesic_xy(point.x, point.y)
            .map_err(|error| crate::geometry::GeometryErrorKind::message(error.to_string()))?;
        match GeodeticPole::at_degrees(latitude) {
            Some(GeodeticPole::North) => north = true,
            Some(GeodeticPole::South) => south = true,
            None => return Ok(None),
        }
    }
    if !(north && south) {
        return Ok(None);
    }
    // Distances to the poles are the complementary meridian lengths. Their
    // minimum is at most half the pole-to-pole length, attained at the equator.
    let estimate = if metric.spherical_radius().is_some() {
        metric.geodesic.a * std::f64::consts::FRAC_PI_2
    } else {
        let equator = metric
            .frame
            .point_from_geodesic(Point::new_raw_xy(0.0, 0.0))
            .map_err(|error| GeometryErrorKind::message(error.to_string()))?;
        let north = metric
            .frame
            .point_from_geodesic(Point::new_raw_xy(0.0, 90.0))
            .map_err(|error| GeometryErrorKind::message(error.to_string()))?;
        metric.segment_length(equator, north)
    };
    Ok(Some(estimate))
}
