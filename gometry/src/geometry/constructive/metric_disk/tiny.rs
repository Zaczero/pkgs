//! Geographic disk publication in the source-conditioned differential limit.
//!
//! The same affine renderer owns native-coordinate side, positional and
//! publication checks for plane disks and these sub-resolution geographic
//! curves. Latitude and selected-side admission remain geographic.

use super::affine_frame::AffineDiskFrame;
use super::planar;
use super::quality::{DiskAccuracy, DiskPolicy};
use super::radius::DiskRadius;
use super::tangent::NativeTangent;
use crate::crs::GeodesicMetric;
use crate::error::Result;
use crate::geometry::space::GeometryModel;
use crate::geometry::types::{SurfaceRing, SurfaceSide};
use crate::geometry::{ExpansionBudget, GeometryErrorKind, Point, Polygon, Shape};

/// Return no proposal outside the admitted differential regime.
///
/// A proposal retains a positive radius as Polygon or reports actual output
/// unrepresentability. It does not reinterpret a positive radius as zero.
pub(super) fn try_propose(
    center: Point,
    radius: DiskRadius,
    metric: &GeodesicMetric,
    model: GeometryModel,
    accuracy: DiskAccuracy,
    policy: DiskPolicy,
    budget: &ExpansionBudget,
) -> Result<Option<Polygon>> {
    debug_assert!(!radius.is_zero());
    let center = if matches!(model, GeometryModel::Planar) {
        center
    } else {
        metric
            .frame
            .canonical_computed_point(center)
            .map_err(|error| crate::crs::CrsError::invalid(error.to_string()))?
    };
    let Some(tangent) = NativeTangent::new(metric, center, radius)? else {
        return Ok(None);
    };
    let frame = AffineDiskFrame::tangent(center, radius, &tangent, metric.geodesic.a)?;
    let polygon =
        match planar::propose_in_frame(&frame, accuracy, policy, budget.proposal_capacity(0)) {
            Ok(polygon) => polygon,
            Err(error)
                if matches!(model, GeometryModel::Spherical)
                    && matches!(
                        error.kind(),
                        crate::error::ErrorKind::Geometry(
                            GeometryErrorKind::UnrepresentableOutput { .. }
                        )
                    ) =>
            {
                // Minor normal arcs can retain area when native chart points
                // are collinear. Let the actual model owner try its contour.
                return Ok(None);
            },
            Err(error) => return Err(error),
        };
    let shape = Shape::Polygon(polygon);
    let bounds = shape
        .bounds()
        .expect("a positive affine disk has a polygon boundary");
    let pole = metric.frame.pole();
    if matches!(model, GeometryModel::Planar)
        && (bounds.miny() <= -pole
            || bounds.maxy() >= pole
            || bounds.maxx() - bounds.minx() >= metric.frame.longitude().period())
    {
        return Err(GeometryErrorKind::message(
            "physical disk leaves its Planar geographic branch; use to_space() to select geographic geometry",
        ));
    }
    if bounds.miny() < -pole || bounds.maxy() > pole {
        return Err(GeometryErrorKind::unrepresentable_output("metric disk"));
    }
    let Shape::Polygon(polygon) = shape else {
        unreachable!("positive affine disks publish Polygon values");
    };
    if !NativeTangent::admits_footprint(
        metric,
        center,
        polygon
            .shell()
            .expect("a positive disk has a shell")
            .coords()
            .iter(),
    )? {
        return Ok(None);
    }
    if matches!(model, GeometryModel::Planar) {
        return Ok(Some(polygon));
    }
    let ring = polygon
        .shell()
        .expect("a finite positive disk has a shell")
        .clone();
    let orientation = metric.frame.orientation();
    let interior = if orientation.longitude_east() == orientation.latitude_north() {
        SurfaceSide::Left
    } else {
        SurfaceSide::Right
    };
    let output = Polygon::surface(SurfaceRing::new(ring, interior), Vec::new());
    Ok(Some(output))
}
