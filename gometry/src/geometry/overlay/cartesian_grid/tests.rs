//! Shared grid inputs, result inspection.

#![expect(
    clippy::float_cmp,
    reason = "grid readback tests require exact literal locations and shared field identity, not proximity"
)]

mod chart;
mod planar;
mod spherical;

use std::sync::Arc;

use super::*;
use crate::geometry::storage::{GeometryArrayStorage, StorageLayout, ValidityMask};
use crate::geometry::{overlay, relate, topology};

/// WGS 84 field metric used after CRS admission. These grid tests exercise
/// topology and source-ordinate propagation, not PROJ resource discovery.
fn crs84_metric() -> crate::crs::GeodesicMetric {
    let ellipsoid = geographiclib_rs::Geodesic::wgs84();
    crate::crs::GeodesicMetric::from_retained(
        "OGC:CRS84",
        crate::geographic::GeographicFrame::crs84(),
        ellipsoid.a,
        ellipsoid.f,
        None,
    )
    .unwrap()
}

#[test]
#[cfg_attr(
    miri,
    ignore = "validates retained CRS84 axes and ellipsoid against native PROJ"
)]
fn grid_metric_matches_resolved_crs84() {
    let model = crate::crs::metric_model(Some("OGC:CRS84")).unwrap();
    let resolved = crate::crs::GeodesicMetric::from_model(&model).unwrap();
    let retained = crs84_metric();
    assert_eq!(retained.frame, resolved.frame);
    assert_eq!(retained.crs, resolved.crs);
    assert_eq!(retained.geodesic.a.to_bits(), resolved.geodesic.a.to_bits());
    assert_eq!(retained.geodesic.f.to_bits(), resolved.geodesic.f.to_bits());
    assert!(retained.sphere.is_none() && resolved.sphere.is_none());
}

fn parse(wkt: &str) -> Shape {
    crate::io::parse_wkt(wkt).unwrap()
}

fn rows(shapes: Vec<Shape>, missing: &[usize]) -> ArrayRows {
    let mask = ValidityMask::from_sparse(shapes.len(), missing);
    ArrayRows::admit(
        Arc::new(GeometryArrayStorage::Mixed(shapes)),
        mask,
        StorageLayout::LogicalRows,
    )
    .unwrap()
}

/// Projects a direct polygon member without descending into aggregates or typed empties.
fn as_polygon(shape: &Shape) -> Option<&crate::geometry::Polygon> {
    let Shape::Polygon(polygon) = shape else {
        return None;
    };
    Some(polygon)
}

/// Projects a direct line member without descending into aggregates or typed empties.
fn as_line_string(shape: &Shape) -> Option<&crate::geometry::LineSeq> {
    let Shape::LineString(line) = shape else {
        return None;
    };
    Some(line)
}

/// Reads XY only from direct point members, ignoring other shapes and typed empties.
fn point_xy(shape: &Shape) -> Option<(f64, f64)> {
    let Shape::Point(point) = shape else {
        return None;
    };
    Some((point.x, point.y))
}

fn ready<T>(out: GridOutcome<T>) -> T {
    match out {
        GridOutcome::Ready(value) => value,
        GridOutcome::Unresolved(i) => panic!("unresolved at {i}"),
        GridOutcome::Incompatible(i) => panic!("incompatible at {i}"),
    }
}
