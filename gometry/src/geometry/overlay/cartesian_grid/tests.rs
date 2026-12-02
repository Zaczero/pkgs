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
