//! Shared point fixtures for minimum rectangles.

use super::*;

pub(super) fn point(x: f64, y: f64) -> Point {
    Point::new_raw_xy(x, y)
}

pub(super) fn hull_vertices(points: &[Point]) -> Vec<Point> {
    super::super::monotone_chain_hull(points)
        .into_iter()
        .map(|index| points[index])
        .collect()
}
