//! Route-aware subdivision of coordinate sequences.

use crate::geographic::GeographicFrame;
use crate::geometry::constructive::Result;
use crate::geometry::generated_budget::{ExpansionBudget, GENERATED_ITEM_LIMIT};
use crate::geometry::types::ensure_coordseq_vertex_capacity;
use crate::geometry::{
    CoordSeq, Coordinates as _, GeometryErrorKind, Point, Segment, XY, axis_pow2_scale,
    interpolate_subdivision_ordinate, line_segments, point_distance, same_point, scaled_residual,
};

mod chart;
mod output;
mod plan;
mod routes;

pub(crate) use output::{SegmentPlacement, SegmentPlacementOwned};
use plan::{Target, subdivide};
use routes::subdivide_placed;

pub(crate) fn segmentize_points_budgeted(
    points: &CoordSeq,
    max_segment_length: f64,
    placement: &SegmentPlacement<'_>,
    budget: &mut ExpansionBudget,
) -> Result<CoordSeq> {
    subdivide_placed(
        points,
        placement,
        Target::MaxLength(max_segment_length),
        budget,
    )
}

/// Insert `ceil(1 / fraction) - 1` evenly spaced vertices into every segment
/// (the GEOS densify semantics): each segment is split into equal pieces no
/// longer than `fraction` of its own length, re-segmenting continuous
/// Hausdorff and refining the vertex sequence for discrete Fréchet. `fraction` is in
/// `(0, 1]`; `1` keeps the vertices unchanged.
#[cfg(test)]
pub(crate) fn densify_points_budgeted(
    points: &CoordSeq,
    fraction: f64,
    budget: &mut ExpansionBudget,
) -> Result<CoordSeq> {
    densify_points_budgeted_with_placement(points, fraction, &SegmentPlacement::Planar, budget)
}

pub(crate) fn densify_points_budgeted_with_placement(
    points: &CoordSeq,
    fraction: f64,
    placement: &SegmentPlacement<'_>,
    budget: &mut ExpansionBudget,
) -> Result<CoordSeq> {
    let steps = (1.0 / fraction).ceil() as usize;
    subdivide_placed(points, placement, Target::Fraction(steps), budget)
}

#[cfg(test)]
mod tests;
