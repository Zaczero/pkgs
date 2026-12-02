//! Native Cartesian style footprints and derived-region publication.

use std::cmp::Ordering;

use crate::geometry::constructive::{
    Result, WalkJoin, WalkJoinRule, WalkPlan, WalkSink, close_xy_loop, emit_cap,
    middle_outside_segment_bounds, raw_offset_loop, strict_cycle,
};
use crate::geometry::{
    BufferCapStyle, CoordSeq, Coordinates as _, ExpansionBudget, GeometryErrorKind, LineSeq,
    Orientation, Point, Polygon, Ring, Shape, XY, axis_pow2_scale, dedup_consecutive_points,
    interpolate_f64, line_is_simple, orientation, polygon_parts_to_shape, power_of_two_exponent,
    ring_winding, same_point, same_topological_coordinate, scale_by_power_of_two, scaled_residual,
    shell_is_convex,
};

mod arcs;
pub(in crate::geometry::constructive) mod loops;
mod polygon;
pub(in crate::geometry::constructive) mod region;
pub(in crate::geometry) mod stroke;

pub(in crate::geometry::constructive) use arcs::emit_cap_with_peer;
pub(crate) use arcs::{emit_arc, source_vector, unit_right_normal};
pub(crate) use loops::point_buffer;
pub(crate) use polygon::convex_buffer_budgeted;
#[cfg(test)]
pub(crate) use polygon::{convex_buffer, winding_buffer, winding_erosion};
pub(in crate::geometry::constructive) use region::face_windings;
#[cfg(test)]
pub(crate) use stroke::winding_stroke;
pub(in crate::geometry) use stroke::{winding_sided_stroke_budgeted, winding_stroke_budgeted};

#[cfg(test)]
mod tests;
