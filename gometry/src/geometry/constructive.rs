//! Constructive/editing transforms on `Shape`: buffer, offset, simplify,
//! snap, segmentize, reverse, orient, normalize, clip — and (below) quantize,
//! coordinate-ordinate replacement, `force_2d`, and the affine family.

use crate::error::Result;
mod buffer;
pub(crate) use buffer::{
    buffer_has_areal_component, buffer_source_nonempty, zero_buffer_in_domain,
};
mod decimal;
mod edit;
mod geographic;
mod linework;
pub(crate) mod metric_disk;
mod offset;
mod ring;
mod segmentize;
mod simplify;
mod smooth;
mod snap;
mod subdivide;
mod walk;
mod winding;

pub(crate) use decimal::{quantize_column, quantize_decimal};
pub(crate) use edit::{AffineLinear, OriginAffine, OriginSpec, stable_affine_xy};
pub(crate) use geographic::{
    GeographicBufferOptions, GeographicOffsetOptions, geographic_buffer, geographic_clean_offset,
    geographic_raw_offset, normal_edge_offset,
};
pub(crate) use offset::{DEFAULT_MITER_LIMIT, reversed_points};
pub(in crate::geometry) use ring::{canonical_ring_seq, oriented_ring};
pub(crate) use ring::{normalized_line, orient_ring, vw_keep, vw_keep_geographic, vw_keep_scaled};
#[cfg(test)]
pub(crate) use segmentize::densify_points_budgeted;
pub(crate) use segmentize::{
    SegmentPlacement, SegmentPlacementOwned, densify_points_budgeted_with_placement,
    segmentize_points_budgeted,
};
pub(crate) use simplify::{
    GeographicRdpGuard, PlanarRdpGuard, RdpEdgeSpanGuard, raw_offset_loop,
    rdp_keep_with_edge_guard, strict_cycle, vw_keep_physical,
};
pub(in crate::geometry) use simplify::{
    NormalShortcutGuard, normal_simplification_area, normal_simplification_shortcut,
    normal_source_contains_ray, normal_source_envelope, normal_source_ray_order, scaled_vw_score,
};
pub(in crate::geometry) use snap::quantization::preimage::CellWall;
#[cfg(test)]
pub(in crate::geometry) use snap::quantization::preimage::PlanarCellContact;
pub(crate) use snap::quantization::preimage::PlanarGrid;
#[cfg(test)]
pub(crate) use snap::quantization::snap_point_to_grid;
pub(in crate::geometry) use snap::quantization::snap_point_to_grid_with_work;
pub(crate) use snap::{SnapReference, snap_ring_to_reference};
pub(in crate::geometry) use subdivide::append_bounded_subdivision_residual;
pub(crate) use subdivide::split;
pub(crate) use walk::{
    WalkJoin, WalkJoinRule, WalkPlan, WalkSink, close_xy_loop, emit_cap, materialize_walk,
    middle_outside_segment_bounds,
};
#[cfg(test)]
pub(crate) use walk::{reset_walk_plan_construction_count, walk_plan_construction_count};
#[cfg(test)]
pub(crate) use winding::{convex_buffer, winding_buffer, winding_erosion, winding_stroke};
pub(crate) use winding::{
    convex_buffer_budgeted, emit_arc, point_buffer, source_vector, unit_right_normal,
};
pub(in crate::geometry) use winding::{winding_sided_stroke_budgeted, winding_stroke_budgeted};
#[cfg(test)]
mod tests;
