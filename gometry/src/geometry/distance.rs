//! Planar and geodesic distance, `dwithin`, nearest-points, Hausdorff and
//! Fréchet distance on `Shape`, plus the geodesic linear-referencing methods.

use crate::error::Result;
mod chart_parts;
mod chart_scratch;
mod distance_3d;
mod exact_segment;
mod feature_clearance;
pub(crate) use feature_clearance::physical_feature_clearance;
pub(crate) use hausdorff::cartesian_feature_clearance;
#[cfg(test)]
pub(crate) use hausdorff::{
    CLEARANCE_INDEX_EXACT, CLEARANCE_INDEX_ITEMS, CLEARANCE_INDEX_NODES, CLEARANCE_INDEX_SUPPORTS,
};
mod frechet;
mod hausdorff;
mod intersects;
mod misc;
mod nearest;
mod normal_parts;
mod parts_sweep;
mod physical_circle;
mod physical_point;
pub(crate) use physical_circle::{
    PhysicalInscribedCircle, bounding_circle as physical_bounding_circle,
    inscribed_circle as physical_inscribed_circle, spherical_enclosing_angle,
};
pub(in crate::geometry) use physical_hausdorff::{
    BoundaryProximity, CoverageLinearBoundary, CoverageLinearCurve, boundary_proximity,
    original_affine_cover, original_affine_window_within, original_chart_nearest_between,
    original_exact_point_envelope, original_literal_envelope, original_literal_nearest,
    original_literal_nearest_between, original_point_envelope, selected_chart_gap_is_small,
    selected_literal_gap_is_small,
};
pub(in crate::geometry) use physical_point::{CirclePointTarget, point_distance_bounds};
mod physical_hausdorff;
pub(crate) use physical_hausdorff::{
    LiteralPairSearch, LiteralPointSearch, geographic_hausdorff_distance,
};
mod row_pair;
pub(crate) use row_pair::RowMetricPair;
mod shape_data_distance;
mod shape_data_nearest;
mod shape_impl;

#[cfg(test)]
pub(crate) use chart_parts::counters as chart_parts_counters;
pub(crate) use chart_parts::{
    ChartEdgePart, ChartParts, cached_chart_distance, cached_chart_dwithin,
    cached_chart_nearest_points, point_chart_distance, point_chart_dwithin, point_chart_locate,
};
pub(crate) use chart_scratch::chart_scratch;
#[cfg(test)]
pub(crate) use distance_3d::distance_3d_brute_parts;
pub(crate) use distance_3d::{
    Distance3dParts, distance_3d_with_parts, distance_3d_with_parts_scaled,
};
pub(in crate::geometry) use exact_segment::{ExactPoint, point_segment_distance_squared_exact};
pub(crate) use frechet::{
    FrechetDpScratch, discrete_frechet_distance_with_scratch, frechet_distance_line_columns,
    frechet_distance_line_columns_batch, same_xy_coordinates,
};
pub(in crate::geometry) use hausdorff::selected_gap_is_small;
pub(crate) use hausdorff::{
    DirectedOptimizationResult, PreparedSupport, directed_inradius_scaled, hausdorff_distance,
    hausdorff_distance_line_columns, hausdorff_distance_line_columns_batch,
};
pub(super) use intersects::{
    bounds_squared_safe, coordinate_squared_safe, parts_boundary_contact, squared_space_safe,
};
pub(crate) use misc::{bounds_distance_squared, line_length_3d};
pub(super) use nearest::{nearest_probe_to_parts, parts_boundary_witness};
pub(crate) use normal_parts::{
    NormalRoutePosition, NormalRouteWitness, SelectedNormalSearch, point_normal_route_witness,
    point_selected_normal_distance, point_selected_normal_dwithin, selected_normal_nearest,
    selected_oblate_distance, selected_oblate_dwithin, selected_sphere_distance,
    selected_sphere_dwithin,
};
pub(in crate::geometry) use normal_parts::{
    selected_known_normal_endpoints_at_nodes, selected_normal_endpoint,
};
pub(crate) use parts_sweep::{
    any_parts_within, min_parts_to_parts, parts_covers_point, parts_segments_cross,
    puntal_brute_distance, puntal_brute_distance_squared, quick_area_overlap,
};
#[cfg(test)]
pub(crate) use physical_hausdorff::counters as hausdorff_counters;
#[cfg(test)]
mod tests;
#[cfg(test)]
#[expect(
    clippy::panic_in_result_fn,
    reason = "Result propagates fixture errors; assertions check geodesic results, work counts, and cache reuse"
)]
mod tests_geodesic;
