//! Derived single-geometry outputs from `Shape`: centroid, representative
//! point on surface, envelope, convex/concave hull, and pole of
//! inaccessibility.

mod centroid;
pub(in crate::geometry) mod circle;
mod concave;
mod hull;
mod minimum_circle;
mod minimum_rectangle;
mod minimum_width;
mod polylabel;
mod shape;
pub(crate) mod spherical_hull;
mod surface;

pub(crate) use centroid::{
    PointSetCenter, areal_centroid, centroid_is_empty, centroid_line_row_columns,
    centroid_polygon_row_columns, centroid_polygon_row_columns_with_bounds,
    exact_point_chart_centroid, lineal_centroid, point_centroid, point_set_center_summary,
};
pub(in crate::geometry) use centroid::{extended_area_weight, extended_centroid};
pub(crate) use circle::{CircleSolution, PointStateV1};
pub(crate) use concave::{planar_concave_hull_scaled, source_concave_hull};
#[cfg(test)]
pub(crate) use hull::geometric_xy_cmp;
pub(crate) use hull::{monotone_chain_hull, shape_from_open_hull, shape_from_selected_hull};
pub(crate) use minimum_circle::smallest_enclosing_circle;
pub(crate) use minimum_rectangle::minimum_area_rectangle;
pub(crate) use minimum_width::minimum_width;
pub(crate) use polylabel::polylabel_point;
#[cfg(test)]
pub(crate) use polylabel::scale_aware_default_tolerance;
pub(crate) use spherical_hull::{spherical_hull, spherical_polygon_is_convex};
pub(crate) use surface::{
    collection_surface_point, lineal_surface_point, multipoint_surface_point,
    point_on_surface_in_domain, point_on_surface_line_columns,
    point_on_surface_polygon_row_columns, point_set_surface_point_at, polygonal_surface_point,
};

#[cfg(test)]
mod tests;
