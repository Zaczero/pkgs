//! CRS-aware metric broadcasts: planar/geodesic distance, dwithin, and the
//! point operations (bearing/destination/interpolate) that depend on the CRS.

#[cfg(test)]
use crate::broadcast::ShapeData;
use crate::broadcast::{
    Arc, Bound, Bounds, CollectRows, F64Param, GeometryArrayStorage, GeometryInput, Point, Py,
    PyGeometry, PyGeometryArray, PyResult, Python, Result, Shape, Space, bool_array, crs,
    float64_array, mask_missing, point_distance, rows_err,
};

crate::tokens::token_enum! {
    /// Output units for distance and area measurements.
    pub enum DistanceUnit("unit", param = "unit") {
        /// Metres, or square metres for area.
        Meters = "meters",
    }
}
crate::tokens::token_from_pyobject!(DistanceUnit);

mod arrays;
mod pair;
mod similarity;

pub(crate) use arrays::{
    array_crs_distances, array_crs_dwithin, array_crs_dwithin_per_element, array_crs_metric_float,
};
pub(crate) use pair::{
    DegreePolicy, LonLatPointsError, ensure_geodesic_shape,
    geodesic_point_columns_dwithin_shape_values, geodesic_point_columns_to_shape_values,
    lonlat_points, metric_frechet_densified_with_scratch, metric_minimum_clearance,
    metric_minimum_clearance_line, metric_nearest_points_resolved, metric_shortest_line_resolved,
    pair_distance_geodesic, pair_distance_planar, pair_dwithin_geodesic,
    pair_dwithin_geodesic_in_domain, pair_dwithin_planar, point_multipoint_distance,
    point_spherical_line_distance, resolve_metric, resolve_metric_3d, resolve_metric_at,
    resolve_selected_metric_at, same_storage_similarity_metric_zeros, with_source_arc_context,
};
pub(crate) use similarity::{SimilarityOp, array_crs_frechet_metric_per_densify};
