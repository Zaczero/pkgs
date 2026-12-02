use crate::array::PyGeometryArray;
use crate::broadcast::metrics::{
    DistanceUnit, GeometryArrayStorage, Point, PyGeometry, PyResult, Shape, crs,
};
use crate::dispatch::MetricOp;
use crate::geographic::{GeographicFrame, lonlat as geographic};
use crate::geometry::space::Space;
use crate::geometry::storage::packed_columns::PackedColumns;
use crate::geometry::storage::{PackedStorage, PointRows};
use crate::geometry::{
    FrameDependentCachePair, FrameDependentCaches, PreparedPlan, ShapeCountQuery, SourceArcCapture,
    SourceArcContext, TopologyDomain,
};
use crate::validate_lonlat_shape;

mod clearance;
mod distance;
mod points;
mod resolve;
mod similarity;

pub(crate) use clearance::{metric_minimum_clearance, metric_minimum_clearance_line};
pub(crate) use distance::{
    metric_nearest_points_resolved, metric_shortest_line_resolved, pair_distance_geodesic,
    pair_distance_planar, pair_dwithin_geodesic, pair_dwithin_geodesic_in_domain,
    pair_dwithin_planar, point_multipoint_distance, point_spherical_line_distance,
};
pub(crate) use points::{
    LonLatPointsError, geodesic_point_columns_dwithin_shape_values,
    geodesic_point_columns_to_shape_values, lonlat_points,
};
use resolve::{dispatch_resolved_metric, prepare_geodesic_pair};
pub(crate) use resolve::{
    ensure_geodesic_shape, lonlat_shape, resolve_metric, resolve_metric_3d, resolve_metric_at,
    resolve_selected_metric_at, with_source_arc_context,
};
pub(crate) use similarity::{
    metric_frechet_densified_with_scratch, metric_hausdorff, same_storage_similarity_metric_zeros,
};
