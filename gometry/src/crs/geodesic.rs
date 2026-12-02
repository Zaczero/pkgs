//! Geographic metric math: GeographicLib point-to-point geodesics and the
//! shared chart-edge area/length integrals, with the `MetricModel` that selects
//! each CRS-aware operation. The geodesic instance cache (`with_geodesic`)
//! reaches its thread-local storage in the parent via `super`.

pub(crate) use geographiclib_rs::{DirectGeodesic, InverseGeodesic};

use crate::crs::{
    CRS_GEODESIC_CACHE, CRS_GEODESIC_CACHE_CAPACITY, CachedGeodesicObject, CrsError, CrsInfo,
    GeodesicDirectInfo, ensure_thread_caches_current, lru_insert, lru_promote, normalize,
};
use crate::error::Result;

mod affine_latitude;
mod bearing;
mod cache;
mod centroid;
mod chart_edge;
mod distance;
mod domain;
mod edge_distance;
mod ellipsoid_metric;
mod envelope;
mod literal_length;
mod lrs;
mod measure;
mod metric_model;
mod normal_length;
mod path_integral;
pub(crate) use path_integral::integrate as integrate_source_parameter;
mod route;
#[cfg(test)]
mod tests;

pub(crate) use bearing::{
    EllipsoidShape, GeodesicCalculation, ellipsoid_shape_at, finite, geodesic_bearing,
    geodesic_destination, geodesic_point_between,
};
pub(crate) use cache::{
    GEODESIC_SERIES_MAX_FLATTENING, with_geodesic_at, with_geodesic_cache_at,
    with_geodesic_chart_cache_at,
};
pub(crate) use centroid::physical_centroid;
pub(crate) use chart_edge::ChartEdge;
pub(crate) use chart_edge::authalic::AuthalicSeries;
pub(crate) use distance::{
    geodesic_point_distances, geodesic_point_pair_distance, geodesic_point_pair_distances,
    geodesic_point_pair_dwithin, geodesic_point_pair_dwithin_one, geodesic_points_dwithin,
    selected_geodesic_frechet_with_scratch,
};
pub(crate) use domain::{
    ensure_geodesic_lonlat_crs_at, ensure_geographic_columns_in_frame,
    ensure_geographic_coordseq_in_frame, ensure_geographic_domain_in_frame,
    ensure_geographic_lonlat, ensure_geographic_lonlat_in_frame, ensure_geographic_row_in_frame,
    geographic_lonlat_result,
};
#[cfg(test)]
pub(crate) use edge_distance::test_counters as point_edge_test_counters;
pub(crate) use edge_distance::{
    EVALUATION_SAFETY_CEILING as POINT_EDGE_EVALUATION_SAFETY_CEILING, NormalContinuationSample,
    NormalDistanceCurve, NormalDistanceSection, NormalSectionAttainment, NormalSectionEndpoint,
    NormalSourcePosition, PointEdgeScratch, admit_cross_track_source, normal_great_circle_distance,
    normal_radius_lower_bound, point_normal_section_bounds, point_normal_section_query,
    spherical_point_arc_distance, spherical_point_distance_wide,
};
pub(crate) use ellipsoid_metric::{EllipsoidMetric, inverse_distance, inverse_distance_azimuths};
pub(crate) use envelope::{GeodesicBoxEnvelopeBound, GeodesicChartBox, GeodesicEnvelopeBound};
pub(crate) use literal_length::{
    LiteralContinuationCurve, LiteralContinuationSample, LiteralPathStations,
    literal_line_length_columns, literal_polygon_length_columns, literal_shape_length,
    literal_station_fraction,
};
pub(crate) use lrs::{
    chart_line_interpolate_coordseq_admitted, chart_line_locate_coordseq_admitted,
    chart_line_substring_coordseq_admitted, metric_interpolate_m,
    with_geographic_coordseq_metric_at,
};
#[cfg(test)]
pub(crate) use measure::with_ellipsoid_metric;
pub(crate) use measure::{
    DistanceMode, chart_line_length_columns, chart_shape_area, chart_shape_length,
    geodesic_interpolate_on_line, planar_geographic_shape_area, with_ellipsoid_metric_at,
    with_resolved_ellipsoid_metric_at,
};
pub(crate) use metric_model::{
    GeodesicMetric, MetricModel, ResolvedMetric, SelectedSphere, ensure_3d_metric,
    ensure_3d_metric_at, geographic_metric_frame_at, metric_model, metric_model_at,
    metric_model_meters, metric_model_meters_at, with_geographic_metric_erased_at,
};
pub(crate) use normal_length::{
    normal_arc_parameter_at_fraction, normal_line_length_columns, normal_polygon_length_columns,
    normal_shape_length, normal_sphere_line_length_columns,
};
#[cfg(test)]
pub(crate) use path_integral::{
    QuadratureTestProgress, quadrature_test_progress, reset_quadrature_test_progress,
};
pub(crate) use route::{checked_geodesic_route, sincos_degrees};

/// Invert a measured arclength fraction on the unit source-parameter interval.
/// Keep the fixed resolution and send exact ties to the upper bracket.
fn bisect_arclength_fraction(
    fraction: f64,
    mut measure: impl FnMut(f64) -> Result<f64>,
) -> Result<f64> {
    let (mut low, mut high) = (0.0, 1.0);
    for _ in 0..42 {
        let middle = f64::midpoint(low, high);
        if measure(middle)? < fraction {
            low = middle;
        } else {
            high = middle;
        }
    }
    Ok(f64::midpoint(low, high))
}
