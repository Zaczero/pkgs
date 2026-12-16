//! CRS engine — libPROJ-backed transforms, introspection, catalog queries,
//! geodesy, and in-core fast paths.
//!
//! This module is the seam only: submodule declarations, the re-exported
//! public API, and the handful of shared constants. The substrate lives in
//! the children — `proj` (FFI handles + string/error utilities), `introspect`
//! (raw-pointer metadata readers), `cache` (thread-local LRU machinery),
//! `runtime` (global PROJ runtime config), `pipeline`/`transformer`/
//! `transform` (the transform engine), `in_core` (closed-form Web
//! Mercator/UTM), `catalog`/`info`/`operations`/`grids` (database queries),
//! `geodesic` (ellipsoidal math), and `types`/`options_impls`/`error` (DTOs,
//! their impls, and the error model). Children reach shared items via
//! `use super::*`.

use std::cell::RefCell;
use std::ffi::{CStr, CString};
use std::os::raw::c_char;
use std::ptr;
use std::sync::{OnceLock, RwLock};

use geographiclib_rs::Geodesic;

use crate::geometry::{CoordSeq, GeometryErrorKind, Point, Shape};

// `proj_env` + `context` before `proj`: typed ProjContext owner is path-
// includable by compile-fail fixtures; proj attaches errno and sibling handles.
mod context;
mod proj_env;
// `proj` so `#[macro_use]` makes `proj_c_string!` available to siblings.
#[macro_use]
mod proj;
mod cache;
mod catalog;
mod error;
pub(crate) mod frame;
mod geodesic;
mod geography_payload;
mod grids;
mod in_core;
mod info;
mod introspect;
pub(crate) mod local;
mod metric_selection;
mod operations;
mod options_impls;
mod pipeline;
mod proj_object;
mod rhumb;
mod runtime;
mod space_transform;
mod transform;
mod transformer;
mod types;

pub(crate) use metric_selection::{MetricSelection, SphereRadius};

#[cfg(test)]
pub(crate) static RUNTIME_STATE_TEST_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());

#[cfg(test)]
pub(crate) use cache::cache_info;
use cache::{
    CRS_AUTHORITY_MATCH_CACHE, CRS_AUTHORITY_MATCH_CACHE_CAPACITY, CRS_CATALOG_CACHE,
    CRS_CATALOG_CACHE_CAPACITY, CRS_CELESTIAL_BODIES_CACHE, CRS_CELESTIAL_BODIES_CACHE_CAPACITY,
    CRS_COMPARISON_CACHE, CRS_COMPARISON_CACHE_CAPACITY, CRS_EXPORT_CACHE,
    CRS_EXPORT_CACHE_CAPACITY, CRS_FACTOR_CACHE, CRS_FACTOR_CACHE_CAPACITY, CRS_GEODESIC_CACHE,
    CRS_GEODESIC_CACHE_CAPACITY, CRS_IN_CORE_DESCRIPTOR_CACHE,
    CRS_IN_CORE_DESCRIPTOR_CACHE_CAPACITY, CRS_INFO_CACHE, CRS_INFO_CACHE_CAPACITY,
    CRS_NAME_MATCH_CACHE, CRS_NAME_MATCH_CACHE_CAPACITY, CRS_OPERATIONS_CACHE,
    CRS_OPERATIONS_CACHE_CAPACITY, CRS_UNITS_CACHE, CRS_UNITS_CACHE_CAPACITY,
    CachedAuthorityObjects, CachedCelestialBodies, CachedCrsAuthorityMatches, CachedCrsCatalog,
    CachedCrsComparison, CachedCrsExport, CachedCrsInfo, CachedCrsNameMatch, CachedCrsOperations,
    CachedGeodesicObject, CachedProjectionFactorsObject, CachedUnits, CrsComparisonKey,
    NON_DEPRECATED_CACHE, NON_DEPRECATED_CACHE_CAPACITY, begin_transform_observation,
    ensure_thread_caches_current, record_transform_engine, with_proj_diagnostic_pipeline_at,
    with_proj_operation_at, with_proj_pipeline_at, with_proj_pipeline_indexed_at,
};
pub(crate) use cache::{
    CrsExportKey, CrsExportKind, cache_info_with_state, lru_insert, lru_promote, lru_resolve,
    thread_caches_are_current,
};
#[cfg(test)]
pub(crate) use catalog::to_wkt_with_options;
pub(crate) use catalog::{
    AuthorityLookup, CF_LINEAR_INTERNATIONAL_FOOT, CF_LINEAR_METRE, CF_LINEAR_US_SURVEY_FOOT,
    ProjStringVersion, authorities_with_state, authority_if_cached,
    catalog_name_matches_with_state, catalog_with_state, celestial_bodies_with_state, codes,
    ellipsoids, geoid_models, identify_with_state, non_deprecated, prime_meridians,
    proj_operations, same, same_if_cached, same_with_state, to_authority_with_state, to_cf,
    to_projjson, to_projjson_with_options_at, unit_info, units_with_state, utm_zones,
};
use context::{ProjContext, with_proj_context, with_proj_context_at};
pub(crate) use error::{CrsError, preserve_resource_error};
#[cfg(test)]
pub(crate) use geodesic::point_edge_test_counters;
#[cfg(test)]
pub(crate) use geodesic::with_ellipsoid_metric;
pub(crate) use geodesic::{
    ChartEdge, DistanceMode, EllipsoidMetric, GeodesicBoxEnvelopeBound, GeodesicCalculation,
    GeodesicChartBox, GeodesicEnvelopeBound, GeodesicMetric, LiteralContinuationCurve,
    LiteralContinuationSample, LiteralPathStations, MetricModel, NormalContinuationSample,
    NormalDistanceCurve, NormalDistanceSection, NormalSectionAttainment, NormalSectionEndpoint,
    NormalSourcePosition, POINT_EDGE_EVALUATION_SAFETY_CEILING, PointEdgeScratch, ResolvedMetric,
    SelectedSphere, admit_cross_track_source, chart_line_interpolate_coordseq_admitted,
    chart_line_length_columns, chart_line_locate_coordseq_admitted,
    chart_line_substring_coordseq_admitted, chart_shape_area, chart_shape_length,
    checked_geodesic_route, ellipsoid_shape_at, ensure_3d_metric, ensure_3d_metric_at,
    ensure_geographic_columns_in_frame, ensure_geographic_coordseq_in_frame,
    ensure_geographic_domain_in_frame, ensure_geographic_lonlat, ensure_geographic_lonlat_in_frame,
    ensure_geographic_row_in_frame, finite, geodesic_bearing, geodesic_destination,
    geodesic_interpolate_on_line, geodesic_point_between, geodesic_point_distances,
    geodesic_point_pair_distance, geodesic_point_pair_distances, geodesic_point_pair_dwithin,
    geodesic_point_pair_dwithin_one, geodesic_points_dwithin, geographic_lonlat_result,
    integrate_source_parameter, inverse_distance_azimuths, literal_line_length_columns,
    literal_polygon_length_columns, literal_shape_length, literal_station_fraction,
    metric_interpolate_m, metric_model, metric_model_at, metric_model_meters,
    metric_model_meters_at, normal_arc_parameter_at_fraction, normal_great_circle_distance,
    normal_line_length_columns, normal_polygon_length_columns, normal_radius_lower_bound,
    normal_shape_length, normal_sphere_line_length_columns, physical_centroid,
    planar_geographic_shape_area, point_normal_section_bounds, point_normal_section_query,
    selected_geodesic_frechet_with_scratch, sincos_degrees, spherical_point_arc_distance,
    spherical_point_distance_wide, with_ellipsoid_metric_at, with_geographic_coordseq_metric_at,
    with_resolved_ellipsoid_metric_at,
};
#[cfg(test)]
pub(crate) use geodesic::{
    QuadratureTestProgress, quadrature_test_progress, reset_quadrature_test_progress,
};
pub(crate) use geography_payload::{
    is_degree_geography_payload_crs, postgis_geography_payload_crs,
};
pub(crate) use grids::grid_info;
pub(crate) use in_core::{FixedMercatorOrdinates, FixedPlaneDomain, FixedPlaneMap};
use in_core::{
    InCoreTransform, transform_in_core_xy_batch, transform_in_core_xy_batch_indexed,
    try_in_core_transform_with_state, utm_crs,
};
pub(crate) use info::{
    AngularUnit, admits_geometry_epoch, engine_info_with_state, factor_columns, factors,
    factors_at, geostationary_footprint, info, info_if_cached, info_with_state, operation_info_at,
    operation_info_with_state,
};
pub(crate) use introspect::Confidence;
use introspect::{
    CompoundAxisMetadata, area_of_use, authority_object_info, axes, axis_role,
    compound_axis_metadata, coordinate_system_type, create_crs_transform_object, crs_type_name,
    datum_admits_geometry_epoch, datum_info, domain_infos, ellipsoid_info, exported_owned_crs,
    geographic_frame, id_authority, live_crs_admits_geometry_epoch, operation_info_from_pj,
    owned_authority_object_info, owned_crs_coordinate_operation_info, prime_meridian_info,
    spatial_axis_count, split_authority, sub_crs_infos, validate_min_confidence,
};
pub(crate) use operations::{operations_info_with_state, roundtrip_errors};
pub(crate) use options_impls::c_option_ptrs;
pub(crate) use pipeline::ProjectionTrace;
#[cfg(test)]
pub(crate) use pipeline::TracePass;
use proj::{
    OwnedCelestialBodyList, OwnedCrsInfoList, OwnedPj, OwnedProjStringList, OwnedUnitList,
    ProjArea, ProjCrsListParameters, ProjIntList, ProjObjList, ProjObject,
    ProjOperationFactoryContext, ProjPipeline, ProjTransformOptions, copy_proj_c_string,
    first_static_string_from_ptr, optional_c_string, proj_context_error_message,
    proj_error_message, take_proj_string_list,
};
#[cfg(test)]
pub(crate) use rhumb::distance_rhumb_crs;
pub(crate) use rhumb::{
    distance_rhumb_metric, rhumb_bearing_metric, rhumb_departure_longitude,
    rhumb_destination_metric, rhumb_point_between_metric,
};
pub(crate) use runtime::{
    ConfigUpdate, clear_cache, configure_runtime, coordinate_identity_crs, cstring, definition,
    normalize, normalize_pair, reset_runtime_config, runtime_state_snapshot,
};
pub(crate) use space_transform::{
    CoordinateBoxDomain, CoordinateBoxImage, CoordinateChartAffine, CoordinateDomainRelation,
    CoordinateDomainRequirement, CoordinateGeographicBoxRegularity, CoordinateMapDomain,
    CoordinateMapUse, CoordinateNormalArc, CoordinateObservation, CoordinateSurfaceRegularity,
    FixedCoordinateAffine, ForwardGridCell, ForwardGridPartition, GridSubdivision, InverseDomain,
    NativeInputAxis, NativeInputProduct, NativePhaseKind, NativePhaseMap, ObservedCoordinateBranch,
    ObservedCoordinateExecution, PhaseSample, RawCoordinateSample, SourceCoordinateSheet,
    SourceNominationCell, SpaceCoordinateRequest, SpaceCoordinateTransform, WorkingGridCell,
    binary64_cell,
};
pub(crate) use transform::{
    apply_operation, is_wgs84_lonlat, parse_epsg, proj_transform_error, transform_at,
    transform_bounds, transform_bounds_3d, transform_bounds_3d_many, transform_bounds_many,
    transform_coordinates, validate_coordinate_lanes,
};
pub(crate) use transformer::{
    DispatcherFallback, GridActivation, GridInterpolation, GridInverseRule, GridLookupFrame,
    GridPhase, GridPhaseState, GridSupportStatus, GridTimeRule, GridView, InspectionOutcome,
    NativeGridNode, NativeGridSupport, NativeInvocationContext, NativeStage, NativeSurfaceKernel,
    ObservedTransformExecution, SelectionPolicyReceipt, StageEvent, StageFamily, StageFrame,
    StageKernel, TransformPlan, TransformRequest, UnitKernel,
};
pub(crate) use types::{
    AreaOfInterest, AreaOfUse, AuthorityObjectInfo, AxisInfo, CacheBucketInfo, CacheInfo,
    CelestialBodyInfo, CfValue, CrsCatalogInfo, CrsCatalogOptions, CrsComparison,
    CrsCoordinateOperationInfo, CrsInfo, CrsNameMatchOptions, CrsObjectKind, CrsProjJsonOptions,
    CrsProjOptions, CrsWktOptions, DatumInfo, DomainInfo, EllipsoidCatalogInfo, EllipsoidInfo,
    EngineInfo, GeodesicDirectInfo, GridDatabaseInfo, GridInfo, IdentifyCandidate, MethodInfo,
    OperationInfo, OperationParameterInfo, PrimeMeridianCatalogInfo, PrimeMeridianInfo,
    ProjDirection, ProjOperationCatalogInfo, ProjectionFactorColumns, ProjectionFactors,
    RuntimeConfig, RuntimeState, TransformExecution, TransformFailure, TransformOptions, UnitInfo,
    UtmCatalogOptions, WktAxisRule, WktVersion, Zt, ZtLaneRefs, ZtLanes, ZtValues,
};

pub(crate) const WEB_MERCATOR_RADIUS: f64 = 6_378_137.0;
pub(crate) const WGS84_A: f64 = 6_378_137.0;
pub(crate) const WGS84_F: f64 = 1.0 / 298.257_223_563;
const UTM_K0: f64 = 0.9996;
const TRANSFORM_BOUNDS_MAX_DENSIFY: u32 = 10_000;
pub(crate) const DEGREE_TO_RADIAN: f64 = std::f64::consts::PI / 180.0;
