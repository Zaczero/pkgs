use crate::{
    AABB, Bound, Bounds, BufferCapStyle, BufferJoinStyle, BufferSide, CRSError, CoordSeq,
    CoordinateAxes, Crs, DistanceUnit, DwithinDistance, FromPyObject, GeometryError,
    GeometryErrorKind, InvalidGeometryError, LineIndex, NonNegative, PlanarMetric, Point, Polygon,
    PolygonizeFull, Positive, Py, PyAny, PyAnyMethods, PyBool, PyBoolMethods, PyDictMethods, PyErr,
    PyFloatMethods, PyGeometry, PyGeometryArray, PyInt, PyListMethods, PyOnceLock, PyResult,
    PyStringMethods, PyTuple, PyTupleMethods, PyTypeError, PyTypeMethods, Python, RepairMethod,
    Result, Ring, Shape, SimplifyMethod, SmoothMethod, Space, Value, classify_input,
    exact_geometry, float_values, float_values_at_most, float_values_exact,
    metric_nearest_points_resolved, pyfunction, rows_err, wgs84_crs,
};

/// Inspect optional adapters without activating them. A blocked import is
/// present in `sys.modules` with value `None`, not a loaded module.
pub(crate) fn loaded_modules(py: Python<'_>) -> PyResult<Bound<'_, pyo3::types::PyDict>> {
    Ok(py
        .import("sys")?
        .getattr(pyo3::intern!(py, "modules"))?
        .cast_into()?)
}

pub(super) fn loaded_class<'py>(
    modules: &Bound<'py, pyo3::types::PyDict>,
    module: &str,
    name: &str,
) -> PyResult<Option<Bound<'py, PyAny>>> {
    let Some(module) = modules.get_item(module)?.filter(|m| !m.is_none()) else {
        return Ok(None);
    };
    module.getattr_opt(name)
}

/// Cached `gometry._types.Extremes` constructor — `extremes()` runs in
/// user loops, so the per-call module import + attribute lookup is hoisted
/// into a process-wide cell.
pub(crate) fn extreme_points_type(py: Python<'_>) -> PyResult<&Bound<'_, pyo3::types::PyType>> {
    static CELL: pyo3::sync::PyOnceLock<Py<pyo3::types::PyType>> = pyo3::sync::PyOnceLock::new();
    CELL.import(py, "gometry._types", "Extremes")
}

/// Cached `gometry._types.PolygonizeResult` constructor (see
/// [`extreme_points_type`]).
pub(crate) fn polygonize_result_type(py: Python<'_>) -> PyResult<&Bound<'_, pyo3::types::PyType>> {
    static CELL: pyo3::sync::PyOnceLock<Py<pyo3::types::PyType>> = pyo3::sync::PyOnceLock::new();
    CELL.import(py, "gometry._types", "PolygonizeResult")
}

/// Cached `gometry._types.Features` constructor for native feature publication.
pub(crate) fn features_type(py: Python<'_>) -> PyResult<&Bound<'_, pyo3::types::PyType>> {
    static CELL: pyo3::sync::PyOnceLock<Py<pyo3::types::PyType>> = pyo3::sync::PyOnceLock::new();
    CELL.import(py, "gometry._types", "Features")
}

/// Cached single-feature constructor used by aligned row selection.
pub(crate) fn feature_type(py: Python<'_>) -> PyResult<&Bound<'_, pyo3::types::PyType>> {
    static CELL: pyo3::sync::PyOnceLock<Py<pyo3::types::PyType>> = pyo3::sync::PyOnceLock::new();
    CELL.import(py, "gometry._types", "Feature")
}

pub(crate) fn gometry_lib_module(py: Python<'_>) -> PyResult<&Bound<'_, pyo3::types::PyModule>> {
    static CELL: pyo3::sync::PyOnceLock<Py<pyo3::types::PyModule>> = pyo3::sync::PyOnceLock::new();
    CELL.get_or_try_init(py, || py.import("gometry._lib").map(Bound::unbind))
        .map(|module| module.bind(py))
}

/// Maximum number of geometries rendered in a `GeometryArray` HTML preview.
pub(crate) const SVG_ARRAY_PREVIEW: usize = 12;

/// Finest H3 resolution (cells span ``0..=H3_MAX_RESOLUTION``).
pub(crate) const H3_MAX_RESOLUTION: u8 = 15;

mod bounds_index;
mod columns;
mod constructive;
mod extract;
mod frame_args;
pub(crate) mod geojson;
mod io_encoders;
mod linref;
mod nearest;
mod shapely;
mod site_construction;
mod tokens;
mod validate;

pub(crate) use bounds_index::{
    bounds_envelope, export_index_windows, index_bounds, index_envelopes, point_from_bounds,
};
pub(crate) use columns::{
    ColumnReader, declared_geometry_column, is_builtin_buffer, normalize_column,
    reject_geometry_storage,
};
pub(crate) use constructive::py_polygonize_full;
pub(crate) use extract::{
    FeaturePolicy, GeometryRow, OwnedBytes, OwnedGeometryItem, ensure_homogeneous_axes,
    exact_backed_bytes, extract_coordinate, extract_coordinate_or_empty, extract_points,
    geometry_source, missing_geometry_items_error, native_geometry_column,
    normalize_geometry_batch, optional_coordinates, own_geo_interface, own_geometry_item, point_xy,
    try_own_geometry_item, wkb_payload,
};
pub(crate) use frame_args::{
    Wgs84DefaultCrs, deserialized_epoch, guard_epoch_frame, parse_crs, py_text_borrow,
};
pub(crate) use geojson::{
    GeoJsonDecodeContext, JsonValueError, MAX_JSON_NESTING, coerce_geojson_geometry_value,
    coerce_geojson_geometry_value_at, deserialize_json, geojson_feature_properties,
    geojson_property_error, is_concrete_batch, is_mapping_like, is_wgs84_family_crs, is_wkt_string,
    mapping_as_dict, parse_geojson_geometry_value, parse_geojson_slice, parse_geojson_text,
    project_geo_interface, py_to_geojson_data_value, py_to_geojson_json_value, py_to_json_value,
    py_to_json_value_classified, require_geojson_crs, validate_finite_json_number,
    validate_geojson_json_value, write_geojson_feature_properties, write_json_id_string,
    write_json_integer,
};
pub(crate) use io_encoders::box_polygon;
pub(crate) use linref::{
    InterpolatePlan, PreparedLineLocate, line_interpolate_coordseq,
    line_interpolate_points_coordseq, line_interpolate_points_shape, line_interpolate_shape,
    line_interpolate_shape_m, line_locate_coordseq, line_substring_coordseq, line_substring_shape,
    line_substring_shape_m, parse_interpolate_plan, prepare_line_locate,
};
pub(crate) use nearest::{
    fixed_geometry_array_nearest_points_admitted, locate_query, nearest_point_columns_masked,
};
pub(crate) use pyo3_extra::{add_classes, add_functions};
pub(crate) use shapely::{GeometryInputRow, geometry_inputs, is_shapely_geometry};
pub(crate) use site_construction::{VoronoiPlan, point_site_metric_selection};
pub(crate) use tokens::{
    _token_vocabulary, LineReferenceBasis, NavigationPath, SpatialCurve, TriangulationMethod,
    VoronoiOutput,
};
pub(crate) use validate::{
    add_array_row_note, check_i32_min, note_array_row, parse_curve_bounds, parse_precision,
    parse_spatial_index_handle, validate_buffer_miter_limit, validate_densify_fraction,
    validate_distance, validate_dwithin_distance, validate_dwithin_distance_arg,
    validate_equals_exact_tolerance, validate_max_segment_length,
};
