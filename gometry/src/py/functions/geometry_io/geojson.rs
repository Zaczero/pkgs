use std::borrow::Cow;
use std::fmt;

use pyo3::exceptions::PyTypeError;
use pyo3::prelude::*;
use pyo3::pybacked::PyBackedStr;
use pyo3::types::{
    PyBool, PyByteArray, PyBytes, PyDict, PyFloat, PyInt, PyList, PyMemoryView, PyString,
};
use serde::de::{self, IgnoredAny, MapAccess, SeqAccess, Visitor};
use serde::{Deserialize, Deserializer};
use serde_json::Value;
use serde_json::value::RawValue;

use crate::collections::{HashMap, try_hash_map};
use crate::geometry::space::GeometryModel;
use crate::py::functions::bulk_rows::{StreamedShape, batch_bulk};
use crate::py::space::PySpace;
use crate::py::{errors, support};
use crate::{
    Crs, GeoJsonDecodeContext, PyGeometry, PyGeometryArray, Shape, Space, Typed, Wgs84DefaultCrs,
    coerce_geojson_geometry_value, coerce_geojson_geometry_value_at, coordinate_epoch_option,
    exact_geometry, exact_geometry_array, guard_epoch_frame, io, is_concrete_batch,
    mapping_as_dict, parse_geojson_geometry_value, py_bool, require_geojson_crs,
};

enum DecodedGeoJson {
    Array(PyGeometryArray),
    Scalar(Shape, Space),
}

fn decode_geojson_value(
    parsed: &Value,
    crs: Option<Crs>,
    epoch: Option<f64>,
) -> crate::error::Result<DecodedGeoJson> {
    if parsed
        .as_object()
        .and_then(|object| object.get("type"))
        .and_then(Value::as_str)
        == Some("FeatureCollection")
    {
        let fixed = io::LegacyGeoJsonCrsPolicy::Fixed(crs.as_deref());
        let features = geojson_feature_collection(parsed)?
            .expect("type checked before detached FeatureCollection parse");
        io::GeoJsonCrs::new(fixed).reconcile_tree(parsed)?;
        let geometries = feature_value_array(features, crs, epoch)?;
        return Ok(DecodedGeoJson::Array(geometries));
    }
    let Some((shape, frame)) = coerce_geojson_geometry_value(
        parsed,
        GeoJsonDecodeContext::GeometryLike,
        io::LegacyGeoJsonCrsPolicy::Fixed(crs.as_deref()),
        epoch,
    )?
    else {
        return Err(io::IoError::geojson("GeoJSON geometry is null"));
    };
    Ok(DecodedGeoJson::Scalar(shape, frame))
}

fn decoded_geojson_into_py(py: Python<'_>, decoded: DecodedGeoJson) -> PyResult<Py<PyAny>> {
    match decoded {
        DecodedGeoJson::Array(array) => Ok(array.into_pyobject(py)?.unbind().into()),
        DecodedGeoJson::Scalar(shape, frame) => Ok(Typed(PyGeometry::with_frame(shape, frame))
            .into_pyobject(py)?
            .unbind()),
    }
}

fn geometry_document_into_py(
    py: Python<'_>,
    decoded: DecodedGeoJson,
    as_features: bool,
) -> PyResult<Py<PyAny>> {
    if !as_features {
        return decoded_geojson_into_py(py, decoded);
    }
    let values = match decoded {
        DecodedGeoJson::Array(array) => array.into_pyobject(py)?.into_any(),
        DecodedGeoJson::Scalar(shape, frame) => {
            let geometry = Typed(PyGeometry::with_frame(shape, frame)).into_pyobject(py)?;
            PyList::new(py, [geometry])?.into_any()
        },
    };
    Ok(support::features_type(py)?.call1((values,))?.unbind())
}

/// Parse GeoJSON geometry, rows, or feature metadata.
///
/// Geometry, Feature and FeatureCollection documents decode to ``Geometry``,
/// ``Feature`` and ``Features`` respectively. A mixed row batch becomes
/// ``Features``; a geometry-only batch becomes ``GeometryArray``.
///
/// Coordinate sequences are **axis-uniform**: every position in one sequence
/// (LineString, MultiPoint member list, ring, …) must share the same axes
/// (all XY or all XYZ). RFC 7946 makes the third ordinate optional per
/// position, but gometry's coordinate model requires finite values on every
/// active ordinate and rejects non-finite coordinates, so mixed XY/XYZ within
/// one sequence is a ``ParseError`` rather than a silent 0-elevation fill.
/// Distinct members of a ``GeometryCollection`` may still differ in axes.
///
/// Parameters
/// ----------
/// data : str, mapping, row iterable, or dataframe/Arrow column
///     A GeoJSON string, mapping, row iterable, or pandas/Polars Series or
///     PyArrow Array/ChunkedArray. Feature and FeatureCollection inputs are
///     accepted. Missing column values become missing rows.
///
/// as_features : bool
///     When true, normalize any supported input to ``Features``, including
///     geometry-only and empty batches. Missing rows retain null properties
///     and no ID. When omitted, this is false.
///
/// crs : CRS-like or None
///     CRS to attach. GeoJSON coordinates are WGS 84 by specification, so
///     the default declares OGC:CRS84 (lon/lat, matching GeoParquet);
///     pass ``None`` for a CRS-free geometry or ``crs=4326`` for EPSG:4326.
///     Only the WGS84 family (``EPSG:4326``, ``EPSG:4979``, ``OGC:CRS84``,
///     ``OGC:CRS84h``) is accepted — reproject first for other CRS. A legacy
///     top-level ``crs`` member (pre-RFC 7946) is ignored when it agrees with
///     ``crs=`` and raises on conflict or unsupported declarations.
///
/// epoch : numeric scalar or 0-D numeric array, optional
///     Coordinate epoch (decimal year) to attach as frame metadata.
///
/// space : Space, optional
///     Complete Planar interpretation for the GeoJSON coordinates. It cannot
///     be combined with non-None ``crs`` or ``epoch`` values.
///
/// Returns
/// -------
/// Geometry, GeometryArray, Feature or Features
///     The decoded value, preserving the semantic shape of the input.
///
/// Raises
/// ------
/// ParseError
///     If the GeoJSON is malformed or an unsupported type, a coordinate
///     sequence mixes axes (XY with XYZ), a coordinate integer is not exactly
///     representable as binary64, a ``bbox``, Feature ``properties`` or ``id``
///     is malformed, a Python mapping contains non-JSON data, or a legacy
///     ``crs`` member is unsupported or conflicts with ``crs``, a position
///     is outside the WGS84 domain, or a ring fails structural admission
///     (``format`` is ``"geojson"``).
/// CRSError
///     If ``crs`` is not a recognized CRS or is outside the WGS84 family, or
///     ``epoch`` is set with ``crs=None``.
/// TypeError
///     If ``space`` is non-Planar or is combined with non-None ``crs`` or
///     ``epoch`` values.
/// GeometryError
///     If ``epoch`` is not a finite decimal year.
///
/// Notes
/// -----
/// Finite decimals parse as correctly-rounded binary64 (bit-exact round-trip
/// with ``to_geojson``). Integer tokens and Python ``int`` values are admitted
/// only when exactly representable as ``float``; non-exact integers raise
/// rather than silently rounding. Text and mapping inputs share this rule.
/// Dataframe and Arrow columns are converted to their native Python row values
/// before the same decoder runs.
///
/// See Also
/// --------
/// Geometry.to_geojson : Serialize a geometry to GeoJSON.
/// Features : Immutable, aligned geometry, property and ID columns.
///
/// Examples
/// --------
/// >>> import gometry as gm
/// >>> geometry = gm.from_geojson('{"type": "Point", "coordinates": [1, 2]}')
/// >>> assert isinstance(geometry, gm.Geometry)
/// >>> geometry.to_wkt()
/// 'POINT (1 2)'
#[pyfunction]
#[pyo3(
    signature = (data, *, as_features = false, crs = Wgs84DefaultCrs::Default, epoch = None, space = None),
    text_signature = "(data, *, as_features=False, crs=..., epoch=None, space=None)"
)]
pub(crate) fn from_geojson(
    py: Python<'_>,
    data: &Bound<'_, PyAny>,
    as_features: bool,
    crs: Wgs84DefaultCrs,
    epoch: Option<&Bound<'_, PyAny>>,
    space: Option<&PySpace>,
) -> PyResult<Py<PyAny>> {
    let column = support::normalize_format_column(data)?;
    let data = column.as_ref().map_or(data, |column| column.as_any());
    let (crs, parsed_epoch) = if let Some(space) = space {
        if matches!(&crs, Wgs84DefaultCrs::Resolved(Some(_))) || epoch.is_some() {
            return Err(PyTypeError::new_err(
                "space cannot be combined with non-None crs or epoch arguments",
            ));
        }
        if space.value.model() != GeometryModel::Planar {
            return Err(PyTypeError::new_err(
                "GeoJSON coordinates use Planar edges; convert to Planar Space before import",
            ));
        }
        (space.value.frame().crs_owned(), space.value.frame().epoch())
    } else {
        (crs.into_crs(), coordinate_epoch_option("epoch", epoch)?)
    };
    require_geojson_crs(crs.as_ref().map(Crs::as_str))?;
    guard_epoch_frame(parsed_epoch, crs.as_ref())?;
    parse_features_input(py, data, crs, parsed_epoch, as_features)
}

/// Import one geometry from a Python mapping or external ``__geo_interface__``.
///
/// Coordinates are interpreted literally in a planar space. Unlike
/// ``from_geojson``, this reader does not apply WGS 84 longitude or latitude
/// bounds. Geometry type names are case-insensitive, and open polygon rings
/// with at least three positions are closed by appending the first position.
/// A ring already closed in XY must also close in Z, if present.
///
/// Parameters
/// ----------
/// value : mapping or SupportsGeoInterface
///     A geometry mapping of lists or tuples, or an external object whose
///     ``__geo_interface__`` gives such a mapping. Features, serialized data,
///     and native gometry values are not accepted. ``bbox`` and other foreign
///     metadata do not affect the geometry; a ``crs`` member is rejected.
/// space : Space, optional
///     Planar space to assign without changing any coordinates. The default
///     is an unreferenced planar space.
///
/// Returns
/// -------
/// Geometry
///     The decoded geometry, including typed empty shapes.
///
/// Raises
/// ------
/// TypeError
///     If the input carrier is not a geometry mapping or provider, or if
///     ``space`` has a non-Planar geometry model.
/// ParseError
///     If the mapping has malformed geometry, non-finite coordinates,
///     non-exact binary64 integer coordinates, or axes other than uniform
///     XY or XYZ within each geometry. Individual GeometryCollection members
///     may have different axes. ``format`` is ``"geo_interface"`` and
///     ``path`` identifies the offending member or coordinate.
///
/// See Also
/// --------
/// from_geojson : Import RFC 7946 geometry or features.
///
/// Examples
/// --------
/// >>> import gometry as gm
/// >>> point = gm.from_geo_interface(
/// ...     {"type": "Point", "coordinates": (500_000, 5_800_000)},
/// ...     space=gm.Space(crs=32632),
/// ... )
/// >>> point.to_wkt()
/// 'POINT (500000 5800000)'
#[pyfunction]
#[pyo3(signature = (value, *, space = None))]
pub(crate) fn from_geo_interface(
    py: Python<'_>,
    value: &Bound<'_, PyAny>,
    space: Option<&PySpace>,
) -> PyResult<Py<PyAny>> {
    let space = space.map_or_else(Space::default, |space| space.value.clone());
    if space.model() != GeometryModel::Planar {
        return Err(PyTypeError::new_err(
            "from_geo_interface requires a Planar space",
        ));
    }
    let carrier_error = || {
        PyTypeError::new_err(
            "from_geo_interface expects a geometry mapping or external __geo_interface__ provider",
        )
    };
    if exact_geometry(value).is_some()
        || exact_geometry_array(value).is_some()
        || value.is_instance_of::<PyString>()
        || value.is_instance_of::<PyBytes>()
        || value.is_instance_of::<PyByteArray>()
        || value.is_instance_of::<PyMemoryView>()
    {
        return Err(carrier_error());
    }
    if value.is_instance(support::feature_type(py)?)?
        || value.is_instance(support::features_type(py)?)?
    {
        return Err(carrier_error());
    }
    let interface = value.getattr_opt(pyo3::intern!(py, "__geo_interface__"))?;
    let mapping =
        mapping_as_dict(interface.as_ref().unwrap_or(value))?.ok_or_else(carrier_error)?;
    let projected = support::project_geo_interface(&mapping)?;
    let shape = py.detach(|| io::parse_geo_interface(&projected))?;
    Ok(Typed(PyGeometry::with_frame(shape, space))
        .into_pyobject(py)?
        .unbind())
}

fn parse_features_input(
    py: Python<'_>,
    data: &Bound<'_, PyAny>,
    crs: Option<Crs>,
    epoch: Option<f64>,
    as_features: bool,
) -> PyResult<Py<PyAny>> {
    if exact_geometry(data).is_some() || exact_geometry_array(data).is_some() {
        return Err(PyTypeError::new_err(
            "from_geojson expects foreign GeoJSON data; a Geometry or GeometryArray is already decoded",
        ));
    }
    if let Ok(text) = data.cast::<PyString>() {
        let text: PyBackedStr = text.extract()?;
        return parse_text_document(py, text.as_ref(), crs, epoch, as_features);
    }
    if let Some(bytes) = crate::capture_bytes(data)?.bytes() {
        let text = std::str::from_utf8(bytes.as_slice())
            .map_err(|error| io::IoError::geojson(format!("invalid GeoJSON JSON: {error}")))?;
        return parse_text_document(py, text, crs, epoch, as_features);
    }

    if let Some(interface) = data.getattr_opt(pyo3::intern!(py, "__geo_interface__"))? {
        return build_python_features(py, &interface, crs, epoch, as_features);
    }
    build_python_features(py, data, crs, epoch, as_features)
}

#[derive(Clone, Copy)]
enum FeaturePathKind {
    Single,
    Collection,
    Sequence,
}

fn feature_geometry_path(kind: FeaturePathKind, row: usize) -> String {
    match kind {
        FeaturePathKind::Single => "$.geometry".to_owned(),
        FeaturePathKind::Collection => format!("$.features[{row}].geometry"),
        FeaturePathKind::Sequence => format!("$[{row}].geometry"),
    }
}

struct TextFeatureOutput {
    geometries: PyGeometryArray,
    side_rows: Vec<(FeatureSideData, FeatureSideData)>,
}

fn parse_text_document(
    py: Python<'_>,
    text: &str,
    crs: Option<Crs>,
    epoch: Option<f64>,
    as_features: bool,
) -> PyResult<Py<PyAny>> {
    let text = text.trim_start();
    if text.starts_with('[') {
        let rows = py.detach(|| -> crate::error::Result<Vec<FeatureRow>> {
            let rows: Vec<Box<RawValue>> = support::deserialize_json(text.as_bytes())?;
            rows.into_iter()
                .enumerate()
                .map(|(index, row)| {
                    parse_serialized_feature_row(
                        row.get(),
                        feature_geometry_path(FeaturePathKind::Sequence, index),
                        crs.as_deref(),
                    )
                })
                .collect()
        })?;
        return build_features(
            py,
            rows.len(),
            rows.into_iter().map(Ok),
            crs,
            epoch,
            as_features,
        );
    }
    let metadata = if text.starts_with('{') {
        Some(py.detach(|| support::deserialize_json::<FeatureTopMeta>(text.as_bytes()))?)
    } else {
        None
    };
    match metadata {
        Some(metadata)
            if matches!(
                metadata.kind.as_deref(),
                Some("Feature" | "FeatureCollection")
            ) =>
        {
            let single = metadata.kind.as_deref() == Some("Feature");
            let output = py.detach(|| decode_features_top(metadata, crs, epoch))?;
            let features = materialize_text_features(py, output)?;
            if single && !as_features {
                Ok(features.bind(py).get_item(0)?.unbind())
            } else {
                Ok(features)
            }
        },
        _ => {
            let decoded = py.detach(|| {
                let parsed = support::deserialize_json(text.as_bytes())?;
                decode_geojson_value(&parsed, crs, epoch)
            })?;
            geometry_document_into_py(py, decoded, as_features)
        },
    }
}

fn decode_features_top(
    metadata: FeatureTopMeta,
    crs: Option<Crs>,
    epoch: Option<f64>,
) -> crate::error::Result<TextFeatureOutput> {
    let (rows_meta, collection_legacy, is_collection) = metadata.into_rows()?;
    let path_kind = if is_collection {
        FeaturePathKind::Collection
    } else {
        FeaturePathKind::Single
    };

    let mut declarations = io::GeoJsonCrs::new(io::LegacyGeoJsonCrsPolicy::Fixed(crs.as_deref()));
    if let Some(legacy) = collection_legacy.as_ref() {
        declarations.reconcile_declaration(legacy)?;
    }
    let row_capacity = rows_meta.len();
    let mut shapes = crate::array::StreamingShapes::with_capacity(0, row_capacity);
    let mut side_rows = Vec::with_capacity(row_capacity);
    for (row_index, meta) in rows_meta.into_iter().enumerate() {
        let row = feature_row_from_meta(meta, feature_geometry_path(path_kind, row_index))?;
        row.reconcile_legacy_crs(&mut declarations)?;
        match &row.geometry {
            FeatureGeometryInput::Null => {
                shapes.try_push_missing()?;
            },
            FeatureGeometryInput::Json(value) => {
                shapes.try_push(io::parse_geojson_at(value, &row.geometry_path)?)?;
            },
            FeatureGeometryInput::Raw(raw) => {
                shapes.try_push(io::parse_geojson_bytes_streaming_with_legacy_crs(
                    raw.get().as_bytes(),
                    &row.geometry_path,
                    &mut declarations,
                )?)?;
            },
        }
        validate_text_side_data(&row)?;
        side_rows.push((row.properties, row.id));
    }
    let frame = Space::new_planar(crs, epoch)?;
    let geometries = shapes.finish(frame)?;
    Ok(TextFeatureOutput {
        geometries,
        side_rows,
    })
}

fn validate_text_side_data(row: &FeatureRow) -> crate::error::Result<()> {
    if let FeatureSideData::Json(value) = &row.properties {
        let kind = match value.as_deref().map(|value| value.get().trim()) {
            None => io::GeoJsonMemberKind::Missing,
            Some("null") => io::GeoJsonMemberKind::Null,
            Some(value) if value.starts_with('{') => io::GeoJsonMemberKind::Object,
            Some(_) => io::GeoJsonMemberKind::Other,
        };
        io::validate_geojson_feature_properties(kind)?;
    }
    if let FeatureSideData::Json(value) = &row.id {
        let kind = match value.as_deref().map(|value| value.get().trim()) {
            None => io::GeoJsonMemberKind::Missing,
            Some("null") => io::GeoJsonMemberKind::Null,
            Some(value) => {
                let value: Value = support::deserialize_json(value.as_bytes())?;
                match value {
                    Value::String(_) => io::GeoJsonMemberKind::String,
                    Value::Number(_) => io::GeoJsonMemberKind::Number,
                    Value::Null | Value::Bool(_) | Value::Array(_) | Value::Object(_) => {
                        io::GeoJsonMemberKind::Other
                    },
                }
            },
        };
        io::validate_geojson_feature_id(kind)?;
    }
    Ok(())
}

fn materialize_text_features(py: Python<'_>, output: TextFeatureOutput) -> PyResult<Py<PyAny>> {
    let geometries = output.geometries.into_pyobject(py)?.into_any();
    let mut properties = Vec::with_capacity(output.side_rows.len());
    let mut ids = Vec::with_capacity(output.side_rows.len());
    let mut key_intern: HashMap<String, Py<PyString>> = try_hash_map()?;
    for (row, (property, id)) in output.side_rows.into_iter().enumerate() {
        let (property, id) = normalize_feature_side_data(py, property, id, &mut key_intern, row)?;
        properties.push(property);
        ids.push(id);
    }
    finish_features(py, geometries, properties, ids)
}

fn normalize_feature_side_data(
    py: Python<'_>,
    property: FeatureSideData,
    id: FeatureSideData,
    key_intern: &mut HashMap<String, Py<PyString>>,
    row: usize,
) -> PyResult<(Py<PyAny>, Py<PyAny>)> {
    let property = match property {
        FeatureSideData::Json(value) => {
            feature_properties_raw_py(py, value.as_deref(), key_intern, row)?
        },
        FeatureSideData::Python(value) => value,
        FeatureSideData::Null => py.None(),
    };
    let id = match id {
        FeatureSideData::Json(value) => feature_id_raw_py(py, value.as_deref(), key_intern)?,
        FeatureSideData::Python(value) => value,
        FeatureSideData::Null => py.None(),
    };
    Ok((property, id))
}

/// Finish a feature result after the native decoder has normalized and owned
/// both side-data columns. The Python constructor remains the public ingress
/// validator; this private path only publishes already aligned columns.
fn finish_features(
    py: Python<'_>,
    geometries: Bound<'_, PyAny>,
    properties: Vec<Py<PyAny>>,
    ids: Vec<Py<PyAny>>,
) -> PyResult<Py<PyAny>> {
    let properties = pyo3::types::PyTuple::new(py, properties)?;
    let ids = pyo3::types::PyTuple::new(py, ids)?;
    Ok(support::features_type(py)?
        .getattr("_from_normalized")?
        .call1((geometries, properties, ids))?
        .unbind())
}

fn reconcile_legacy_crs_detached(
    py: Python<'_>,
    row: &FeatureRow,
    crs: Option<&str>,
) -> PyResult<()> {
    py.detach(|| {
        row.reconcile_legacy_crs(&mut io::GeoJsonCrs::new(io::LegacyGeoJsonCrsPolicy::Fixed(
            crs,
        )))
    })?;
    Ok(())
}

enum FeatureGeometryInput {
    Null,
    Json(Value),
    Raw(Box<RawValue>),
}

enum FeatureSideData {
    /// Text-side properties and ids stay as validated JSON text until this
    /// boundary converts their leaves into Python objects. In particular, a
    /// JSON integer is never rounded through `serde_json::Value` before it
    /// becomes Python's arbitrary-precision `int`.
    Json(Option<Box<RawValue>>),
    Python(Py<PyAny>),
    Null,
}

struct FeatureRow {
    geometry: FeatureGeometryInput,
    geometry_path: String,
    properties: FeatureSideData,
    id: FeatureSideData,
    legacy_crs: Option<Value>,
    is_feature: bool,
}

impl FeatureRow {
    fn reconcile_legacy_crs(
        &self,
        declarations: &mut io::GeoJsonCrs<'_>,
    ) -> crate::error::Result<()> {
        if let Some(legacy) = &self.legacy_crs {
            declarations.reconcile_declaration(legacy)?;
        }
        if let FeatureGeometryInput::Json(value) = &self.geometry {
            declarations.reconcile_tree(value)?;
        }
        Ok(())
    }
}

fn feature_row_from_meta(
    feature: FeatureRowMeta,
    geometry_path: String,
) -> crate::error::Result<FeatureRow> {
    let FeatureRowMeta::Mapping {
        kind,
        geometry,
        properties,
        id,
        legacy_crs,
        bbox,
    } = feature
    else {
        return Err(io::IoError::geojson("each feature must be a mapping"));
    };
    if kind.as_deref() != Some("Feature") {
        return Err(io::IoError::geojson(
            "each feature must have type \"Feature\"",
        ));
    }
    validate_feature_bbox_raw(bbox.as_deref())?;
    let geometry = match geometry {
        FeatureGeometryValue::Missing => {
            return Err(io::IoError::geojson("each feature must have a geometry"));
        },
        FeatureGeometryValue::Null => FeatureGeometryInput::Null,
        FeatureGeometryValue::Value(raw) => FeatureGeometryInput::Raw(raw),
    };
    Ok(FeatureRow {
        geometry,
        geometry_path,
        properties: FeatureSideData::Json(properties),
        id: FeatureSideData::Json(id),
        legacy_crs,
        is_feature: true,
    })
}

fn parse_serialized_feature_row(
    text: &str,
    geometry_path: String,
    crs: Option<&str>,
) -> crate::error::Result<FeatureRow> {
    if text.trim() == "null" {
        return Ok(FeatureRow {
            geometry: FeatureGeometryInput::Null,
            geometry_path,
            properties: FeatureSideData::Null,
            id: FeatureSideData::Null,
            legacy_crs: None,
            is_feature: false,
        });
    }
    let metadata = support::deserialize_json::<FeatureTopMeta>(text.as_bytes())?;
    if metadata.kind.as_deref() != Some("Feature") {
        if metadata.kind.as_deref() == Some("FeatureCollection") {
            return Err(io::IoError::geojson(
                "FeatureCollection cannot appear inside a row batch",
            ));
        }
        let geometry = support::parse_geojson_text(text)?;
        let feature = FeatureRow {
            geometry: FeatureGeometryInput::Json(geometry),
            geometry_path,
            properties: FeatureSideData::Null,
            id: FeatureSideData::Null,
            legacy_crs: None,
            is_feature: false,
        };
        feature.reconcile_legacy_crs(&mut io::GeoJsonCrs::new(
            io::LegacyGeoJsonCrsPolicy::Fixed(crs),
        ))?;
        return Ok(feature);
    }
    let (mut rows, legacy_crs, collection) = metadata.into_rows()?;
    if collection || rows.len() != 1 {
        return Err(io::IoError::geojson(
            "each serialized row must be a GeoJSON Feature",
        ));
    }
    let feature = feature_row_from_meta(
        rows.pop().expect("one parsed Feature has one row"),
        geometry_path,
    )?;
    if let Some(legacy_crs) = legacy_crs {
        io::GeoJsonCrs::new(io::LegacyGeoJsonCrsPolicy::Fixed(crs))
            .reconcile_declaration(&legacy_crs)?;
    }
    feature.reconcile_legacy_crs(&mut io::GeoJsonCrs::new(io::LegacyGeoJsonCrsPolicy::Fixed(
        crs,
    )))?;
    validate_text_side_data(&feature)?;
    Ok(feature)
}

fn build_python_features(
    py: Python<'_>,
    data: &Bound<'_, PyAny>,
    crs: Option<Crs>,
    epoch: Option<f64>,
    as_features: bool,
) -> PyResult<Py<PyAny>> {
    // Keystone first (not abc.Mapping): keys()-only ducks that dict() accepts
    // must enter the Feature/FeatureCollection branch without an ABC gate.
    if let Some(data) = mapping_as_dict(data)? {
        validate_python_geojson_mapping_keys(&data)?;
        match python_mapping_kind(&data)? {
            Some(PythonFeatureKind::Collection) => {
                validate_python_geojson_extensions(&data, &["type", "features", "crs", "bbox"])?;
                // RFC 7946 §7.1: FeatureCollection must not carry Geometry/Feature
                // defining members (parity with from_geojson / JSON frontends).
                let mut members = io::DefiningMembers::default();
                if data.contains(pyo3::intern!(py, "coordinates"))? {
                    members.set(io::DefiningMembers::COORDINATES);
                }
                if data.contains(pyo3::intern!(py, "geometries"))? {
                    members.set(io::DefiningMembers::GEOMETRIES);
                }
                if data.contains(pyo3::intern!(py, "geometry"))? {
                    members.set(io::DefiningMembers::GEOMETRY);
                }
                if data.contains(pyo3::intern!(py, "properties"))? {
                    members.set(io::DefiningMembers::PROPERTIES);
                }
                io::reject_rfc7946_cross_type_members("FeatureCollection", members)?;
                if let Some(bbox) = data.get_item(pyo3::intern!(py, "bbox"))? {
                    validate_python_geojson_bbox(&bbox)?;
                }
                let features = data
                    .get_item(pyo3::intern!(py, "features"))?
                    .ok_or_else(|| feature_parse_error("feature collection requires features"))?;
                if let Some(legacy) = data.get_item(pyo3::intern!(py, "crs"))? {
                    let legacy = support::py_to_geojson_json_value(&legacy)?;
                    py.detach(|| {
                        io::GeoJsonCrs::new(io::LegacyGeoJsonCrsPolicy::Fixed(crs.as_deref()))
                            .reconcile_declaration(&legacy)
                    })?;
                }
                let iter = crate::py_iter_or_error(&features, || {
                    feature_parse_error("feature collection features must be iterable")
                })?;
                let crs_for_rows = crs.clone();
                return build_features(
                    py,
                    crate::optional_len(&features)?.unwrap_or_default(),
                    iter.enumerate().map(move |(row, item)| {
                        let item = item?;
                        let feature = python_feature_row(
                            py,
                            &item,
                            feature_geometry_path(FeaturePathKind::Collection, row),
                            row,
                        )?;
                        reconcile_legacy_crs_detached(py, &feature, crs_for_rows.as_deref())?;
                        Ok(feature)
                    }),
                    crs,
                    epoch,
                    true,
                );
            },
            Some(PythonFeatureKind::Feature) => {
                let feature = python_feature_row_mapping(
                    py,
                    &data,
                    feature_geometry_path(FeaturePathKind::Single, 0),
                    0,
                )?;
                reconcile_legacy_crs_detached(py, &feature, crs.as_deref())?;
                let output = build_features(py, 1, std::iter::once(Ok(feature)), crs, epoch, true)?;
                return if as_features {
                    Ok(output)
                } else {
                    Ok(output.bind(py).get_item(0)?.unbind())
                };
            },
            _ => {
                let value = parse_geojson_geometry_value(data.as_any())?;
                let decoded = py.detach(move || decode_geojson_value(&value, crs, epoch))?;
                return geometry_document_into_py(py, decoded, as_features);
            },
        }
    }
    let iter = crate::py_iter_or_error(data, || {
        PyTypeError::new_err("expected a GeoJSON document or iterable of GeoJSON rows")
    })?;
    let concrete = is_concrete_batch(data)?;
    let row_capacity = crate::optional_len(data)?.unwrap_or_default();
    if !concrete {
        let row_crs = crs.clone();
        return build_features(
            py,
            row_capacity,
            iter.enumerate().map(move |(row, item)| {
                let feature = python_input_row(py, &item?, row, row_crs.as_deref())?;
                reconcile_legacy_crs_detached(py, &feature, row_crs.as_deref())?;
                Ok(feature)
            }),
            crs,
            epoch,
            as_features,
        );
    }
    let mut properties = Vec::with_capacity(row_capacity);
    let mut ids = Vec::with_capacity(row_capacity);
    let mut has_feature = false;
    let mut key_intern: HashMap<String, Py<PyString>> = try_hash_map()?;
    let row_crs = crs.clone();
    let parse_crs = crs.clone();
    let geometries = batch_bulk(
        py,
        row_capacity,
        iter,
        |item, row| {
            let feature = python_input_row(py, item, row, row_crs.as_deref())?;
            has_feature |= feature.is_feature;
            let (property, id) = normalize_feature_side_data(
                py,
                feature.properties,
                feature.id,
                &mut key_intern,
                row,
            )?;
            properties.push(property);
            ids.push(id);
            Ok((feature.geometry, feature.geometry_path, feature.legacy_crs))
        },
        crs,
        epoch,
        None,
        move |(geometry, path, legacy), _row| {
            let policy = io::LegacyGeoJsonCrsPolicy::Fixed(parse_crs.as_deref());
            let mut declarations = io::GeoJsonCrs::new(policy);
            if let Some(legacy) = legacy {
                declarations.reconcile_declaration(&legacy)?;
            }
            match geometry {
                FeatureGeometryInput::Null => Ok(StreamedShape::Missing),
                FeatureGeometryInput::Json(value) => {
                    let Some((shape, _)) = coerce_geojson_geometry_value_at(
                        &value,
                        GeoJsonDecodeContext::NullableRow,
                        policy,
                        None,
                        &path,
                    )?
                    else {
                        return Ok(StreamedShape::Missing);
                    };
                    Ok(StreamedShape::Present {
                        shape,
                        crs: None,
                        epoch: None,
                    })
                },
                FeatureGeometryInput::Raw(raw) => {
                    let shape = io::parse_geojson_bytes_streaming_with_legacy_crs(
                        raw.get().as_bytes(),
                        &path,
                        &mut declarations,
                    )?;
                    Ok(StreamedShape::Present {
                        shape,
                        crs: None,
                        epoch: None,
                    })
                },
            }
        },
    )?;
    let geometries = geometries.into_pyobject(py)?.into_any();
    if as_features || has_feature {
        finish_features(py, geometries, properties, ids)
    } else {
        Ok(geometries.unbind())
    }
}

fn python_input_row(
    py: Python<'_>,
    item: &Bound<'_, PyAny>,
    row: usize,
    crs: Option<&str>,
) -> PyResult<FeatureRow> {
    if item.is_none() {
        return Ok(FeatureRow {
            geometry: FeatureGeometryInput::Null,
            geometry_path: feature_geometry_path(FeaturePathKind::Sequence, row),
            properties: FeatureSideData::Null,
            id: FeatureSideData::Null,
            legacy_crs: None,
            is_feature: false,
        });
    }
    if let Ok(text) = item.cast::<PyString>() {
        let text: PyBackedStr = text.extract()?;
        return py
            .detach(|| {
                parse_serialized_feature_row(
                    text.as_ref(),
                    feature_geometry_path(FeaturePathKind::Sequence, row),
                    crs,
                )
            })
            .map_err(PyErr::from);
    }
    if let Some(bytes) = crate::capture_bytes(item)?.bytes() {
        return py
            .detach(move || {
                let text = std::str::from_utf8(bytes.as_slice()).map_err(|error| {
                    io::IoError::geojson(format!("invalid GeoJSON feature JSON: {error}"))
                })?;
                parse_serialized_feature_row(
                    text,
                    feature_geometry_path(FeaturePathKind::Sequence, row),
                    crs,
                )
            })
            .map_err(PyErr::from);
    }

    if exact_geometry(item).is_some() || exact_geometry_array(item).is_some() {
        return Err(PyTypeError::new_err(
            "from_geojson expects foreign GeoJSON data; a Geometry or GeometryArray is already decoded",
        ));
    }
    let feature = item
        .getattr_opt(pyo3::intern!(py, "__geo_interface__"))?
        .unwrap_or_else(|| item.clone());
    let mapping = mapping_as_dict(&feature)?
        .ok_or_else(|| PyTypeError::new_err("each row must be a GeoJSON mapping"))?;
    let path = feature_geometry_path(FeaturePathKind::Sequence, row);
    match python_mapping_kind(&mapping)? {
        Some(PythonFeatureKind::Feature) => python_feature_row_mapping(py, &mapping, path, row),
        Some(PythonFeatureKind::Collection) => Err(feature_parse_error(
            "FeatureCollection cannot appear inside a row batch",
        )),
        None => Ok(FeatureRow {
            geometry: FeatureGeometryInput::Json(parse_geojson_geometry_value(mapping.as_any())?),
            geometry_path: format!("$[{row}]"),
            properties: FeatureSideData::Null,
            id: FeatureSideData::Null,
            legacy_crs: None,
            is_feature: false,
        }),
    }
}

#[derive(Clone, Copy)]
enum PythonFeatureKind {
    Feature,
    Collection,
}

fn validate_python_geojson_mapping_keys(mapping: &Bound<'_, PyDict>) -> PyResult<()> {
    for key in mapping.keys().iter() {
        if key.cast::<PyString>().is_err() {
            return Err(io::IoError::geojson("JSON object keys must be strings").into());
        }
    }
    Ok(())
}

fn validate_python_geojson_extensions(mapping: &Bound<'_, PyDict>, known: &[&str]) -> PyResult<()> {
    for (key, value) in mapping.iter() {
        let key = key
            .cast::<PyString>()
            .map_err(|_| PyErr::from(io::IoError::geojson("JSON object keys must be strings")))?;
        if !known.contains(&key.to_cow()?.as_ref()) {
            support::validate_geojson_json_value(&value, support::MAX_JSON_NESTING)?;
        }
    }
    Ok(())
}

fn validate_python_geojson_bbox(value: &Bound<'_, PyAny>) -> PyResult<()> {
    let bbox = support::py_to_geojson_data_value(value)?;
    io::validate_geojson_bbox(&bbox)?;
    Ok(())
}

fn python_mapping_kind(mapping: &Bound<'_, PyDict>) -> PyResult<Option<PythonFeatureKind>> {
    let Some(value) = mapping.get_item(pyo3::intern!(mapping.py(), "type"))? else {
        return Ok(None);
    };
    let Ok(value) = value.cast::<PyString>() else {
        return Ok(None);
    };
    Ok(match value.to_cow()?.as_ref() {
        "Feature" => Some(PythonFeatureKind::Feature),
        "FeatureCollection" => Some(PythonFeatureKind::Collection),
        _ => None,
    })
}

fn python_feature_row(
    py: Python<'_>,
    feature: &Bound<'_, PyAny>,
    geometry_path: String,
    row: usize,
) -> PyResult<FeatureRow> {
    // keys()+seen copier (N4): accept keys()-only ducks, not only abc.Mapping.
    let feature = mapping_as_dict(feature)?
        .ok_or_else(|| feature_parse_error("each feature must be a mapping"))?;
    python_feature_row_mapping(py, &feature, geometry_path, row)
}

fn python_feature_row_mapping(
    py: Python<'_>,
    feature: &Bound<'_, PyDict>,
    geometry_path: String,
    row: usize,
) -> PyResult<FeatureRow> {
    validate_python_geojson_mapping_keys(feature)?;
    validate_python_geojson_extensions(feature, &[
        "type",
        "geometry",
        "properties",
        "id",
        "crs",
        "bbox",
    ])?;
    if !matches!(
        python_mapping_kind(feature)?,
        Some(PythonFeatureKind::Feature)
    ) {
        return Err(feature_parse_error(
            "each feature must have type \"Feature\"",
        ));
    }
    // RFC 7946 §7.1: same defining-member exclusions as from_geojson.
    let mut members = io::DefiningMembers::default();
    if feature.contains(pyo3::intern!(py, "coordinates"))? {
        members.set(io::DefiningMembers::COORDINATES);
    }
    if feature.contains(pyo3::intern!(py, "geometries"))? {
        members.set(io::DefiningMembers::GEOMETRIES);
    }
    if feature.contains(pyo3::intern!(py, "features"))? {
        members.set(io::DefiningMembers::FEATURES);
    }
    io::reject_rfc7946_cross_type_members("Feature", members)?;
    if let Some(bbox) = feature.get_item(pyo3::intern!(py, "bbox"))? {
        validate_python_geojson_bbox(&bbox)?;
    }
    let geometry = feature
        .get_item(pyo3::intern!(py, "geometry"))?
        .ok_or_else(|| feature_parse_error("each feature must have a geometry"))?;
    let properties =
        python_feature_properties(py, feature.get_item(pyo3::intern!(py, "properties"))?, row)?;
    let id = python_feature_id(py, feature.get_item(pyo3::intern!(py, "id"))?)?;
    let legacy_crs = feature
        .get_item(pyo3::intern!(py, "crs"))?
        .map(|legacy| support::py_to_geojson_json_value(&legacy))
        .transpose()?;
    let geometry = if geometry.is_none() {
        FeatureGeometryInput::Null
    } else {
        FeatureGeometryInput::Json(parse_geojson_geometry_value(&geometry)?)
    };
    Ok(FeatureRow {
        geometry,
        geometry_path,
        properties: FeatureSideData::Python(properties),
        id: FeatureSideData::Python(id),
        legacy_crs,
        is_feature: true,
    })
}

fn python_feature_properties(
    py: Python<'_>,
    value: Option<Bound<'_, PyAny>>,
    row: usize,
) -> PyResult<Py<PyAny>> {
    let Some(value) = value else {
        io::validate_geojson_feature_properties(io::GeoJsonMemberKind::Missing)?;
        return Ok(PyDict::new(py).unbind().into());
    };
    if value.is_none() {
        io::validate_geojson_feature_properties(io::GeoJsonMemberKind::Null)?;
        return Ok(py.None());
    }
    Ok(support::geojson_feature_properties(&value, row, false)?.unbind())
}

fn python_feature_id(py: Python<'_>, value: Option<Bound<'_, PyAny>>) -> PyResult<Py<PyAny>> {
    let Some(value) = value.filter(|value| !value.is_none()) else {
        return Ok(py.None());
    };
    let kind = if value.is_instance_of::<PyBool>() {
        io::GeoJsonMemberKind::Other
    } else if value.is_instance_of::<PyString>() {
        io::GeoJsonMemberKind::String
    } else if value.is_instance_of::<PyInt>() {
        io::GeoJsonMemberKind::Number
    } else if let Ok(number) = value.cast::<PyFloat>() {
        if number.value().is_finite() {
            io::GeoJsonMemberKind::Number
        } else {
            io::GeoJsonMemberKind::NonFinite
        }
    } else {
        io::GeoJsonMemberKind::Other
    };
    io::validate_geojson_feature_id(kind)?;
    Ok(value.unbind())
}

fn build_features(
    py: Python<'_>,
    row_capacity: usize,
    rows: impl Iterator<Item = PyResult<FeatureRow>>,
    crs: Option<Crs>,
    epoch: Option<f64>,
    as_features: bool,
) -> PyResult<Py<PyAny>> {
    let mut properties = Vec::with_capacity(row_capacity);
    let mut ids = Vec::with_capacity(row_capacity);
    let mut shapes = crate::array::StreamingShapes::with_capacity(0, row_capacity);
    let mut has_feature = false;
    let mut key_intern: HashMap<String, Py<PyString>> = try_hash_map()?;
    for (row_index, row) in rows.enumerate() {
        let row = row?;
        crate::check_python_signals(py, row_index)?;
        let FeatureRow {
            geometry,
            geometry_path,
            properties: row_properties,
            id: row_id,
            is_feature,
            ..
        } = row;
        has_feature |= is_feature;
        let result = py.detach(move || -> crate::error::Result<_> {
            match geometry {
                FeatureGeometryInput::Null => {
                    shapes.try_push_missing()?;
                },
                FeatureGeometryInput::Json(value) => {
                    shapes.try_push(io::parse_geojson_at(&value, &geometry_path)?)?;
                },
                FeatureGeometryInput::Raw(raw) => {
                    let mut declarations =
                        io::GeoJsonCrs::new(io::LegacyGeoJsonCrsPolicy::Fixed(None));
                    shapes.try_push(io::parse_geojson_bytes_streaming_with_legacy_crs(
                        raw.get().as_bytes(),
                        &geometry_path,
                        &mut declarations,
                    )?)?;
                },
            }
            Ok(shapes)
        });
        shapes = match result {
            Ok(state) => state,
            Err(error) => {
                drop(properties);
                drop(ids);
                return Err(PyErr::from(error));
            },
        };

        let (property, id) =
            normalize_feature_side_data(py, row_properties, row_id, &mut key_intern, row_index)?;
        properties.push(property);
        ids.push(id);
    }
    let result = py.detach(move || -> crate::error::Result<PyGeometryArray> {
        let frame = Space::new_planar(crs, epoch)?;
        shapes.finish(frame)
    });
    let geometries = match result {
        Ok(geometries) => geometries,
        Err(error) => {
            drop(properties);
            drop(ids);
            return Err(PyErr::from(error));
        },
    };
    let geometries = geometries.into_pyobject(py)?.into_any();
    if as_features || has_feature {
        finish_features(py, geometries, properties, ids)
    } else {
        Ok(geometries.unbind())
    }
}

struct FeatureTopMeta {
    kind: Option<String>,
    features: Option<FeatureRowsMeta>,
    geometry: FeatureGeometryValue,
    properties: Option<Box<RawValue>>,
    id: Option<Box<RawValue>>,
    legacy_crs: Option<Value>,
    bbox: Option<Box<RawValue>>,
}

fn validate_feature_bbox_raw(value: Option<&RawValue>) -> crate::error::Result<()> {
    let Some(value) = value else {
        return Ok(());
    };
    let bbox: Value = support::deserialize_json(value.get().as_bytes())?;
    io::validate_geojson_bbox(&bbox)
}

impl FeatureTopMeta {
    fn into_rows(self) -> crate::error::Result<(Vec<FeatureRowMeta>, Option<Value>, bool)> {
        match self.kind.as_deref() {
            Some("FeatureCollection") => {
                validate_feature_bbox_raw(self.bbox.as_deref())?;
                match self.features {
                    Some(FeatureRowsMeta::Rows(rows)) => Ok((rows, self.legacy_crs, true)),
                    Some(FeatureRowsMeta::NotIterable) => Err(io::IoError::geojson(
                        "feature collection features must be iterable",
                    )),
                    None => Err(io::IoError::geojson("feature collection requires features")),
                }
            },
            Some("Feature") => {
                validate_feature_bbox_raw(self.bbox.as_deref())?;
                Ok((
                    vec![FeatureRowMeta::Mapping {
                        kind: self.kind,
                        geometry: self.geometry,
                        properties: self.properties,
                        id: self.id,
                        legacy_crs: self.legacy_crs,
                        bbox: None,
                    }],
                    None,
                    false,
                ))
            },
            _ => Err(io::IoError::geojson(
                "expected a Feature, FeatureCollection, or iterable of Feature mappings",
            )),
        }
    }
}

impl<'de> Deserialize<'de> for FeatureTopMeta {
    fn deserialize<D>(deserializer: D) -> std::result::Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        deserializer.deserialize_map(FeatureTopMetaVisitor)
    }
}

struct FeatureTopMetaVisitor;

impl<'de> Visitor<'de> for FeatureTopMetaVisitor {
    type Value = FeatureTopMeta;

    fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("a GeoJSON Feature or FeatureCollection object")
    }

    fn visit_map<A>(self, mut map: A) -> std::result::Result<Self::Value, A::Error>
    where
        A: MapAccess<'de>,
    {
        let mut kind = None;
        let mut features = None;
        let mut geometry = FeatureGeometryValue::Missing;
        let mut properties = None;
        let mut id = None;
        let mut legacy_crs = None;
        let mut bbox = None;
        let mut has_coordinates = false;
        let mut has_geometries = false;
        let mut has_geometry = false;
        let mut has_properties = false;
        let mut has_features = false;
        while let Some(key) = map.next_key::<String>()? {
            match key.as_str() {
                "type" => {
                    kind = map.next_value::<Value>()?.as_str().map(str::to_owned);
                },
                "features" => {
                    has_features = true;
                    features = Some(map.next_value()?);
                },
                "geometry" => {
                    has_geometry = true;
                    geometry = map.next_value()?;
                },
                "properties" => {
                    has_properties = true;
                    properties = Some(map.next_value()?);
                },
                "id" => id = Some(map.next_value()?),
                "crs" => legacy_crs = Some(map.next_value()?),
                "bbox" => bbox = Some(map.next_value()?),
                "coordinates" => {
                    has_coordinates = true;
                    let _ = map.next_value::<IgnoredAny>()?;
                },
                "geometries" => {
                    has_geometries = true;
                    let _ = map.next_value::<IgnoredAny>()?;
                },
                _ => {
                    let _ = map.next_value::<IgnoredAny>()?;
                },
            }
        }
        // RFC 7946 §7.1 before kind dispatch — same exclusions as from_geojson.
        let mut members = io::DefiningMembers::default();
        if has_coordinates {
            members.set(io::DefiningMembers::COORDINATES);
        }
        if has_geometries {
            members.set(io::DefiningMembers::GEOMETRIES);
        }
        if has_geometry {
            members.set(io::DefiningMembers::GEOMETRY);
        }
        if has_properties {
            members.set(io::DefiningMembers::PROPERTIES);
        }
        if has_features {
            members.set(io::DefiningMembers::FEATURES);
        }
        match kind.as_deref() {
            Some("Feature") => {
                io::reject_rfc7946_cross_type_members("Feature", members)
                    .map_err(de::Error::custom)?;
            },
            Some("FeatureCollection") => {
                io::reject_rfc7946_cross_type_members("FeatureCollection", members)
                    .map_err(de::Error::custom)?;
            },
            _ => {},
        }
        Ok(FeatureTopMeta {
            kind,
            features,
            geometry,
            properties,
            id,
            legacy_crs,
            bbox,
        })
    }
}

enum FeatureRowsMeta {
    Rows(Vec<FeatureRowMeta>),
    NotIterable,
}

impl<'de> Deserialize<'de> for FeatureRowsMeta {
    fn deserialize<D>(deserializer: D) -> std::result::Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        deserializer.deserialize_any(FeatureRowsMetaVisitor)
    }
}

struct FeatureRowsMetaVisitor;

macro_rules! reject_feature_scalar_values {
    ($rejected:path) => {
        fn visit_bool<E>(self, _value: bool) -> std::result::Result<Self::Value, E> {
            Ok($rejected)
        }

        fn visit_i64<E>(self, _value: i64) -> std::result::Result<Self::Value, E> {
            Ok($rejected)
        }

        fn visit_u64<E>(self, _value: u64) -> std::result::Result<Self::Value, E> {
            Ok($rejected)
        }

        fn visit_f64<E>(self, _value: f64) -> std::result::Result<Self::Value, E> {
            Ok($rejected)
        }

        fn visit_str<E>(self, _value: &str) -> std::result::Result<Self::Value, E> {
            Ok($rejected)
        }

        fn visit_string<E>(self, _value: String) -> std::result::Result<Self::Value, E> {
            Ok($rejected)
        }

        fn visit_unit<E>(self) -> std::result::Result<Self::Value, E> {
            Ok($rejected)
        }
    };
}

impl<'de> Visitor<'de> for FeatureRowsMetaVisitor {
    type Value = FeatureRowsMeta;

    fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("a feature sequence")
    }

    fn visit_seq<A>(self, mut seq: A) -> std::result::Result<Self::Value, A::Error>
    where
        A: SeqAccess<'de>,
    {
        let mut rows = Vec::new();
        if let Some(hint) = seq.size_hint() {
            crate::reserve_hint(&mut rows, hint);
        }
        while let Some(row) = seq.next_element()? {
            rows.push(row);
        }
        Ok(FeatureRowsMeta::Rows(rows))
    }

    fn visit_map<A>(self, mut map: A) -> std::result::Result<Self::Value, A::Error>
    where
        A: MapAccess<'de>,
    {
        while let Some((_key, _value)) = map.next_entry::<IgnoredAny, IgnoredAny>()? {}
        Ok(FeatureRowsMeta::NotIterable)
    }

    reject_feature_scalar_values!(FeatureRowsMeta::NotIterable);
}

enum FeatureRowMeta {
    Mapping {
        kind: Option<String>,
        geometry: FeatureGeometryValue,
        properties: Option<Box<RawValue>>,
        id: Option<Box<RawValue>>,
        legacy_crs: Option<Value>,
        bbox: Option<Box<RawValue>>,
    },
    NotMapping,
}

impl<'de> Deserialize<'de> for FeatureRowMeta {
    fn deserialize<D>(deserializer: D) -> std::result::Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        deserializer.deserialize_any(FeatureRowMetaVisitor)
    }
}

struct FeatureRowMetaVisitor;

impl<'de> Visitor<'de> for FeatureRowMetaVisitor {
    type Value = FeatureRowMeta;

    fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("a GeoJSON Feature object")
    }

    fn visit_map<A>(self, mut map: A) -> std::result::Result<Self::Value, A::Error>
    where
        A: MapAccess<'de>,
    {
        let mut kind = None;
        let mut geometry = FeatureGeometryValue::Missing;
        let mut properties = None;
        let mut id = None;
        let mut legacy_crs = None;
        let mut bbox = None;
        let mut has_coordinates = false;
        let mut has_geometries = false;
        let mut has_features = false;
        while let Some(key) = map.next_key::<String>()? {
            match key.as_str() {
                "type" => {
                    kind = map.next_value::<Value>()?.as_str().map(str::to_owned);
                },
                "geometry" => geometry = map.next_value()?,
                "properties" => properties = Some(map.next_value()?),
                "id" => id = Some(map.next_value()?),
                "crs" => legacy_crs = Some(map.next_value()?),
                "bbox" => bbox = Some(map.next_value()?),
                "coordinates" => {
                    has_coordinates = true;
                    let _ = map.next_value::<IgnoredAny>()?;
                },
                "geometries" => {
                    has_geometries = true;
                    let _ = map.next_value::<IgnoredAny>()?;
                },
                "features" => {
                    has_features = true;
                    let _ = map.next_value::<IgnoredAny>()?;
                },
                _ => {
                    let _ = map.next_value::<IgnoredAny>()?;
                },
            }
        }
        // Nested Feature rows (iterable / FeatureCollection.features) share
        // the same §7.1 validator as a top-level Feature and from_geojson.
        if kind.as_deref() == Some("Feature") {
            let mut members = io::DefiningMembers::default();
            if has_coordinates {
                members.set(io::DefiningMembers::COORDINATES);
            }
            if has_geometries {
                members.set(io::DefiningMembers::GEOMETRIES);
            }
            if has_features {
                members.set(io::DefiningMembers::FEATURES);
            }
            io::reject_rfc7946_cross_type_members("Feature", members).map_err(de::Error::custom)?;
        }
        Ok(FeatureRowMeta::Mapping {
            kind,
            geometry,
            properties,
            id,
            legacy_crs,
            bbox,
        })
    }

    fn visit_seq<A>(self, mut seq: A) -> std::result::Result<Self::Value, A::Error>
    where
        A: SeqAccess<'de>,
    {
        while let Some(_value) = seq.next_element::<IgnoredAny>()? {}
        Ok(FeatureRowMeta::NotMapping)
    }

    reject_feature_scalar_values!(FeatureRowMeta::NotMapping);
}

enum FeatureGeometryValue {
    Missing,
    Null,
    Value(Box<RawValue>),
}

impl<'de> Deserialize<'de> for FeatureGeometryValue {
    fn deserialize<D>(deserializer: D) -> std::result::Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        let value = Option::<Box<RawValue>>::deserialize(deserializer)?;
        Ok(match value {
            None => Self::Null,
            Some(value) if value.get().trim() == "null" => Self::Null,
            Some(value) => Self::Value(value),
        })
    }
}

fn feature_properties_raw_py(
    py: Python<'_>,
    value: Option<&RawValue>,
    key_intern: &mut HashMap<String, Py<PyString>>,
    row: usize,
) -> PyResult<Py<PyAny>> {
    match value {
        None => Ok(PyDict::new(py).unbind().into()),
        Some(value) if value.get().trim() == "null" => Ok(py.None()),
        Some(value) if value.get().trim_start().starts_with('{') => {
            raw_json_to_py(py, value, key_intern, Some(row))
        },
        Some(_) => Err(feature_parse_error(
            "feature properties must be a mapping or None",
        )),
    }
}

fn feature_id_raw_py(
    py: Python<'_>,
    value: Option<&RawValue>,
    key_intern: &mut HashMap<String, Py<PyString>>,
) -> PyResult<Py<PyAny>> {
    let Some(value) = value else {
        return Ok(py.None());
    };
    let text = value.get().trim();
    if text == "null" {
        return Ok(py.None());
    }
    let result = raw_json_to_py(py, value, key_intern, None)?;
    let result = result.bind(py);
    if result.is_instance_of::<PyString>()
        || (!result.is_instance_of::<PyBool>() && result.is_instance_of::<PyInt>())
        || result
            .cast::<PyFloat>()
            .is_ok_and(|number| number.value().is_finite())
    {
        Ok(result.clone().unbind())
    } else {
        Err(feature_parse_error(
            "feature id must be a string or finite number",
        ))
    }
}

/// Convert a validated RawValue into Python without routing integer lexemes
/// through binary64. This walks opaque Feature side data exactly once: the old
/// RawValue recursion reparsed and retained every container tail, turning a
/// valid depth-125 one-megabyte leaf into O(depth × payload) work.
fn raw_json_to_py(
    py: Python<'_>,
    value: &RawValue,
    key_intern: &mut HashMap<String, Py<PyString>>,
    feature_row: Option<usize>,
) -> PyResult<Py<PyAny>> {
    let mut parser = RawJsonToPy {
        py,
        text: value.get(),
        position: 0,
        key_intern,
        feature_row,
    };
    let result = parser.parse_value(0)?;
    parser.skip_whitespace();
    if parser.position != parser.text.len() {
        return Err(parser.invalid("trailing data"));
    }
    Ok(result)
}

/// A compact parser for side data that serde has already admitted as JSON.
/// `RawValue` preserves arbitrary-size integer lexemes; this cursor preserves
/// that property while avoiding recursive whole-subtree deserialization.
struct RawJsonToPy<'py, 'text, 'intern> {
    py: Python<'py>,
    text: &'text str,
    position: usize,
    key_intern: &'intern mut HashMap<String, Py<PyString>>,
    feature_row: Option<usize>,
}

impl<'text> RawJsonToPy<'_, 'text, '_> {
    fn intern_key(&mut self, key: &str) -> Py<PyString> {
        if let Some(interned) = self.key_intern.get(key) {
            return interned.clone_ref(self.py);
        }
        let py_str = PyString::new(self.py, key).unbind();
        self.key_intern
            .insert(key.to_owned(), py_str.clone_ref(self.py));
        py_str
    }

    fn invalid(&self, detail: &str) -> PyErr {
        errors::parse_error(
            format!("invalid GeoJSON Feature side data: {detail}"),
            crate::error::ParseFormat::GeoJson,
        )
    }

    fn skip_whitespace(&mut self) {
        while self
            .text
            .as_bytes()
            .get(self.position)
            .is_some_and(u8::is_ascii_whitespace)
        {
            self.advance();
        }
    }

    fn current(&self) -> Option<u8> {
        self.text.as_bytes().get(self.position).copied()
    }

    const fn advance(&mut self) {
        self.position = self.position.wrapping_add(1);
    }

    fn consume(&mut self, byte: u8) -> PyResult<()> {
        if self.current() != Some(byte) {
            return Err(self.invalid("unexpected token"));
        }
        self.advance();
        Ok(())
    }

    fn parse_value(&mut self, depth: usize) -> PyResult<Py<PyAny>> {
        if depth > crate::geometry::MAX_NESTING {
            return Err(errors::parse_error(
                format!(
                    "GeoJSON Feature side data exceeds nesting depth {}",
                    crate::geometry::MAX_NESTING
                ),
                crate::error::ParseFormat::GeoJson,
            ));
        }
        self.skip_whitespace();
        match self.current() {
            Some(b'{') => self.parse_object(depth),
            Some(b'[') => self.parse_array(depth),
            Some(b'"') => {
                let text = self.parse_string()?;
                Ok(PyString::new(self.py, text.as_ref()).into_any().unbind())
            },
            Some(b'n') => {
                self.parse_literal("null")?;
                Ok(self.py.None())
            },
            Some(b't') => {
                self.parse_literal("true")?;
                Ok(py_bool(self.py, true))
            },
            Some(b'f') => {
                self.parse_literal("false")?;
                Ok(py_bool(self.py, false))
            },
            Some(b'-' | b'0'..=b'9') => self.parse_number(),
            _ => Err(self.invalid("expected a JSON value")),
        }
    }

    fn parse_object(&mut self, depth: usize) -> PyResult<Py<PyAny>> {
        self.consume(b'{')?;
        self.skip_whitespace();
        let dict = PyDict::new(self.py);
        if self.current() == Some(b'}') {
            self.advance();
            return Ok(dict.unbind().into());
        }
        // Fast path: when keys arrive strictly sorted with no duplicates
        // (the common case for canonical GeoJSON), populate `PyDict` directly
        // with collection-interned `Py<PyString>` keys and zero intermediate
        // HashMap allocation. On out-of-order or duplicate keys, spill into a
        // sorted deduplicated pass preserving last-wins semantics and sorted
        // key order.
        let mut prev_key: Option<Cow<'text, str>> = None;
        let mut spilled: Option<Vec<(Cow<'text, str>, Py<PyAny>)>> = None;
        loop {
            self.skip_whitespace();
            if self.current() != Some(b'"') {
                return Err(self.invalid("object key is not a string"));
            }
            let key = self.parse_string()?;
            self.skip_whitespace();
            self.consume(b':')?;
            let value = match self.parse_value(depth.wrapping_add(1)) {
                Err(error)
                    if depth == 0
                        && let Some(row) = self.feature_row =>
                {
                    let key_repr = PyString::new(self.py, key.as_ref()).repr()?;
                    let detail = error.value(self.py).str()?;
                    return Err(errors::parse_error(
                        support::geojson_property_error(
                            row,
                            &key_repr.to_string(),
                            &detail.to_string(),
                        ),
                        crate::error::ParseFormat::GeoJson,
                    ));
                },
                value => value?,
            };
            if let Some(entries) = &mut spilled {
                entries.push((key, value));
            } else if prev_key.as_deref().is_none_or(|prev| prev < key.as_ref()) {
                let py_key = self.intern_key(key.as_ref());
                dict.set_item(py_key.bind(self.py), value)?;
                prev_key = Some(key);
            } else {
                let mut entries = Vec::with_capacity(dict.len().wrapping_add(2));
                for (existing_k, existing_v) in dict.iter() {
                    let existing_str = existing_k.cast::<PyString>()?.to_str()?.to_owned();
                    entries.push((Cow::Owned(existing_str), existing_v.unbind()));
                }
                entries.push((key, value));
                spilled = Some(entries);
            }
            self.skip_whitespace();
            match self.current() {
                Some(b',') => self.advance(),
                Some(b'}') => break,
                _ => return Err(self.invalid("object is missing a separator")),
            }
        }
        self.consume(b'}')?;
        if let Some(mut entries) = spilled {
            #[expect(
                clippy::disallowed_methods,
                reason = "stable sort preserves arrival order for duplicate JSON keys so keep-last dedup honors last-wins semantics"
            )]
            entries.sort_by(|left, right| left.0.as_ref().cmp(right.0.as_ref()));
            let mut iter = entries.into_iter().peekable();
            let out = PyDict::new(self.py);
            while let Some((key, value)) = iter.next() {
                if iter
                    .peek()
                    .is_some_and(|(next_key, _)| next_key.as_ref() == key.as_ref())
                {
                    continue;
                }
                let py_key = self.intern_key(key.as_ref());
                out.set_item(py_key.bind(self.py), value)?;
            }
            return Ok(out.unbind().into());
        }
        Ok(dict.unbind().into())
    }

    fn parse_array(&mut self, depth: usize) -> PyResult<Py<PyAny>> {
        self.consume(b'[')?;
        self.skip_whitespace();
        let mut values = Vec::new();
        if self.current() != Some(b']') {
            loop {
                values.push(self.parse_value(depth.wrapping_add(1))?);
                self.skip_whitespace();
                match self.current() {
                    Some(b',') => self.advance(),
                    Some(b']') => break,
                    _ => return Err(self.invalid("array is missing a separator")),
                }
            }
        }
        self.consume(b']')?;
        Ok(PyList::new(self.py, values)?.unbind().into())
    }

    fn parse_literal(&mut self, literal: &str) -> PyResult<()> {
        let end = self
            .position
            .checked_add(literal.len())
            .ok_or_else(|| self.invalid("literal length overflows"))?;
        if self.text.get(self.position..end) != Some(literal) {
            return Err(self.invalid("invalid JSON literal"));
        }
        self.position = end;
        Ok(())
    }

    fn parse_string(&mut self) -> PyResult<Cow<'text, str>> {
        let start = self.position;
        self.consume(b'"')?;
        let content_start = self.position;
        let bytes = self.text.as_bytes();
        let mut escaped = false;
        while self.position < bytes.len() {
            #[expect(
                clippy::indexing_slicing,
                reason = "self.position < bytes.len() is checked in the loop condition"
            )]
            let byte = bytes[self.position];
            self.position = self.position.wrapping_add(1);
            match byte {
                b'"' => {
                    if !escaped {
                        let content_end = self.position.wrapping_sub(1);
                        let slice = self
                            .text
                            .get(content_start..content_end)
                            .ok_or_else(|| self.invalid("invalid JSON string boundary"))?;
                        return Ok(Cow::Borrowed(slice));
                    }
                    let text = self
                        .text
                        .get(start..self.position)
                        .ok_or_else(|| self.invalid("invalid JSON string boundary"))?;
                    let decoded: String =
                        support::deserialize_json(text.as_bytes()).map_err(PyErr::from)?;
                    return Ok(Cow::Owned(decoded));
                },
                b'\\' => {
                    escaped = true;
                    if self.position >= bytes.len() {
                        return Err(self.invalid("unterminated string escape"));
                    }
                    self.position = self.position.wrapping_add(1);
                },
                0x00..=0x1F => {
                    return Err(self.invalid("unescaped control character in string"));
                },
                _ => {},
            }
        }
        Err(self.invalid("unterminated string"))
    }

    fn parse_number(&mut self) -> PyResult<Py<PyAny>> {
        let start = self.position;
        if self.current() == Some(b'-') {
            self.advance();
        }
        match self.current() {
            Some(b'0') => self.advance(),
            Some(b'1'..=b'9') => {
                self.advance();
                while matches!(self.current(), Some(b'0'..=b'9')) {
                    self.advance();
                }
            },
            _ => return Err(self.invalid("invalid JSON number")),
        }
        let mut integer = true;
        if self.current() == Some(b'.') {
            integer = false;
            self.advance();
            let fraction_start = self.position;
            while matches!(self.current(), Some(b'0'..=b'9')) {
                self.advance();
            }
            if self.position == fraction_start {
                return Err(self.invalid("invalid JSON fraction"));
            }
        }
        if matches!(self.current(), Some(b'e' | b'E')) {
            integer = false;
            self.advance();
            if matches!(self.current(), Some(b'+' | b'-')) {
                self.advance();
            }
            let exponent_start = self.position;
            while matches!(self.current(), Some(b'0'..=b'9')) {
                self.advance();
            }
            if self.position == exponent_start {
                return Err(self.invalid("invalid JSON exponent"));
            }
        }
        let text = self
            .text
            .get(start..self.position)
            .ok_or_else(|| self.invalid("invalid JSON number boundary"))?;
        if integer {
            if let Ok(value) = text.parse::<i64>() {
                return Ok(value.into_pyobject(self.py)?.unbind().into());
            }
            return self
                .py
                .get_type::<PyInt>()
                .call1((text,))
                .map(Bound::unbind);
        }
        let value = text
            .parse::<f64>()
            .map_err(|_| self.invalid("invalid JSON number"))?;
        support::validate_finite_json_number(value)
            .map_err(support::JsonValueError::into_geojson_py_err)?;
        Ok(value.into_pyobject(self.py)?.unbind().into())
    }
}

fn feature_parse_error(message: &'static str) -> PyErr {
    PyErr::from(io::IoError::geojson(message))
}

/// The features of a `GeoJSON` ``FeatureCollection``, or `None` for any other
/// `GeoJSON` value (a feature set decodes to rows, not to one geometry).
fn geojson_feature_collection(value: &Value) -> crate::error::Result<Option<&Vec<Value>>> {
    let Some(object) = value.as_object() else {
        return Ok(None);
    };
    if object.get("type").and_then(Value::as_str) != Some("FeatureCollection") {
        return Ok(None);
    }
    // RFC 7946 §7.1: FeatureCollection must not carry Geometry/Feature members.
    io::reject_rfc7946_value_object(object).map_err(|error| error.with_parse_path("$"))?;
    io::validate_geojson_bbox_member(object)?;
    object
        .get("features")
        .and_then(Value::as_array)
        .map(Some)
        .ok_or_else(|| {
            io::IoError::geojson("GeoJSON FeatureCollection requires features")
                .with_parse_path("$.features")
        })
}

/// FeatureCollection member decoder: each element MUST be a Feature (RFC 7946
/// §3.3) — identical for dict / str / bytes frontends.
fn geojson_feature_collection_member(
    value: &Value,
    path: &str,
) -> crate::error::Result<Option<Shape>> {
    let Some(object) = value.as_object() else {
        return Err(
            io::IoError::geojson("GeoJSON FeatureCollection features must be Features")
                .with_parse_path(path),
        );
    };
    if object.get("type").and_then(Value::as_str) != Some("Feature") {
        return Err(
            io::IoError::geojson("GeoJSON FeatureCollection features must be Features")
                .with_parse_path(path),
        );
    }
    io::reject_rfc7946_value_object(object).map_err(|error| error.with_parse_path(path))?;
    io::validate_geojson_feature_members(object)?;
    let geometry = object.get("geometry").ok_or_else(|| {
        io::IoError::geojson("GeoJSON Feature requires geometry").with_parse_path(path)
    })?;
    if geometry.is_null() {
        Ok(None)
    } else {
        let geometry_path = format!("{path}.geometry");
        Ok(Some(io::parse_geojson_at(geometry, &geometry_path)?))
    }
}

fn feature_value_array(
    features: &[Value],
    crs: Option<Crs>,
    epoch: Option<f64>,
) -> crate::error::Result<PyGeometryArray> {
    let mut rows = crate::array::StreamingShapes::with_capacity(0, features.len());
    for (row, feature) in features.iter().enumerate() {
        let feature_path = format!("$.features[{row}]");
        let shape = geojson_feature_collection_member(feature, &feature_path)?;
        if let Some(shape) = shape {
            rows.try_push(shape)?;
        } else {
            rows.try_push_missing()?;
        }
    }
    rows.finish(Space::new_planar(crs, epoch)?)
}

#[cfg(test)]
mod tests {
    use pyo3::exceptions::{PyKeyboardInterrupt, PyRuntimeError};

    use super::*;

    fn null_feature(py: Python<'_>) -> Bound<'_, PyDict> {
        let feature = PyDict::new(py);
        feature.set_item("type", "Feature").expect("feature type");
        feature
            .set_item("geometry", py.None())
            .expect("feature geometry");
        feature
            .set_item("properties", PyDict::new(py))
            .expect("feature properties");
        feature
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute CPython FFI")]
    fn feature_build_checks_native_pending_interrupt_before_exhaustion() {
        crate::test_support::initialize_python();
        Python::attach(|py| -> PyResult<()> {
            let _signal_guard = crate::test_support::PythonSignalTestGuard::new(py);
            let feature = null_feature(py);
            let total = 2;
            let iterator = crate::test_support::native_boundary_iterator(
                py,
                feature.as_any(),
                total,
                Some(0),
                None,
            )?;
            let result = build_python_features(py, iterator.bind(py).as_any(), None, None, true);
            let late_signal = py.check_signals().err();
            let Err(error) = result else {
                let state = iterator.bind(py).borrow();
                panic!(
                    "Feature build completed after {} calls, {} rows remain; late signal={}",
                    state.calls(),
                    state.remaining(),
                    late_signal.is_some()
                );
            };

            assert!(error.is_instance_of::<PyKeyboardInterrupt>(py));
            assert!(
                late_signal.is_none(),
                "signal was observed after Feature build"
            );
            let state = iterator.bind(py).borrow();
            assert!(
                state.calls() < total,
                "finite Feature provider was exhausted"
            );
            assert!(
                state.remaining() > 0,
                "finite Feature provider has no remaining row"
            );
            Ok(())
        })
        .expect("Feature build signal test");
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute CPython FFI")]
    fn feature_build_preserves_native_provider_exception_identity() {
        crate::test_support::initialize_python();
        Python::attach(|py| -> PyResult<()> {
            let _signal_guard = crate::test_support::PythonSignalTestGuard::new(py);
            let sentinel = PyRuntimeError::new_err("Feature iterator sentinel")
                .value(py)
                .clone()
                .into_any()
                .unbind();
            let feature = null_feature(py);
            let iterator = crate::test_support::native_boundary_iterator(
                py,
                feature.as_any(),
                2,
                None,
                Some((0, sentinel.clone_ref(py))),
            )?;
            let result = build_python_features(py, iterator.bind(py).as_any(), None, None, true);
            let late_signal = py.check_signals().err();
            let error = result.expect_err("Feature provider sentinel must be returned");

            assert!(late_signal.is_none());
            assert_eq!(error.value(py).as_ptr(), sentinel.as_ptr());
            let state = iterator.bind(py).borrow();
            assert_eq!(state.calls(), 1);
            assert_eq!(state.remaining(), 2);
            Ok(())
        })
        .expect("Feature provider exception identity test");
    }
}
