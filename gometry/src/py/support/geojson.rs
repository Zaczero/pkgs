use core::fmt::NumBuffer;

use pyo3::PyErr;
use pyo3::exceptions::{PyOverflowError, PyTypeError};
use pyo3::types::{PyBytesMethods as _, PyDict, PyFloat, PyList, PyString};

use crate::error::{Error, ParseFormat};
use crate::io::{IoError, JsonPath};
use crate::py::errors::parse_error;
use crate::py::support::{
    Bound, CRSError, GeometryError, Py, PyAny, PyAnyMethods as _, PyBool, PyBoolMethods as _,
    PyDictMethods as _, PyFloatMethods as _, PyInt, PyListMethods as _, PyOnceLock, PyResult,
    PyStringMethods as _, PyTuple, PyTupleMethods as _, PyTypeMethods as _, Python, Shape, Space,
    Value,
};
use crate::py::wire_crs::has_ewkt_srid_prefix;

/// Select WKT before trying GeoJSON so malformed WKT-looking strings retain
/// the WKT error format instead of being reported as JSON failures.
pub(crate) fn is_wkt_string(text: &str) -> bool {
    let trimmed = text.trim();
    if has_ewkt_srid_prefix(text) {
        return true;
    }
    let keyword_len = trimmed
        .find(|ch: char| !ch.is_ascii_alphabetic())
        .unwrap_or(trimmed.len());
    trimmed
        .get(..keyword_len)
        .and_then(crate::io::classify_wkt_type_token)
        .is_some()
}

/// Borrow `value` as a dict when it is one, or convert any other mapping
/// (`Mapping`, `MappingProxyType`, keys()-only ducks — anything with ``keys``)
/// into a fresh `PyDict`. `None` when the value is not mapping-shaped.
///
/// Enumeration follows the **mapping protocol** (same keys ``dict(value)``
/// uses): iterate ``value.keys()``, then ``value[key]`` — never treat the
/// object as a sequence (which over-rejects keys()-only mappings with
/// ``KeyError: 0``).
///
/// Duplicate keys are rejected instead of silently overwriting earlier values.
///
/// Exact ``dict`` inputs take a shallow ``copy()`` so callers never share
/// identity with the returned mapping (feature properties contract).
pub(crate) fn mapping_as_dict<'py>(
    value: &Bound<'py, PyAny>,
) -> PyResult<Option<Bound<'py, PyDict>>> {
    if let Ok(dict) = value.cast_exact::<PyDict>() {
        return Ok(Some(dict.copy()?));
    }
    let Some(keys_attr) = value.getattr_opt(pyo3::intern!(value.py(), "keys"))? else {
        return Ok(None);
    };
    // Bare non-callable ``keys`` is not mapping-shaped. Call keys() only here
    // (the conversion owner) so probes never reacquire/consume the stream; a
    // raising keys() is a protocol error, not "not a mapping".
    if !keys_attr.is_callable() {
        return Ok(None);
    }
    let keys = keys_attr.call0()?;

    let py = value.py();
    let dict = PyDict::new(py);
    // try_iter uses PyObject_GetIter: accepts ``__iter__`` *and* legacy
    // ``__getitem__``-sequence keys (same as builtin dict(mapping)).
    for (index, key) in keys.try_iter()?.enumerate() {
        crate::check_python_signals(value.py(), index)?;
        let key = key?;
        // Distinct-key invariant: reject repeats before set_item overwrites.
        if dict.contains(&key)? {
            return Err(GeometryError::new_err("mapping has duplicate key"));
        }
        let item = value.get_item(&key)?;
        dict.set_item(key, item)?;
    }
    Ok(Some(dict))
}

/// True when *value* is mapping-shaped (exact ``dict`` or callable ``keys``).
///
/// Does **not** call or enumerate ``keys()`` — classification probes must not
/// consume a one-shot key stream or swallow a raising ``keys()`` as "not a
/// mapping". The conversion owner ([`mapping_as_dict`]) is the only caller.
pub(crate) fn is_mapping_like(value: &Bound<'_, PyAny>) -> PyResult<bool> {
    if value.cast_exact::<PyDict>().is_ok() {
        return Ok(true);
    }
    let Some(keys_attr) = value.getattr_opt(pyo3::intern!(value.py(), "keys"))? else {
        return Ok(false);
    };
    Ok(keys_attr.is_callable())
}

/// Scalar-vs-iterable classification that retains a successfully acquired
/// iterator (no double-acquire) and propagates genuine protocol errors from
/// ``__iter__`` / ``__getitem__``.
pub(crate) enum ScalarOrIterator<'py> {
    Scalar,
    Bytes(crate::OwnedBytes),
    GeoInterface(Bound<'py, PyAny>),
    Iterator(Bound<'py, pyo3::types::PyIterator>),
}

/// Classify *value* as a GeoJSON scalar document (string / bytes / mapping /
/// ``__geo_interface__``) or a retained row iterator for bulk ingestion.
///
/// Mapping classification uses [`is_mapping_like`] (no ``keys()`` call). When
/// the value is not a known scalar shape, the iterator is acquired once;
/// protocol exceptions propagate rather than being re-read as "scalar".
pub(crate) fn classify_scalar_or_iterator<'py>(
    value: &Bound<'py, PyAny>,
) -> PyResult<ScalarOrIterator<'py>> {
    if value.cast::<PyString>().is_ok() {
        return Ok(ScalarOrIterator::Scalar);
    }
    if let Some(bytes) = crate::capture_bytes(value)?.bytes() {
        return Ok(ScalarOrIterator::Bytes(bytes));
    }
    if is_mapping_like(value)? {
        return Ok(ScalarOrIterator::Scalar);
    }
    if let Some(interface) = value.getattr_opt(pyo3::intern!(value.py(), "__geo_interface__"))? {
        return Ok(ScalarOrIterator::GeoInterface(interface));
    }
    Ok(ScalarOrIterator::Iterator(value.try_iter()?))
}

/// Concrete containers can be snapshotted before one detached batch parse.
/// Everything else remains a general iterator and must retain fail-fast row
/// consumption semantics.
pub(crate) fn is_concrete_batch(value: &Bound<'_, PyAny>) -> PyResult<bool> {
    use crate::py::numpy::is_numpy_ndarray;
    if value.cast::<PyList>().is_ok() || value.cast::<PyTuple>().is_ok() {
        return Ok(true);
    }
    is_numpy_ndarray(value)
}

/// Materialize a recognized foreign column as native Python row values.
///
/// The format readers share this boundary so pandas missing markers and Arrow
/// scalar wrappers are normalized before scalar, mapping, buffer, and iterable
/// classification. Optional dataframe packages are never imported here.
pub(crate) fn normalize_format_column<'py>(
    value: &Bound<'py, PyAny>,
) -> PyResult<Option<Bound<'py, PyAny>>> {
    let py = value.py();
    let mut kind = None;
    let mro = value.get_type().getattr(pyo3::intern!(py, "__mro__"))?;
    for base in mro.try_iter()? {
        let base = base?;
        let name_obj = base.getattr(pyo3::intern!(py, "__name__"))?;
        let module_obj = base.getattr(pyo3::intern!(py, "__module__"))?;
        let name = name_obj.cast::<PyString>()?.to_str()?;
        let module = module_obj.cast::<PyString>()?.to_str()?;
        if name == "Series" && (module == "pandas" || module == "pandas.core.series") {
            kind = Some("pandas");
            break;
        }
        if name == "Series" && module == "polars.series.series" {
            kind = Some("polars");
            break;
        }
        if module == "pyarrow.lib" && (name == "ChunkedArray" || name.ends_with("Array")) {
            kind = Some("arrow");
            break;
        }
    }
    let Some(kind) = kind else {
        return Ok(None);
    };

    let method = match kind {
        "pandas" => pyo3::intern!(py, "tolist"),
        "polars" => pyo3::intern!(py, "to_list"),
        "arrow" => pyo3::intern!(py, "to_pylist"),
        _ => unreachable!("the recognized column kind has one conversion method"),
    };
    let values = value.call_method0(method)?.cast::<PyList>()?.clone();
    if kind != "pandas" {
        return Ok(Some(values.into_any()));
    }

    let missing = value
        .call_method0("isna")?
        .call_method0("tolist")?
        .cast::<PyList>()?
        .clone();
    if missing.len() != values.len() {
        return Err(pyo3::exceptions::PyRuntimeError::new_err(
            "pandas Series missing-value mask changed its row count",
        ));
    }
    let mut rows = Vec::with_capacity(values.len());
    for row in 0..values.len() {
        if missing.get_item(row)?.extract::<bool>()? {
            rows.push(py.None());
        } else {
            rows.push(values.get_item(row)?.unbind());
        }
    }
    Ok(Some(PyList::new(py, rows)?.into_any()))
}

#[derive(Clone, Copy)]
enum JsonProjection<'a> {
    Full,
    GeoJsonFull,
    /// Geometry-shaped keys only (plus nested legacy ``crs``), so feature
    /// metadata is checked without being used to construct the geometry.
    Geometry,
    /// In-memory geometry only: ignore foreign fields and retain defining
    /// members (and forbidden legacy CRS declarations) for shape admission.
    GeoInterface(&'a JsonPath<'a>),
    /// JSON data whose numeric values are not geometry coordinates. Large
    /// Python integers remain JSON numbers even when binary64 would round them.
    Data,
}

/// Conversion failures with semantic information retained for callers that
/// need to classify a JSON boundary without inspecting its display text.
pub(crate) enum JsonValueError {
    NonFinite,
    NonStringKey,
    NestingLimit(usize),
    FeatureDataNestingLimit,
    UnsupportedType(String),
    Python(PyErr),
}

impl From<PyErr> for JsonValueError {
    fn from(error: PyErr) -> Self {
        Self::Python(error)
    }
}

impl JsonValueError {
    fn into_py_err(self) -> PyErr {
        match self {
            Self::NonFinite => GeometryError::new_err("JSON number must be finite"),
            Self::NonStringKey => PyTypeError::new_err("JSON object keys must be strings"),
            Self::NestingLimit(max_depth) => PyErr::from(crate::io::IoError::geojson(format!(
                "GeoJSON JSON nesting exceeds the structural limit of {max_depth}"
            ))),
            Self::FeatureDataNestingLimit => parse_error(
                format!(
                    "GeoJSON Feature side data exceeds nesting depth {}",
                    crate::geometry::MAX_NESTING
                ),
                crate::error::ParseFormat::GeoJson,
            ),
            Self::UnsupportedType(name) => {
                GeometryError::new_err(format!("unsupported JSON value type {name}"))
            },
            Self::Python(error) => error,
        }
    }

    pub(crate) fn into_geojson_py_err(self) -> PyErr {
        match self {
            Self::NonFinite => crate::io::IoError::geojson("JSON number must be finite").into(),
            Self::NonStringKey => {
                crate::io::IoError::geojson("JSON object keys must be strings").into()
            },
            Self::NestingLimit(max_depth) => crate::io::IoError::geojson(format!(
                "GeoJSON JSON nesting exceeds the structural limit of {max_depth}"
            ))
            .into(),
            Self::FeatureDataNestingLimit => parse_error(
                format!(
                    "GeoJSON Feature side data exceeds nesting depth {}",
                    crate::geometry::MAX_NESTING
                ),
                crate::error::ParseFormat::GeoJson,
            ),
            Self::UnsupportedType(name) => {
                crate::io::IoError::geojson(format!("unsupported JSON value type {name}")).into()
            },
            Self::Python(error) => error,
        }
    }
}

/// Convert a Python `int` into a JSON number.
///
/// - Values that fit in `i64`/`u64` stay integer-shaped `Number`s (PROJJSON
///   codes, feature properties, GeoParquet frame metadata must not grow a
///   trailing `.0`).
/// - Larger magnitudes are admitted only when exactly representable as
///   binary64 (same rule as TEXT coordinate integer tokens); non-exact
///   integers raise rather than silently round.
///
/// The native coordinate decoder checks exactness for the i64/u64 range.
fn py_int_to_json_number(value: &Bound<'_, PyAny>, path: Option<&JsonPath<'_>>) -> PyResult<Value> {
    if let Ok(i) = value.extract::<i64>() {
        return Ok(Value::Number(i.into()));
    }
    if let Ok(u) = value.extract::<u64>() {
        return Ok(Value::Number(u.into()));
    }
    // Magnitude outside i64/u64: platform float conversion, then require
    // int(float) == value so only exact binary64 integers pass.
    let float = json_integer_float(value, path)?;
    if !float.is_finite() {
        return Err(inexact_python_coordinate(value, path)?);
    }
    let as_int = value.py().get_type::<PyInt>().call1((float,))?;
    if value.eq(&as_int)? {
        serde_json::Number::from_f64(float)
            .map(Value::Number)
            .ok_or_else(|| GeometryError::new_err("JSON number must be finite"))
    } else {
        Err(inexact_python_coordinate(value, path)?)
    }
}

fn inexact_python_coordinate(
    value: &Bound<'_, PyAny>,
    path: Option<&JsonPath<'_>>,
) -> PyResult<PyErr> {
    let value = value.str()?;
    let error = if let Some(path) = path {
        crate::io::inexact_coordinate(ParseFormat::GeoInterface, value)
            .with_parse_path(&path.render())
    } else {
        crate::io::inexact_coordinate(ParseFormat::GeoJson, value)
    };
    Ok(error.into())
}

fn py_int_to_json_data_number(value: &Bound<'_, PyAny>) -> Result<Value, JsonValueError> {
    if let Ok(i) = value.extract::<i64>() {
        return Ok(Value::Number(i.into()));
    }
    if let Ok(u) = value.extract::<u64>() {
        return Ok(Value::Number(u.into()));
    }
    let float = json_integer_float(value, None)?;
    serde_json::Number::from_f64(float)
        .map(Value::Number)
        .ok_or(JsonValueError::NonFinite)
}

fn json_integer_float(value: &Bound<'_, PyAny>, path: Option<&JsonPath<'_>>) -> PyResult<f64> {
    let float = match value.call_method0(pyo3::intern!(value.py(), "__float__")) {
        Ok(float) => float,
        Err(error) if error.is_instance_of::<PyOverflowError>(value.py()) => {
            return Err(path.map_or_else(
                || IoError::geojson("JSON number is outside the supported range").into(),
                |path| {
                    geo_interface_conversion_error(
                        path,
                        "coordinate integer is outside the supported range",
                    )
                    .into()
                },
            ));
        },
        Err(error) => return Err(error),
    };
    float.extract()
}

fn python_json_type_summary(
    value: &Bound<'_, PyAny>,
    depth: usize,
) -> Result<Value, JsonValueError> {
    validate_python_json_value_inner(value, depth, MAX_JSON_NESTING)?;
    if value.is_none() {
        return Ok(Value::Null);
    }
    if let Ok(value) = value.cast::<PyBool>() {
        return Ok(Value::Bool(value.is_true()));
    }
    if value.cast::<PyString>().is_ok() {
        return Ok(Value::String(String::new()));
    }
    if value.cast::<PyInt>().is_ok() {
        return Ok(Value::Number(0.into()));
    }
    if value.cast::<PyFloat>().is_ok() {
        return Ok(Value::Number(0.into()));
    }
    if mapping_as_dict(value)?.is_some() {
        return Ok(Value::Object(serde_json::Map::new()));
    }
    if value.cast::<PyList>().is_ok() || value.cast::<PyTuple>().is_ok() {
        return Ok(Value::Array(Vec::new()));
    }
    Err(JsonValueError::UnsupportedType(
        value.get_type().name()?.to_cow()?.into_owned(),
    ))
}

fn py_to_json_value_mapping(
    dict: &Bound<'_, PyDict>,
    projection: JsonProjection<'_>,
    depth: usize,
) -> Result<Value, JsonValueError> {
    let mut map = serde_json::Map::new();
    for (key, val) in dict.iter() {
        let key = key
            .cast::<PyString>()
            .map_err(|_| JsonValueError::NonStringKey)?;
        let key_str = key.to_cow()?;
        if let JsonProjection::GeoInterface(path) = projection {
            match key_str.as_ref() {
                "type" | "coordinates" | "geometries" => {
                    let member = match key_str.as_ref() {
                        "type" => "type",
                        "coordinates" => "coordinates",
                        _ => "geometries",
                    };
                    let child = path.key(member);
                    let converted = py_to_json_value_inner(
                        &val,
                        JsonProjection::GeoInterface(&child),
                        depth.wrapping_add(1),
                    )?;
                    map.insert(key_str.into_owned(), converted);
                },
                // Presence is sufficient to reject these where forbidden.
                "crs" | "geometry" | "features" | "properties" => {
                    map.insert(key_str.into_owned(), Value::Null);
                },
                _ => {},
            }
            continue;
        }
        let key_str = key_str.into_owned();
        if matches!(projection, JsonProjection::Geometry)
            && matches!(key_str.as_str(), "properties" | "id")
        {
            map.insert(
                key_str,
                python_json_type_summary(&val, depth.wrapping_add(1))?,
            );
            continue;
        }
        if matches!(projection, JsonProjection::Geometry)
            && !matches!(
                key_str.as_str(),
                "crs" | "type" | "coordinates" | "geometries" | "geometry" | "features" | "bbox"
            )
        {
            validate_python_json_value_inner(&val, depth.wrapping_add(1), MAX_JSON_NESTING)?;
            continue;
        }
        let child_projection = match projection {
            JsonProjection::Full | JsonProjection::GeoJsonFull | JsonProjection::Data => projection,
            // Keep legacy ``crs`` at every nesting level (Feature geometry,
            // FeatureCollection members, GeometryCollection children) so
            // reconciliation can see every declaration — not only the root.
            JsonProjection::Geometry if key_str == "crs" => JsonProjection::GeoJsonFull,
            JsonProjection::Geometry
                if matches!(
                    key_str.as_str(),
                    "type" | "coordinates" | "geometries" | "geometry" | "features"
                ) =>
            {
                JsonProjection::Geometry
            },
            JsonProjection::Geometry => JsonProjection::Data,
            JsonProjection::GeoInterface(_) => unreachable!("handled above"),
        };
        let converted = py_to_json_value_inner(&val, child_projection, depth.wrapping_add(1))?;
        map.insert(key_str, converted);
    }
    Ok(Value::Object(map))
}

/// Recursively convert a Python object to `serde_json::Value` without a
/// `json.dumps` round-trip. `projection` retains geometry fields while
/// validating discarded Feature metadata and extension members as JSON.
fn py_to_json_value_inner(
    value: &Bound<'_, PyAny>,
    projection: JsonProjection<'_>,
    depth: usize,
) -> Result<Value, JsonValueError> {
    let result = convert_json_value(value, projection, depth);
    if let JsonProjection::GeoInterface(path) = projection {
        result.map_err(|error| JsonValueError::Python(geo_interface_py_error(error, path)))
    } else {
        result
    }
}

fn geo_interface_conversion_error(path: &JsonPath<'_>, detail: impl Into<Box<str>>) -> Error {
    IoError::parse(ParseFormat::GeoInterface, detail).with_parse_path(&path.render())
}

fn geo_interface_py_error(error: JsonValueError, path: &JsonPath<'_>) -> PyErr {
    // Provider exceptions (and errors with positions already assigned by an
    // inner conversion) propagate without reinterpretation.
    let detail = match error {
        JsonValueError::Python(error) => return error,
        JsonValueError::NonFinite => "coordinate number must be finite".into(),
        JsonValueError::NonStringKey => "geometry mapping keys must be strings".into(),
        JsonValueError::NestingLimit(max_depth) => {
            format!("mapping nesting exceeds the structural limit of {max_depth}").into_boxed_str()
        },
        JsonValueError::UnsupportedType(name) => {
            format!("unsupported value type {name}").into_boxed_str()
        },
        JsonValueError::FeatureDataNestingLimit => {
            unreachable!("feature data is not traversed for geometry mapping import")
        },
    };
    geo_interface_conversion_error(path, detail).into()
}

fn convert_json_value(
    value: &Bound<'_, PyAny>,
    projection: JsonProjection<'_>,
    depth: usize,
) -> Result<Value, JsonValueError> {
    let max_depth = match projection {
        JsonProjection::Full => crate::geometry::MAX_NESTING,
        JsonProjection::GeoJsonFull
        | JsonProjection::Geometry
        | JsonProjection::Data
        | JsonProjection::GeoInterface(_) => MAX_JSON_NESTING,
    };
    if depth > max_depth {
        if matches!(projection, JsonProjection::Full) {
            return Err(JsonValueError::Python(PyErr::from(
                crate::io::IoError::geojson(format!(
                    "JSON nesting exceeds the limit of {max_depth}"
                )),
            )));
        }
        return Err(JsonValueError::NestingLimit(max_depth));
    }
    if value.is_none() {
        return Ok(Value::Null);
    }
    if let Ok(b) = value.cast::<PyBool>() {
        return Ok(Value::Bool(b.is_true()));
    }
    if let Ok(s) = value.cast::<PyString>() {
        return Ok(Value::String(s.to_string()));
    }
    // F3: any mapping-shaped object at nested positions (UserDict,
    // MappingProxyType, keys()-only ducks) — copy once via the keystone, then
    // walk the retained dict. Exact PyDict takes the shallow-clone fast path.
    if let Some(dict) = mapping_as_dict(value)? {
        return py_to_json_value_mapping(&dict, projection, depth);
    }
    if let Ok(list) = value.cast::<PyList>() {
        let mut values = Vec::with_capacity(list.len());
        for (index, item) in list.iter().enumerate() {
            values.push(convert_json_array_item(&item, projection, depth, index)?);
        }
        return Ok(Value::Array(values));
    }
    if let Ok(tuple) = value.cast::<PyTuple>() {
        let mut values = Vec::with_capacity(tuple.len());
        for (index, item) in tuple.iter().enumerate() {
            values.push(convert_json_array_item(&item, projection, depth, index)?);
        }
        return Ok(Value::Array(values));
    }
    // Coordinate integers must be exactly representable as binary64. Metadata
    // uses the Data projection and only needs to retain the JSON number category.
    if value.cast::<PyInt>().is_ok() && value.cast::<PyBool>().is_err() {
        return if matches!(projection, JsonProjection::Data) {
            Ok(py_int_to_json_data_number(value)?)
        } else if let JsonProjection::GeoInterface(path) = projection {
            // Inspect the actual integer, not a subclass's potentially
            // overridden __float__ or equality used by large-int conversion.
            if value.cast_exact::<PyInt>().is_ok() {
                Ok(py_int_to_json_number(value, Some(path))?)
            } else {
                let integer = value
                    .py()
                    .get_type::<PyInt>()
                    .call_method1("__index__", (value,))?;
                Ok(py_int_to_json_number(&integer, Some(path))?)
            }
        } else {
            Ok(py_int_to_json_number(value, None)?)
        };
    }
    if let Ok(f) = value.cast::<PyFloat>() {
        let f = f.value();
        return serde_json::Number::from_f64(f)
            .map(Value::Number)
            .ok_or(JsonValueError::NonFinite);
    }
    Err(JsonValueError::UnsupportedType(
        value.get_type().name()?.to_cow()?.into_owned(),
    ))
}

fn convert_json_array_item(
    item: &Bound<'_, PyAny>,
    projection: JsonProjection<'_>,
    depth: usize,
    index: usize,
) -> Result<Value, JsonValueError> {
    if let JsonProjection::GeoInterface(path) = projection {
        let path = path.index(index);
        py_to_json_value_inner(
            item,
            JsonProjection::GeoInterface(&path),
            depth.wrapping_add(1),
        )
    } else {
        py_to_json_value_inner(item, projection, depth.wrapping_add(1))
    }
}

pub(crate) fn project_geo_interface(mapping: &Bound<'_, PyDict>) -> PyResult<Value> {
    let root = JsonPath::Root("$");
    py_to_json_value_mapping(mapping, JsonProjection::GeoInterface(&root), 0)
        .map_err(|error| geo_interface_py_error(error, &root))
}

pub(crate) fn py_to_json_value(value: &Bound<'_, PyAny>) -> PyResult<Value> {
    py_to_json_value_inner(value, JsonProjection::Full, 0).map_err(JsonValueError::into_py_err)
}

pub(crate) fn py_to_geojson_json_value(value: &Bound<'_, PyAny>) -> PyResult<Value> {
    py_to_json_value_inner(value, JsonProjection::GeoJsonFull, 0)
        .map_err(JsonValueError::into_geojson_py_err)
}

pub(crate) fn py_to_geojson_data_value(value: &Bound<'_, PyAny>) -> PyResult<Value> {
    py_to_json_value_inner(value, JsonProjection::Data, 0)
        .map_err(JsonValueError::into_geojson_py_err)
}

fn validate_python_json_value_inner(
    value: &Bound<'_, PyAny>,
    depth: usize,
    depth_limit: usize,
) -> Result<(), JsonValueError> {
    if depth > depth_limit {
        return Err(JsonValueError::NestingLimit(depth_limit));
    }
    if value.is_none() || value.cast::<PyBool>().is_ok() || value.cast::<PyString>().is_ok() {
        return Ok(());
    }
    if let Some(dict) = mapping_as_dict(value)? {
        for (key, item) in dict.iter() {
            if key.cast::<PyString>().is_err() {
                return Err(JsonValueError::NonStringKey);
            }
            validate_python_json_value_inner(&item, depth.wrapping_add(1), depth_limit)?;
        }
        return Ok(());
    }
    if let Ok(list) = value.cast::<PyList>() {
        for item in list.iter() {
            validate_python_json_value_inner(&item, depth.wrapping_add(1), depth_limit)?;
        }
        return Ok(());
    }
    if let Ok(tuple) = value.cast::<PyTuple>() {
        for item in tuple.iter() {
            validate_python_json_value_inner(&item, depth.wrapping_add(1), depth_limit)?;
        }
        return Ok(());
    }
    if value.cast::<PyInt>().is_ok() {
        if value.extract::<i64>().is_err()
            && value.extract::<u64>().is_err()
            && !json_integer_float(value, None)?.is_finite()
        {
            return Err(JsonValueError::NonFinite);
        }
        return Ok(());
    }
    if let Ok(number) = value.cast::<PyFloat>() {
        return if number.value().is_finite() {
            Ok(())
        } else {
            Err(JsonValueError::NonFinite)
        };
    }
    Err(JsonValueError::UnsupportedType(
        value.get_type().name()?.to_cow()?.into_owned(),
    ))
}

pub(crate) fn validate_geojson_json_value(
    value: &Bound<'_, PyAny>,
    depth_limit: usize,
) -> PyResult<()> {
    validate_python_json_value_inner(value, 0, depth_limit)
        .map_err(JsonValueError::into_geojson_py_err)
}

/// Publish detached, JSON-only property objects for the mapping protocol,
/// json.dumps, and Python mapping ingress. Type dispatch both admits the
/// value and publishes it: there is no separate validation pass. Foreign
/// mappings are admitted through the same keystone as geometry mappings.
/// Feature snapshots use plain dictionaries and tuples; tuples become lists.
/// Neither Decimal, binary, temporal, nor geometry leaves are coerced.
pub(crate) fn geojson_feature_properties<'py>(
    value: &Bound<'py, PyAny>,
    row: usize,
    emitting: bool,
) -> PyResult<Bound<'py, PyAny>> {
    if value.is_none() {
        return Ok(value.clone());
    }
    let foreign;
    let dict = if let Ok(dict) = value.cast_exact::<PyDict>() {
        dict
    } else {
        foreign = mapping_as_dict(value)?.ok_or_else(|| {
            if emitting {
                GeometryError::new_err("feature properties must be a mapping or None")
            } else {
                crate::io::validate_geojson_feature_properties(crate::io::GeoJsonMemberKind::Other)
                    .expect_err("non-mapping Feature properties are rejected")
                    .into()
            }
        })?;
        &foreign
    };
    let output = PyDict::new(value.py());
    for (key, value) in dict.iter() {
        let check = || -> Result<(), JsonValueError> {
            geojson_property_key(&key)?;
            output.set_item(&key, geojson_property_value(&value, 1)?)?;
            Ok(())
        };
        if let Err(error) = check() {
            return Err(located_property_error(&key, row, emitting, error)?);
        }
    }
    Ok(output.into_any())
}

/// Write an admitted snapshot in its publication order without copying its
/// containers or publishing a temporary Python JSON object tree.
pub(crate) fn write_geojson_feature_properties(
    out: &mut String,
    value: &Bound<'_, PyAny>,
    row: usize,
) -> PyResult<()> {
    if value.is_none() {
        out.push_str("null");
        return Ok(());
    }
    let foreign;
    let dict = if let Ok(dict) = value.cast_exact::<PyDict>() {
        dict
    } else {
        foreign = mapping_as_dict(value)?.ok_or_else(|| {
            GeometryError::new_err("feature properties must be a mapping or None")
        })?;
        &foreign
    };
    out.push('{');
    for (index, (key, value)) in dict.iter().enumerate() {
        if index != 0 {
            out.push(',');
        }
        if let Err(error) = write_geojson_property_entry(out, &key, &value, 1) {
            return Err(located_property_error(&key, row, true, error)?);
        }
    }
    out.push('}');
    Ok(())
}

fn write_geojson_property_entry(
    out: &mut String,
    key: &Bound<'_, PyAny>,
    value: &Bound<'_, PyAny>,
    depth: usize,
) -> Result<(), JsonValueError> {
    let key = key
        .cast::<PyString>()
        .map_err(|_| JsonValueError::NonStringKey)?;
    write_json_string(out, key.to_str()?);
    out.push(':');
    write_geojson_property_value(out, value, depth)
}

fn write_geojson_property_value(
    out: &mut String,
    value: &Bound<'_, PyAny>,
    depth: usize,
) -> Result<(), JsonValueError> {
    if depth > crate::geometry::MAX_NESTING {
        return Err(JsonValueError::FeatureDataNestingLimit);
    }
    if let Ok(dict) = value.cast_exact::<PyDict>() {
        write_geojson_property_dict(out, dict, depth)?;
    } else if let Ok(tuple) = value.cast::<PyTuple>() {
        write_geojson_property_list(
            out,
            tuple.iter_borrowed().map(pyo3::Borrowed::to_owned),
            depth,
        )?;
    } else if let Ok(list) = value.cast::<PyList>() {
        write_geojson_property_list(out, list.iter(), depth)?;
    } else if let Ok(text) = value.cast::<PyString>() {
        write_json_string(out, text.to_str()?);
    } else if let Ok(number) = value.cast::<PyFloat>() {
        validate_finite_json_number(number.value())?;
        crate::io::write_json_python_float(out, number.value());
    } else if let Ok(boolean) = value.cast::<PyBool>() {
        out.push_str(if boolean.is_true() { "true" } else { "false" });
    } else if let Ok(integer) = value.cast::<PyInt>() {
        write_json_integer(out, integer)?;
    } else if value.is_none() {
        out.push_str("null");
    } else if let Some(dict) = mapping_as_dict(value)? {
        write_geojson_property_dict(out, &dict, depth)?;
    } else {
        return Err(JsonValueError::UnsupportedType(
            value.get_type().name()?.to_cow()?.into_owned(),
        ));
    }
    Ok(())
}

fn write_geojson_property_dict(
    out: &mut String,
    dict: &Bound<'_, PyDict>,
    depth: usize,
) -> Result<(), JsonValueError> {
    out.push('{');
    for (index, (key, value)) in dict.iter().enumerate() {
        if index != 0 {
            out.push(',');
        }
        write_geojson_property_entry(out, &key, &value, depth.wrapping_add(1))?;
    }
    out.push('}');
    Ok(())
}

fn write_geojson_property_list<'py>(
    out: &mut String,
    items: impl Iterator<Item = Bound<'py, PyAny>>,
    depth: usize,
) -> Result<(), JsonValueError> {
    out.push('[');
    for (index, value) in items.enumerate() {
        if index != 0 {
            out.push(',');
        }
        write_geojson_property_value(out, &value, depth.wrapping_add(1))?;
    }
    out.push(']');
    Ok(())
}

/// The wide path retains Python's configured decimal digit limit and bypasses
/// any `int` subclass repr, as the standard JSON encoder did.
pub(crate) fn write_json_integer(out: &mut String, value: &Bound<'_, PyInt>) -> PyResult<()> {
    if let Ok(integer) = value.extract::<i64>() {
        out.push_str(integer.format_into(&mut NumBuffer::new()));
    } else if let Ok(integer) = value.extract::<u64>() {
        out.push_str(integer.format_into(&mut NumBuffer::new()));
    } else {
        let text = value
            .py()
            .get_type::<PyInt>()
            .call_method1("__repr__", (value,))?;
        out.push_str(text.cast::<PyString>()?.to_str()?);
    }
    Ok(())
}

/// JSON strings historically used Python's ensure_ascii mode (including DEL).
#[expect(
    clippy::string_slice,
    reason = "both offsets are from char_indices or the end of one of its characters"
)]
fn write_json_string(out: &mut String, text: &str) {
    out.push('"');
    let mut start = 0;
    // Copy each ordinary ASCII run in bulk rather than pushing each byte.
    for (index, ch) in text.char_indices() {
        if (' '..='~').contains(&ch) && ch != '"' && ch != '\\' {
            continue;
        }
        out.push_str(&text[start..index]);
        for unit in ch.encode_utf16(&mut [0; 2]) {
            write_json_code_unit(out, *unit);
        }
        start = index.wrapping_add(ch.len_utf8());
    }
    out.push_str(&text[start..]);
    out.push('"');
}

fn write_json_code_unit(out: &mut String, unit: u16) {
    use std::fmt::Write as _;
    match unit {
        0x22 => out.push_str(r#"\""#),
        0x5C => out.push_str(r"\\"),
        0x08 => out.push_str(r"\b"),
        0x0C => out.push_str(r"\f"),
        0x0A => out.push_str(r"\n"),
        0x0D => out.push_str(r"\r"),
        0x09 => out.push_str(r"\t"),
        0x20..=0x7E => out.push(char::from(u8::try_from(unit).expect("ASCII code unit"))),
        _ => write!(out, "\\u{unit:04x}").expect("writing to String cannot fail"),
    }
}

/// Unlike properties, an ID can carry lone surrogates, which are escaped.
pub(crate) fn write_json_id_string(out: &mut String, value: &Bound<'_, PyString>) -> PyResult<()> {
    if let Ok(text) = value.to_str() {
        write_json_string(out, text);
    } else {
        let bytes = value
            .py()
            .get_type::<PyString>()
            .call_method1("encode", (value, "utf-16-le", "surrogatepass"))?;
        let bytes = bytes.cast::<pyo3::types::PyBytes>()?;
        out.push('"');
        for &[low, high] in bytes.as_bytes().as_chunks::<2>().0 {
            write_json_code_unit(out, u16::from_le_bytes([low, high]));
        }
        out.push('"');
    }
    Ok(())
}

#[cold]
fn located_property_error(
    key: &Bound<'_, PyAny>,
    row: usize,
    emitting: bool,
    error: JsonValueError,
) -> PyResult<PyErr> {
    let error = error.into_geojson_py_err();
    let message = geojson_property_error(
        row,
        &key.repr()?.to_string(),
        &error.value(key.py()).str()?.to_string(),
    );
    Ok(if emitting {
        GeometryError::new_err(message)
    } else {
        parse_error(message, crate::error::ParseFormat::GeoJson)
    })
}

fn geojson_property_key(key: &Bound<'_, PyAny>) -> Result<(), JsonValueError> {
    key.cast::<PyString>()
        .map_err(|_| JsonValueError::NonStringKey)?
        .to_str()?;
    Ok(())
}

fn geojson_property_value<'py>(
    value: &Bound<'py, PyAny>,
    depth: usize,
) -> Result<Bound<'py, PyAny>, JsonValueError> {
    if depth > crate::geometry::MAX_NESTING {
        return Err(JsonValueError::FeatureDataNestingLimit);
    }
    if let Ok(dict) = value.cast_exact::<PyDict>() {
        return geojson_property_dict(dict, depth);
    }
    if let Ok(tuple) = value.cast::<PyTuple>() {
        return geojson_property_list(value.py(), tuple.iter(), depth);
    }
    if let Ok(list) = value.cast::<PyList>() {
        return geojson_property_list(value.py(), list.iter(), depth);
    }
    if let Ok(text) = value.cast::<PyString>() {
        // CPython can hold lone surrogates that the GeoJSON decoder rejects.
        text.to_str()?;
    } else if let Ok(number) = value.cast::<PyFloat>() {
        validate_finite_json_number(number.value())?;
    } else if value.cast::<PyInt>().is_ok() {
        // json.dumps and int(text) respect Python's configurable maximum
        // decimal digit count. Only integers wider than 64 bits need a repr.
        if value.extract::<i64>().is_err() && value.extract::<u64>().is_err() {
            value
                .py()
                .get_type::<PyInt>()
                .call_method1("__repr__", (value,))?;
        }
    } else if !value.is_none() {
        if let Some(dict) = mapping_as_dict(value)? {
            return geojson_property_dict(&dict, depth);
        }
        return Err(JsonValueError::UnsupportedType(
            value.get_type().name()?.to_cow()?.into_owned(),
        ));
    }
    Ok(value.clone())
}

fn geojson_property_dict<'py>(
    source: &Bound<'py, PyDict>,
    depth: usize,
) -> Result<Bound<'py, PyAny>, JsonValueError> {
    let output = PyDict::new(source.py());
    for (key, value) in source.iter() {
        geojson_property_key(&key)?;
        output.set_item(key, geojson_property_value(&value, depth.wrapping_add(1))?)?;
    }
    Ok(output.into_any())
}

fn geojson_property_list<'py>(
    py: Python<'py>,
    values: impl Iterator<Item = Bound<'py, PyAny>>,
    depth: usize,
) -> Result<Bound<'py, PyAny>, JsonValueError> {
    let values = values
        .map(|value| geojson_property_value(&value, depth.wrapping_add(1)))
        .collect::<Result<Vec<_>, _>>()?;
    Ok(PyList::new(py, values)?.into_any())
}

pub(crate) const fn validate_finite_json_number(value: f64) -> Result<(), JsonValueError> {
    if value.is_finite() {
        Ok(())
    } else {
        Err(JsonValueError::NonFinite)
    }
}

pub(crate) fn geojson_property_error(row: usize, key_repr: &str, detail: &str) -> String {
    format!(
        "feature {row} property {key_repr}: {detail}; use a finite JSON value (objects must have string keys) or null"
    )
}

pub(crate) fn py_to_json_value_classified(
    value: &Bound<'_, PyAny>,
) -> Result<Value, JsonValueError> {
    py_to_json_value_inner(value, JsonProjection::Full, 0)
}

// Each GeometryCollection contributes an object and a `geometries` array to
// JSON nesting, so serde_json's own 128-frame guard is below the geometry cap.
// Keep a finite lexical envelope before disabling that parser guard.
pub(crate) const MAX_JSON_NESTING: usize = crate::geometry::MAX_NESTING * 2 + 16;

#[expect(
    clippy::indexing_slicing,
    reason = "the JSON scanner calls this predicate only for an in-range byte offset"
)]
fn is_non_finite_json_number(bytes: &[u8], index: usize) -> bool {
    let at_value_boundary = index == 0
        || bytes
            .get(index.wrapping_sub(1))
            .is_some_and(|byte| byte.is_ascii_whitespace() || matches!(byte, b'[' | b',' | b':'));
    if !at_value_boundary {
        return false;
    }
    let remaining = &bytes[index..];
    let token_len = if remaining.starts_with(b"-Infinity") {
        b"-Infinity".len()
    } else if remaining.starts_with(b"Infinity") {
        b"Infinity".len()
    } else if remaining.starts_with(b"NaN") {
        b"NaN".len()
    } else {
        return false;
    };
    bytes
        .get(index.wrapping_add(token_len))
        .is_none_or(|byte| byte.is_ascii_whitespace() || matches!(byte, b',' | b']' | b'}'))
}

#[cfg(target_arch = "x86_64")]
#[target_feature(enable = "avx2")]
#[expect(
    clippy::cast_possible_wrap,
    clippy::cast_sign_loss,
    clippy::cast_ptr_alignment,
    reason = "ASCII byte splats, movemask bitmasks, and _mm256_loadu_si256 unaligned loads"
)]
unsafe fn find_json_structural_avx2(bytes: &[u8]) -> usize {
    use std::arch::x86_64::{
        __m256i, _mm256_cmpeq_epi8, _mm256_loadu_si256, _mm256_movemask_epi8, _mm256_or_si256,
        _mm256_set1_epi8,
    };

    let len = bytes.len();
    let ptr = bytes.as_ptr();
    let q = _mm256_set1_epi8(b'"' as i8);
    let lb = _mm256_set1_epi8(b'{' as i8);
    let rb = _mm256_set1_epi8(b'}' as i8);
    let ls = _mm256_set1_epi8(b'[' as i8);
    let rs = _mm256_set1_epi8(b']' as i8);
    let cn = _mm256_set1_epi8(b'N' as i8);
    let ci = _mm256_set1_epi8(b'I' as i8);

    let mut i = 0_usize;
    while i.wrapping_add(32) <= len {
        // SAFETY: `i + 32 <= len`, so the 32-byte unaligned load is in bounds.
        let chunk = unsafe { _mm256_loadu_si256(ptr.add(i).cast::<__m256i>()) };
        let m1 = _mm256_or_si256(_mm256_cmpeq_epi8(chunk, q), _mm256_cmpeq_epi8(chunk, lb));
        let m2 = _mm256_or_si256(_mm256_cmpeq_epi8(chunk, rb), _mm256_cmpeq_epi8(chunk, ls));
        let m3 = _mm256_or_si256(_mm256_cmpeq_epi8(chunk, rs), _mm256_cmpeq_epi8(chunk, cn));
        let m4 = _mm256_cmpeq_epi8(chunk, ci);
        let any = _mm256_or_si256(_mm256_or_si256(m1, m2), _mm256_or_si256(m3, m4));
        let mask = _mm256_movemask_epi8(any) as u32;
        if mask != 0 {
            return i.wrapping_add(mask.trailing_zeros() as usize);
        }
        i = i.wrapping_add(32);
    }
    i
}

#[cfg(target_arch = "x86_64")]
#[target_feature(enable = "avx2")]
#[expect(
    clippy::cast_possible_wrap,
    clippy::cast_sign_loss,
    clippy::cast_ptr_alignment,
    reason = "ASCII byte splats, movemask bitmasks, and _mm256_loadu_si256 unaligned loads"
)]
unsafe fn find_quote_or_backslash_avx2(bytes: &[u8]) -> usize {
    use std::arch::x86_64::{
        __m256i, _mm256_cmpeq_epi8, _mm256_loadu_si256, _mm256_movemask_epi8, _mm256_or_si256,
        _mm256_set1_epi8,
    };
    let q = _mm256_set1_epi8(b'"' as i8);
    let bs = _mm256_set1_epi8(b'\\' as i8);
    let mut i = 0_usize;
    let ptr = bytes.as_ptr();
    let len = bytes.len();
    while i.wrapping_add(32) <= len {
        // SAFETY: `i + 32 <= len`, so the 32-byte unaligned load is in bounds.
        let chunk = unsafe { _mm256_loadu_si256(ptr.add(i).cast::<__m256i>()) };
        let any = _mm256_or_si256(_mm256_cmpeq_epi8(chunk, q), _mm256_cmpeq_epi8(chunk, bs));
        let mask = _mm256_movemask_epi8(any) as u32;
        if mask != 0 {
            return i.wrapping_add(mask.trailing_zeros() as usize);
        }
        i = i.wrapping_add(32);
    }
    i
}

#[expect(
    clippy::indexing_slicing,
    reason = "all slice offsets are bounded by bytes.len() via explicit loop checks"
)]
fn check_json_nesting(bytes: &[u8]) -> crate::error::Result<()> {
    let mut depth = 0_usize;
    let mut index = 0_usize;
    let len = bytes.len();
    #[cfg(target_arch = "x86_64")]
    let use_avx2 = len >= 64 && std::arch::is_x86_feature_detected!("avx2");

    while index < len {
        #[cfg(target_arch = "x86_64")]
        if use_avx2 && len.wrapping_sub(index) >= 32 {
            // SAFETY: AVX2 availability was checked at runtime above.
            let step = unsafe { find_json_structural_avx2(&bytes[index..]) };
            index = index.wrapping_add(step);
            if index >= len {
                break;
            }
        }
        match bytes[index] {
            b'"' => {
                index = index.wrapping_add(1);
                while index < len {
                    #[cfg(target_arch = "x86_64")]
                    if use_avx2 && len.wrapping_sub(index) >= 32 {
                        // SAFETY: AVX2 availability was checked at runtime above.
                        let step = unsafe { find_quote_or_backslash_avx2(&bytes[index..]) };
                        index = index.wrapping_add(step);
                        if index >= len {
                            return Ok(());
                        }
                    }
                    let b = bytes[index];
                    if b == b'\\' {
                        // Skip the escaped byte (if present).
                        index = index.wrapping_add(2);
                    } else if b == b'"' {
                        index = index.wrapping_add(1);
                        break;
                    } else {
                        index = index.wrapping_add(1);
                    }
                }
            },
            b'{' | b'[' => {
                depth = depth.wrapping_add(1);
                if depth > MAX_JSON_NESTING {
                    return Err(crate::io::IoError::geojson(format!(
                        "GeoJSON JSON nesting exceeds the structural limit of {MAX_JSON_NESTING}"
                    )));
                }
                index = index.wrapping_add(1);
            },
            b'}' | b']' => {
                depth = depth.saturating_sub(1);
                index = index.wrapping_add(1);
            },
            b'N' => {
                if is_non_finite_json_number(bytes, index) {
                    return Err(crate::io::IoError::geojson("JSON number must be finite"));
                }
                index = index.wrapping_add(1);
            },
            b'I' => {
                if is_non_finite_json_number(bytes, index)
                    || (index > 0
                        && bytes[index.wrapping_sub(1)] == b'-'
                        && is_non_finite_json_number(bytes, index.wrapping_sub(1)))
                {
                    return Err(crate::io::IoError::geojson("JSON number must be finite"));
                }
                index = index.wrapping_add(1);
            },
            _ => {
                index = index.wrapping_add(1);
            },
        }
    }
    Ok(())
}

pub(crate) fn deserialize_json<'de, T>(bytes: &'de [u8]) -> crate::error::Result<T>
where
    T: serde::Deserialize<'de>,
{
    check_json_nesting(bytes)?;
    let mut deserializer = serde_json::Deserializer::from_slice(bytes);
    deserializer.disable_recursion_limit();
    let value = T::deserialize(&mut deserializer).map_err(|error| geojson_json_error(&error))?;
    deserializer
        .end()
        .map_err(|error| geojson_json_error(&error))?;
    Ok(value)
}

fn geojson_json_error(error: &serde_json::Error) -> crate::error::Error {
    let detail = error.to_string();
    if detail.starts_with("number out of range at line ") {
        crate::io::IoError::geojson("JSON number is outside the supported range")
    } else {
        crate::io::IoError::geojson(detail)
    }
}

fn parse_json_text(text: &str) -> crate::error::Result<Value> {
    deserialize_json(text.as_bytes())
}

fn parse_json_bytes(bytes: &[u8]) -> crate::error::Result<Value> {
    deserialize_json(bytes)
}

pub(crate) fn parse_geojson_text(text: &str) -> crate::error::Result<Value> {
    parse_json_text(text)
}

pub(crate) fn parse_geojson_slice(bytes: &[u8]) -> crate::error::Result<Value> {
    parse_json_bytes(bytes)
}

pub(crate) fn parse_geojson_bytes_like(value: &Bound<'_, PyAny>) -> PyResult<Option<Value>> {
    crate::capture_bytes(value)?
        .bytes()
        .map(|bytes| parse_geojson_slice(bytes.as_slice()).map_err(PyErr::from))
        .transpose()
}

fn parse_geojson_input(
    value: &Bound<'_, PyAny>,
    parse_mapping: impl Fn(&Bound<'_, PyAny>) -> PyResult<Value>,
) -> PyResult<Value> {
    if let Ok(text) = value.cast::<PyString>() {
        return Ok(parse_json_text(text.to_cow()?.as_ref())?);
    }
    if let Some(parsed) = parse_geojson_bytes_like(value)? {
        return Ok(parsed);
    }
    if let Some(interface) = value.getattr_opt(pyo3::intern!(value.py(), "__geo_interface__"))? {
        return parse_mapping(&interface);
    }
    parse_mapping(value)
}

pub(crate) fn parse_geojson_geometry_mapping(value: &Bound<'_, PyAny>) -> PyResult<Value> {
    if let Some(dict) = mapping_as_dict(value)? {
        return py_to_json_value_mapping(&dict, JsonProjection::Geometry, 0)
            .map_err(JsonValueError::into_geojson_py_err);
    }
    let text = json_dumps(value.py())?
        .call1((value,))?
        .extract::<String>()?;
    Ok(parse_json_text(&text)?)
}

pub(crate) fn parse_geojson_geometry_value(value: &Bound<'_, PyAny>) -> PyResult<Value> {
    parse_geojson_input(value, parse_geojson_geometry_mapping)
}

pub(crate) fn json_dumps(py: Python<'_>) -> PyResult<&Bound<'_, PyAny>> {
    static JSON_DUMPS: PyOnceLock<Py<PyAny>> = PyOnceLock::new();
    JSON_DUMPS.import(py, "json", "dumps")
}

/// How a GeoJSON `Value` selects its geometry payload before parsing.
///
/// * [`GeometryLike`](GeoJsonDecodeContext::GeometryLike) — bare Geometry or
///   one top-level Feature; a null Feature geometry is an error.
/// * [`NullableRow`](GeoJsonDecodeContext::NullableRow) — bare Geometry or
///   Feature; a null Feature geometry yields ``None`` (missing row).
#[derive(Clone, Copy, Debug)]
pub(crate) enum GeoJsonDecodeContext {
    GeometryLike,
    NullableRow,
}

/// One context-aware Shape+Space coercer for foreign GeoJSON values.
///
/// Reconciles nested legacy ``crs`` declarations from the still-wrapped
/// value through [`GeoJsonCrs`](crate::io::GeoJsonCrs),
/// selects the shape payload per `context`, parses via `io::parse_geojson_at`,
/// and returns `(Shape, Space::new_planar(resolved_crs, epoch))`. This is the sole
/// Shape+Space owner for GeoJSON coerce paths — there is no second validation
/// loop or frame-attachment helper.
pub(crate) fn coerce_geojson_geometry_value(
    value: &Value,
    context: GeoJsonDecodeContext,
    policy: crate::io::LegacyGeoJsonCrsPolicy<'_>,
    epoch: Option<f64>,
) -> crate::error::Result<Option<(Shape, Space)>> {
    coerce_geojson_geometry_value_at(value, context, policy, epoch, "$")
}

pub(crate) fn coerce_geojson_geometry_value_at(
    value: &Value,
    context: GeoJsonDecodeContext,
    policy: crate::io::LegacyGeoJsonCrsPolicy<'_>,
    epoch: Option<f64>,
    base_path: &str,
) -> crate::error::Result<Option<(Shape, Space)>> {
    let mut declarations = crate::io::GeoJsonCrs::new(policy);
    declarations.reconcile_tree(value)?;
    let resolved = declarations.into_crs();
    let Some((geometry_value, path)) = select_geojson_geometry_value(value, context, base_path)?
    else {
        return Ok(None);
    };
    let shape = crate::io::parse_geojson_at(geometry_value, &path)?;
    let frame = Space::new_planar(resolved.map(crate::crs_arc), epoch)?;
    Ok(Some((shape, frame)))
}

fn select_geojson_geometry_value<'a>(
    value: &'a Value,
    context: GeoJsonDecodeContext,
    base_path: &str,
) -> crate::error::Result<Option<(&'a Value, String)>> {
    match context {
        GeoJsonDecodeContext::GeometryLike | GeoJsonDecodeContext::NullableRow => {
            let Some(object) = value.as_object() else {
                return Ok(Some((value, base_path.to_owned())));
            };
            if object.get("type").and_then(Value::as_str) != Some("Feature") {
                return Ok(Some((value, base_path.to_owned())));
            }
            // Top-level Feature: enforce §7.1 before unwrapping geometry.
            crate::io::reject_rfc7946_value_object(object)
                .map_err(|error| error.with_parse_path(base_path))?;
            crate::io::validate_geojson_feature_members(object)?;
            let geometry_path = format!("{base_path}.geometry");
            let geometry = object.get("geometry").ok_or_else(|| {
                crate::io::IoError::geojson("GeoJSON Feature requires geometry")
                    .with_parse_path(base_path)
            })?;
            if geometry.is_null() {
                return match context {
                    GeoJsonDecodeContext::NullableRow => Ok(None),
                    GeoJsonDecodeContext::GeometryLike => Err(crate::io::IoError::geojson(
                        "Feature has null geometry (an unlocated feature); use \
                         from_geojson to retain its properties and ID",
                    )
                    .with_parse_path(&geometry_path)),
                };
            }
            Ok(Some((geometry, geometry_path)))
        },
    }
}

/// True when `crs` is absent or a WGS84 lon/lat family identifier accepted by
/// GeoJSON, polyline, and related codecs (EPSG:4326/4979 and OGC:CRS84/h).
pub(crate) fn is_wgs84_family_crs(crs: Option<&str>) -> bool {
    matches!(
        crs,
        None | Some("EPSG:4326" | "EPSG:4979" | "OGC:CRS84" | "OGC:CRS84h")
    )
}

/// `GeoJSON` is WGS84 by specification (RFC 7946): refuse to serialize
/// coordinates declared in any other frame — raw projected output would be
/// read as longitude/latitude downstream. CRS-free input is treated as WGS84
/// coordinates and validated by the writer.
pub(crate) fn require_geojson_crs(crs: Option<&str>) -> PyResult<()> {
    if is_wgs84_family_crs(crs) {
        Ok(())
    } else {
        Err(CRSError::new_err(format!(
            "GeoJSON is WGS84 by specification (RFC 7946); got CRS {:?} — \
             convert with to_space(Space(crs='OGC:CRS84', model='planar')) first",
            crs.expect("non-family CRS is Some")
        )))
    }
}
