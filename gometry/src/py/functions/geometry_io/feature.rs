use pyo3::prelude::*;
use pyo3::types::{PyBool, PyBytes, PyDict, PyFloat, PyInt, PyList, PyString};

use crate::geometry::space::Space;
use crate::py::feature_views::{FeaturePropertyRows, property_snapshot};
use crate::py::support::{
    feature_type, geojson_feature_properties, write_geojson_feature_properties,
    write_json_id_string, write_json_integer,
};
use crate::{
    GeometryError, InvalidGeometryError, PyTypeError, Shape, exact_geometry, exact_geometry_array,
    geometry_type_err, mapping_as_dict, require_geojson_crs,
};

fn properties_value<'py>(
    py: Python<'py>,
    value: Option<&Bound<'py, PyAny>>,
    preserve_explicit_null: bool,
    row: usize,
) -> PyResult<Bound<'py, PyAny>> {
    let Some(value) = value else {
        return Ok(PyDict::new(py).into_any());
    };
    if !preserve_explicit_null && value.is_none() {
        return Ok(PyDict::new(py).into_any());
    }
    geojson_feature_properties(value, row, true)
}

fn validate_feature_id(value: &Bound<'_, PyAny>) -> PyResult<()> {
    let valid = !value.is_instance_of::<PyBool>()
        && (value.is_instance_of::<PyString>()
            || value.is_instance_of::<PyInt>()
            || value
                .cast::<PyFloat>()
                .is_ok_and(|number| number.value().is_finite()));
    if !valid {
        return Err(GeometryError::new_err(
            "feature id must be a string or finite number",
        ));
    }
    Ok(())
}

fn require_geojson_shape(shape: &Shape, space: &Space) -> PyResult<()> {
    require_geojson_crs(space.crs_str())?;
    crate::io::geojson_domain_for_shape(shape, space)?;
    if shape.has_m() {
        return Err(InvalidGeometryError::new_err(crate::io::GEOJSON_M_ERROR));
    }
    Ok(())
}

fn feature_dict<'py>(
    py: Python<'py>,
    geometry: Option<&Bound<'py, PyAny>>,
    properties: Option<&Bound<'py, PyAny>>,
    id: Option<&Bound<'py, PyAny>>,
    preserve_explicit_null: bool,
    row: usize,
) -> PyResult<Bound<'py, PyDict>> {
    let properties = properties_value(py, properties, preserve_explicit_null, row)?;
    let feature = PyDict::new(py);
    feature.set_item(pyo3::intern!(py, "type"), "Feature")?;
    if let Some(geometry) = geometry {
        feature.set_item(pyo3::intern!(py, "geometry"), geometry)?;
    } else {
        feature.set_item(pyo3::intern!(py, "geometry"), py.None())?;
    }
    feature.set_item(pyo3::intern!(py, "properties"), properties)?;
    if let Some(id) = id.filter(|value| !value.is_none()) {
        validate_feature_id(id)?;
        feature.set_item(pyo3::intern!(py, "id"), id)?;
    }
    Ok(feature)
}

fn geometry_from_json_text(py: Python<'_>, text: &str) -> PyResult<Py<PyAny>> {
    crate::boundary::json_text_to_py(py, text)
}

fn serialize_feature_shapes(
    py: Python<'_>,
    shapes: Vec<Option<(Shape, Space)>>,
) -> PyResult<Vec<Option<String>>> {
    py.detach(
        move || -> std::result::Result<_, (usize, crate::error::Error)> {
            let mut output = Vec::with_capacity(shapes.len());
            for (logical, shape) in shapes.into_iter().enumerate() {
                output.push(
                    shape
                        .map(|(shape, space)| {
                            crate::io::to_geojson_string_for_space(&shape, &space)
                        })
                        .transpose()
                        .map_err(|error| (logical, error))?,
                );
            }
            Ok(output)
        },
    )
    .map_err(crate::broadcast::rows_err)
}

fn serialize_array_feature_shapes(
    py: Python<'_>,
    array: &crate::PyGeometryArray,
    encode: fn(&Shape, crate::geometry::TopologyDomain) -> crate::error::Result<String>,
    row_offset: usize,
) -> PyResult<Vec<Option<String>>> {
    let domain = array.geojson_output_domain()?;
    py.detach(move || {
        let mut output = Vec::with_capacity(array.len());
        for row in array.row_operation().rows_with_missing(|| ()) {
            let text = match row {
                crate::array::ArrayRow::Missing { .. } => None,
                crate::array::ArrayRow::Present(row) => {
                    let logical = row.logical();
                    Some(
                        row.row()
                            .try_with_shape(|shape| encode(shape, domain))
                            .map_err(|error| (row_offset.wrapping_add(logical), error))?,
                    )
                },
            };
            output.push(text);
        }
        Ok::<_, (usize, crate::error::Error)>(output)
    })
    .map_err(crate::broadcast::rows_err)
}

fn side_rows<'py>(
    value: Option<&Bound<'py, PyAny>>,
    len: usize,
    name: &str,
    broadcast: Option<&Bound<'py, PyDict>>,
) -> PyResult<Vec<Option<Py<PyAny>>>> {
    let Some(value) = value.filter(|value| !value.is_none()) else {
        let mut rows = Vec::with_capacity(len);
        rows.resize_with(len, || None);
        return Ok(rows);
    };
    if let Some(broadcast) = broadcast {
        let mut rows = Vec::with_capacity(len);
        for _ in 0..len {
            rows.push(Some(broadcast.copy()?.into_any().unbind()));
        }
        return Ok(rows);
    }
    if value.is_instance_of::<PyString>()
        || value.is_instance_of::<pyo3::types::PyBytes>()
        || value.is_instance_of::<pyo3::types::PyByteArray>()
    {
        return Err(GeometryError::new_err(format!(
            "{name} must be an aligned iterable, not a scalar string or bytes"
        )));
    }
    crate::collect_py_iter_exact(
        value,
        len,
        |row| Ok(Some(row.unbind())),
        |got| {
            GeometryError::new_err(format!(
                "{name} length {} does not match values length {len}",
                if got > len {
                    format!(">{len}")
                } else {
                    got.to_string()
                }
            ))
        },
    )
}

enum FeatureGeometryRows {
    Array(crate::PyGeometryArray),
    Shapes(Vec<Option<(Shape, Space)>>),
}

/// Build a GeoJSON Feature mapping from a geometry and side data.
#[doc = crate::writer_ordinate_policy!()]
///
/// Parameters
/// ----------
/// geom : Geometry, optional
///     Geometry to encode. ``None`` emits a null GeoJSON geometry. A geometry
///     with a CRS must use WGS84 longitude/latitude coordinates. A CRS-free
///     geometry is explicitly assumed to already use those coordinates too.
/// properties : Mapping[str, Any], optional
///     Feature properties. The mapping is copied and all keys must be strings.
/// id : str or finite number, optional
///     Feature identifier.
///
/// Returns
/// -------
/// GeoJsonFeature
///     A new ``{"type": "Feature", ...}`` mapping.
///
/// Raises
/// ------
/// TypeError
///     If ``geom`` is not a Geometry or ``None``.
/// GeometryError
///     If properties are not a string-keyed mapping or the id is invalid.
/// InvalidGeometryError
///     If the geometry has an M ordinate or coordinates outside the WGS84
///     longitude/latitude domain. GeoJSON Feature mappings have no
///     representation for M; drop it with ``with_coordinates(m=None)`` (or ``force_2d()``).
/// CRSError
///     If a CRS-tagged geometry is not in the WGS84 lon/lat family.
///
/// Notes
/// -----
/// Coordinate epoch metadata is not represented in GeoJSON Feature mappings.
/// The geometry's coordinates and CRS are serialized according to the format;
/// the complete Space remains on the source value.
///
/// Examples
/// --------
/// >>> import gometry as gm
/// >>> feature = gm.Feature(gm.Point(1, 2), properties={"name": "A"}).__geo_interface__
/// >>> feature.get("properties")
/// {'name': 'A'}
#[expect(
    clippy::used_underscore_items,
    reason = "private helper backing Feature.__geo_interface__"
)]
#[pyfunction]
#[pyo3(signature = (geom, *, properties = None, id = None))]
pub(crate) fn _to_feature(
    py: Python<'_>,
    geom: Option<&Bound<'_, PyAny>>,
    properties: Option<&Bound<'_, PyAny>>,
    id: Option<&Bound<'_, PyAny>>,
) -> PyResult<Py<PyDict>> {
    let feature_values = match geom.filter(|value| !value.is_none()) {
        Some(value) if value.is_instance(feature_type(py)?)? => {
            if properties.is_some() || id.is_some() {
                return Err(PyTypeError::new_err(
                    "properties and id must be omitted when geom is a Feature",
                ));
            }
            Some((
                value.getattr("geometry")?,
                property_snapshot(&value.getattr("_properties")?)?,
                value.getattr("id")?,
            ))
        },
        _ => None,
    };
    let geom = feature_values.as_ref().map(|values| &values.0).or(geom);
    let properties = feature_values
        .as_ref()
        .map(|values| &values.1)
        .or(properties);
    let id = feature_values.as_ref().map(|values| &values.2).or(id);
    let geometry = match geom.filter(|value| !value.is_none()) {
        None => None,
        Some(value) => {
            Some(exact_geometry(value).ok_or_else(|| geometry_type_err("expected Geometry"))?)
        },
    };
    let geometry = if let Some(geometry) = geometry {
        require_geojson_shape(geometry.shape.shape(), &geometry.frame)?;
        let shape = geometry.shape.shape().clone();
        let space = geometry.frame.clone();
        Some(py.detach(move || crate::io::to_geojson_string_for_space(&shape, &space))?)
    } else {
        None
    };
    let geometry = geometry
        .as_deref()
        .map(|text| geometry_from_json_text(py, text))
        .transpose()?;
    let geometry = geometry.as_ref().map(|text| text.bind(py));
    Ok(feature_dict(py, geometry, properties, id, feature_values.is_some(), 0)?.unbind())
}

/// Build a GeoJSON FeatureCollection from geometries and aligned side data.
#[doc = crate::writer_ordinate_policy!()]
///
/// Parameters
/// ----------
/// values : Features, Geometry, None, GeometryArray, or iterable of Geometry or None
///     A `Features` record reuses its aligned geometries, properties, and ids.
///     Features already owns aligned properties and ids, so properties and ids
///     must be omitted; supplying them raises ``TypeError``.
///     Otherwise, one geometry or geometry rows to encode. CRS-tagged rows must
///     use WGS84 longitude/latitude coordinates; CRS-free rows are explicitly
///     assumed to already use those coordinates.
/// properties : Mapping or iterable of Mapping or None, optional
///     One mapping broadcasts to every geometry. An iterable supplies one
///     mapping or explicit ``None`` per row. Omit for independent empty mappings.
/// ids : iterable of str, finite number, or None, optional
///     One optional feature identifier per geometry.
///
/// Returns
/// -------
/// GeoJsonFeatureCollection
///     A new ``{"type": "FeatureCollection", "features": [...]}`` mapping.
///
/// Raises
/// ------
/// TypeError
///     If a geometry row is not a Geometry or ``None``, or if properties or ids
///     are supplied when values is a Features record.
/// GeometryError
///     If properties or ids are invalid or are not aligned with geometries.
/// InvalidGeometryError
///     If a geometry has an M ordinate or coordinates outside the WGS84
///     longitude/latitude domain. GeoJSON Feature mappings cannot represent M;
///     drop it with ``with_coordinates(m=None)`` (or ``force_2d()``).
/// CRSError
///     If a CRS-tagged geometry is not EPSG:4326 longitude/latitude.
///
/// Examples
/// --------
/// >>> import gometry as gm
/// >>> fc = gm.Features(gm.GeometryArray([gm.Point(1, 2)])).__geo_interface__
/// >>> fc["type"], len(fc["features"])
/// ('FeatureCollection', 1)
#[expect(
    clippy::used_underscore_items,
    reason = "private helper backing Features.__geo_interface__"
)]
#[pyfunction]
#[pyo3(signature = (values, *, properties = None, ids = None))]
pub(crate) fn _to_feature_collection(
    py: Python<'_>,
    values: &Bound<'_, PyAny>,
    properties: Option<&Bound<'_, PyAny>>,
    ids: Option<&Bound<'_, PyAny>>,
) -> PyResult<Py<PyDict>> {
    if values.is_instance(crate::features_type(py)?)? {
        if properties.is_some() || ids.is_some() {
            return Err(PyTypeError::new_err(
                "properties and ids must be omitted when values is a Features record",
            ));
        }
        // Normalize Features once and call the private impl — do not re-enter
        // the public pyfunction.
        let feature_geometries = values.getattr("geometries")?;
        let feature_properties = values.getattr("_properties")?;
        let feature_ids = values.getattr("ids")?;
        return to_feature_collection_impl(
            py,
            &feature_geometries,
            Some(&feature_properties),
            Some(&feature_ids),
        );
    }
    to_feature_collection_impl(py, values, properties, ids)
}

fn to_feature_collection_impl(
    py: Python<'_>,
    values: &Bound<'_, PyAny>,
    properties: Option<&Bound<'_, PyAny>>,
    ids: Option<&Bound<'_, PyAny>>,
) -> PyResult<Py<PyDict>> {
    // F1: copy a broadcast mapping ONCE via the keystone, then shallow-copy
    // that retained dict per feature (identity isolation). Never re-enumerate
    // a one-shot keys() stream (which would silently yield empty properties).
    let broadcast_properties: Option<Bound<'_, PyDict>> = match properties {
        Some(value) if !value.is_none() => mapping_as_dict(value)?,
        _ => None,
    };
    let (geometry_rows, row_count) = if let Some(array) = exact_geometry_array(values) {
        require_geojson_crs(array.crs_str())?;
        array.geojson_output_domain()?;
        if array.has_m() {
            return Err(InvalidGeometryError::new_err(crate::io::GEOJSON_M_ERROR));
        }
        (FeatureGeometryRows::Array(array.clone()), array.len())
    } else {
        let geometry_rows = if exact_geometry(values).is_some() || values.is_none() {
            vec![values.clone()]
        } else {
            crate::collect_py_iter(values, Ok)?
        };
        for geometry in &geometry_rows {
            if geometry.is_none() {
                continue;
            }
            let geometry =
                exact_geometry(geometry).ok_or_else(|| geometry_type_err("expected Geometry"))?;
            require_geojson_shape(geometry.shape.shape(), &geometry.frame)?;
        }
        let mut shapes = Vec::with_capacity(geometry_rows.len());
        for geometry in geometry_rows {
            let row = if geometry.is_none() {
                None
            } else {
                let geometry = exact_geometry(&geometry)
                    .expect("geometry rows were validated before detached serialization");
                Some((geometry.shape.shape().clone(), geometry.frame.clone()))
            };
            shapes.push(row);
        }
        let row_count = shapes.len();
        (FeatureGeometryRows::Shapes(shapes), row_count)
    };

    let snapshot = properties
        .and_then(|value| value.cast::<FeaturePropertyRows>().ok())
        .map(Bound::borrow);
    let mut supplied = if snapshot.is_none() {
        side_rows(
            properties,
            row_count,
            "properties",
            broadcast_properties.as_ref(),
        )?
    } else {
        Vec::new()
    }
    .into_iter();
    let ids = side_rows(ids, row_count, "ids", None)?;
    let geometry_texts = match geometry_rows {
        FeatureGeometryRows::Array(array) => {
            serialize_array_feature_shapes(py, &array, crate::io::to_geojson_string, 0)?
        },
        FeatureGeometryRows::Shapes(shapes) => serialize_feature_shapes(py, shapes)?,
    };
    let features = PyList::empty(py);
    debug_assert_eq!(geometry_texts.len(), row_count);
    debug_assert_eq!(ids.len(), row_count);
    for (row, (geometry_text, id)) in geometry_texts.into_iter().zip(ids).enumerate() {
        let geometry = geometry_text
            .as_deref()
            .map(|text| geometry_from_json_text(py, text))
            .transpose()?;
        let property = if let Some(snapshot) = &snapshot {
            Some(snapshot.row_snapshot(py, row)?)
        } else {
            supplied
                .next()
                .expect("admitted property rows align with geometries")
        };
        let feature = feature_dict(
            py,
            geometry.as_ref().map(|value| value.bind(py)),
            property.as_ref().map(|value| value.bind(py)),
            id.as_ref().map(|value| value.bind(py)),
            true,
            row,
        )?;
        features.append(feature)?;
    }
    let collection = PyDict::new(py);
    collection.set_item(pyo3::intern!(py, "type"), "FeatureCollection")?;
    collection.set_item(pyo3::intern!(py, "features"), features)?;
    Ok(collection.unbind())
}

const FEATURE_COLLECTION_PREFIX: &str = r#"{"type":"FeatureCollection","features":["#;
const FEATURE_COLLECTION_SUFFIX: &str = "]}";

fn append_feature(
    out: &mut String,
    geometry: Option<&str>,
    properties: &Bound<'_, PyAny>,
    id: Option<&Bound<'_, PyAny>>,
    row: usize,
) -> PyResult<()> {
    out.push_str(r#"{"type":"Feature","geometry":"#);
    out.push_str(geometry.unwrap_or("null"));
    out.push_str(r#","properties":"#);
    write_geojson_feature_properties(out, properties, row)?;
    if let Some(id) = id.filter(|value| !value.is_none()) {
        validate_feature_id(id)?;
        out.push_str(r#","id":"#);
        if let Ok(text) = id.cast::<PyString>() {
            write_json_id_string(out, text)?;
        } else if let Ok(integer) = id.cast::<PyInt>() {
            write_json_integer(out, integer)?;
        } else {
            crate::io::write_json_python_float(out, id.cast::<PyFloat>()?.value());
        }
    }
    out.push('}');
    Ok(())
}

#[pyfunction(name = "_feature_geojson")]
pub(crate) fn feature_geojson(value: &Bound<'_, PyAny>) -> PyResult<String> {
    let py = value.py();
    let geometry = value.getattr("geometry")?;
    let properties = property_snapshot(&value.getattr("_properties")?)?;
    let id = value.getattr("id")?;
    let geometry = if geometry.is_none() {
        None
    } else {
        let geometry =
            exact_geometry(&geometry).ok_or_else(|| geometry_type_err("expected Geometry"))?;
        let shape = geometry.shape.shape();
        require_geojson_shape(shape, &geometry.frame)?;
        let domain = crate::io::geojson_domain_for_shape(shape, &geometry.frame)?;
        Some(py.detach(|| crate::io::to_geojson_feature_geometry(shape, domain))?)
    };
    let mut out = String::new();
    append_feature(&mut out, geometry.as_deref(), &properties, Some(&id), 0)?;
    Ok(out)
}

#[pyfunction(name = "_feature_collection_geojson")]
pub(crate) fn feature_collection_geojson(value: &Bound<'_, PyAny>) -> PyResult<String> {
    write_feature_collection(value, None)
}

#[pyfunction(name = "_geojson_document_bytes")]
pub(crate) fn geojson_document_bytes<'py>(
    value: &Bound<'py, PyAny>,
) -> PyResult<Bound<'py, PyBytes>> {
    let py = value.py();
    let document = if let Some(geometry) = exact_geometry(value) {
        geometry.to_geojson_impl(py)?
    } else if value.is_instance(feature_type(py)?)? {
        feature_geojson(value)?
    } else {
        write_feature_collection(value, None)?
    };
    PyBytes::from_slices(py, [document.as_bytes()])
}

#[pyfunction(name = "_feature_collection_geojson_page")]
pub(crate) fn feature_collection_geojson_page<'py>(
    value: &Bound<'py, PyAny>,
    row_offset: usize,
) -> PyResult<Bound<'py, PyBytes>> {
    let page = write_feature_collection(value, Some(row_offset))?;
    PyBytes::from_slices(value.py(), [page.as_bytes()])
}

// A row offset selects stream framing; without one, write a complete document.
fn write_feature_collection(
    value: &Bound<'_, PyAny>,
    row_offset: Option<usize>,
) -> PyResult<String> {
    let py = value.py();
    let geometries = value.getattr("geometries")?;
    let properties = value
        .getattr("_properties")?
        .cast_into::<FeaturePropertyRows>()?;
    let ids = value.getattr("ids")?;
    let array = exact_geometry_array(&geometries)
        .ok_or_else(|| geometry_type_err("expected GeometryArray"))?;
    require_geojson_crs(array.crs_str())?;
    array.geojson_output_domain()?;
    if array.has_m() {
        return Err(InvalidGeometryError::new_err(crate::io::GEOJSON_M_ERROR));
    }
    let start = row_offset.unwrap_or(0);
    start
        .checked_add(array.len())
        .ok_or_else(|| crate::error::Error::from(crate::error::ResourceError::SizeOverflow))?;
    let ids = side_rows(Some(&ids), array.len(), "ids", None)?;
    let geometry_texts =
        serialize_array_feature_shapes(py, array, crate::io::to_geojson_feature_geometry, start)?;
    let mut out = String::with_capacity(
        array
            .len()
            .checked_mul(96)
            .filter(|bytes| isize::try_from(*bytes).is_ok())
            .unwrap_or_default(),
    );
    if row_offset.is_none() {
        out.push_str(FEATURE_COLLECTION_PREFIX);
    }
    let properties = properties.borrow();
    for (row, (geometry, id)) in geometry_texts.into_iter().zip(ids).enumerate() {
        crate::check_python_signals(py, row)?;
        if start != 0 || row != 0 {
            out.push(',');
        }
        let property = properties.row_snapshot(py, row)?;
        append_feature(
            &mut out,
            geometry.as_deref(),
            property.bind(py),
            id.as_ref().map(|id| id.bind(py)),
            start.wrapping_add(row),
        )?;
    }
    if row_offset.is_none() {
        out.push_str(FEATURE_COLLECTION_SUFFIX);
    }
    Ok(out)
}

#[pyfunction(name = "_feature_collection_geojson_frame")]
pub(crate) fn feature_collection_geojson_frame(
    py: Python<'_>,
) -> PyResult<(Bound<'_, PyBytes>, Bound<'_, PyBytes>)> {
    Ok((
        PyBytes::from_slices(py, [FEATURE_COLLECTION_PREFIX.as_bytes()])?,
        PyBytes::from_slices(py, [FEATURE_COLLECTION_SUFFIX.as_bytes()])?,
    ))
}
