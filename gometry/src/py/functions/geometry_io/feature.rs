use pyo3::prelude::*;
use pyo3::types::{PyBool, PyBytes, PyDict, PyFloat, PyInt, PyList, PyString};

use crate::geometry::space::Space;
use crate::py::feature_views::{FeaturePropertyRows, property_snapshot};
use crate::py::support::{
    feature_type, geojson_feature_properties, write_geojson_feature_properties,
    write_json_id_string, write_json_integer,
};
use crate::{
    GeometryError, InvalidGeometryError, Shape, exact_geometry, exact_geometry_array,
    geometry_type_err, require_geojson_crs,
};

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

fn require_geojson_shape(
    shape: &Shape,
    space: &Space,
) -> PyResult<crate::geometry::TopologyDomain> {
    require_geojson_crs(space.crs_str())?;
    let domain = crate::io::geojson_domain_for_shape(shape, space)?;
    if shape.has_m() {
        return Err(InvalidGeometryError::new_err(crate::io::GEOJSON_M_ERROR));
    }
    Ok(domain)
}

fn feature_dict<'py>(
    py: Python<'py>,
    geometry: Option<Bound<'py, PyDict>>,
    properties: &Bound<'py, PyAny>,
    id: &Bound<'py, PyAny>,
    row: usize,
) -> PyResult<Bound<'py, PyDict>> {
    let properties = geojson_feature_properties(properties, row, true)?;
    let feature = PyDict::new(py);
    feature.set_item(pyo3::intern!(py, "type"), "Feature")?;
    feature.set_item(pyo3::intern!(py, "geometry"), geometry)?;
    feature.set_item(pyo3::intern!(py, "properties"), properties)?;
    if !id.is_none() {
        validate_feature_id(id)?;
        feature.set_item(pyo3::intern!(py, "id"), id)?;
    }
    Ok(feature)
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

fn feature_ids<'py>(value: &Bound<'py, PyAny>, len: usize) -> PyResult<Vec<Bound<'py, PyAny>>> {
    if value.is_instance_of::<PyString>()
        || value.is_instance_of::<pyo3::types::PyBytes>()
        || value.is_instance_of::<pyo3::types::PyByteArray>()
    {
        return Err(GeometryError::new_err(
            "ids must be an aligned iterable, not a scalar string or bytes",
        ));
    }
    crate::collect_py_iter_exact(value, len, Ok, |got| {
        GeometryError::new_err(format!(
            "ids length {} does not match values length {len}",
            if got > len {
                format!(">{len}")
            } else {
                got.to_string()
            }
        ))
    })
}

#[expect(
    clippy::used_underscore_items,
    reason = "private helper backing Feature.__geo_interface__"
)]
#[pyfunction]
pub(crate) fn _to_feature<'py>(value: &Bound<'py, PyAny>) -> PyResult<Bound<'py, PyDict>> {
    let py = value.py();
    let geometry = value.getattr("geometry")?;
    let properties = property_snapshot(&value.getattr("_properties")?)?;
    let id = value.getattr("id")?;
    let geometry = if geometry.is_none() {
        None
    } else {
        let geometry =
            exact_geometry(&geometry).ok_or_else(|| geometry_type_err("expected Geometry"))?;
        Some(geometry.geo_interface(py)?)
    };
    feature_dict(py, geometry, &properties, &id, 0)
}

#[expect(
    clippy::used_underscore_items,
    reason = "private helper backing Features.__geo_interface__"
)]
#[pyfunction]
pub(crate) fn _to_feature_collection<'py>(
    value: &Bound<'py, PyAny>,
) -> PyResult<Bound<'py, PyDict>> {
    let py = value.py();
    let geometries = value.getattr("geometries")?;
    let properties = value
        .getattr("_properties")?
        .cast_into::<FeaturePropertyRows>()?;
    let ids = value.getattr("ids")?;
    let array = exact_geometry_array(&geometries)
        .ok_or_else(|| geometry_type_err("expected GeometryArray"))?;
    let rows = array.geo_interface_rows(py)?;
    let ids = feature_ids(&ids, array.len())?;
    // As on the wire, report unrepresentable geometries before property errors.
    let geometries = rows.collect::<PyResult<Vec<_>>>()?;
    let features = PyList::empty(py);
    let properties = properties.borrow();
    for (row, (geometry, id)) in geometries.into_iter().zip(ids).enumerate() {
        crate::check_python_signals(py, row)?;
        let property = properties.row_snapshot(py, row)?;
        features.append(feature_dict(py, geometry, property.bind(py), &id, row)?)?;
    }
    let collection = PyDict::new(py);
    collection.set_item(pyo3::intern!(py, "type"), "FeatureCollection")?;
    collection.set_item(pyo3::intern!(py, "features"), features)?;
    Ok(collection)
}

const FEATURE_COLLECTION_PREFIX: &str = r#"{"type":"FeatureCollection","features":["#;
const FEATURE_COLLECTION_SUFFIX: &str = "]}";

fn append_feature(
    out: &mut String,
    geometry: Option<&str>,
    properties: &Bound<'_, PyAny>,
    id: &Bound<'_, PyAny>,
    row: usize,
) -> PyResult<()> {
    out.push_str(r#"{"type":"Feature","geometry":"#);
    out.push_str(geometry.unwrap_or("null"));
    out.push_str(r#","properties":"#);
    write_geojson_feature_properties(out, properties, row)?;
    if !id.is_none() {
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
        let domain = require_geojson_shape(shape, &geometry.frame)?;
        Some(py.detach(|| crate::io::to_geojson_feature_geometry(shape, domain))?)
    };
    let mut out = String::new();
    append_feature(&mut out, geometry.as_deref(), &properties, &id, 0)?;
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
    let ids = feature_ids(&ids, array.len())?;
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
            &id,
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
