//! Python boundary for local MVT layer admission and wire exchange.

use std::borrow::Cow;
use std::cell::RefCell;
use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use pyo3::IntoPyObjectExt as _;
use pyo3::exceptions::{PyKeyError, PyOverflowError, PyTypeError};
use pyo3::prelude::*;
use pyo3::types::{PyBool, PyBytes, PyDict, PyFloat, PyInt, PyString, PyTuple};

use super::{geometry, wire};
use crate::array::{ArrayRow, StreamingShapes};
use crate::error::ParseFormat;
use crate::py::errors::{CRSError, GeometryError, geometry_type_err_with, parse_error};
use crate::py::feature_views::FeaturePropertyRows;
use crate::py::numpy::reject_fixed_width_binary_array;
use crate::py::space::PySpace;
use crate::py::support::{OwnedBytes, exact_backed_bytes, features_type};
use crate::vector_tile::{feature_id, source_row_offset};
use crate::{PyGeometryArray, Space, copy_one_byte_buffer};

#[derive(Hash, PartialEq, Eq)]
enum Scalar<'a> {
    String(Cow<'a, str>),
    Signed(i64),
    Unsigned(u64),
    Float(u64),
    Boolean(bool),
}

impl<'a> Scalar<'a> {
    fn from_python(
        value: &'a Bound<'_, PyAny>,
        path: impl Fn() -> String,
    ) -> PyResult<Option<Self>> {
        if value.is_none() {
            return Ok(None);
        }
        if value.is_instance_of::<PyBool>() {
            return Ok(Some(Self::Boolean(value.extract()?)));
        }
        if value.is_instance_of::<PyInt>() {
            if let Ok(value) = value.extract::<i64>() {
                return Ok(Some(Self::Signed(value)));
            }
            return value
                .extract::<u64>()
                .map(Self::Unsigned)
                .map(Some)
                .map_err(|_| {
                    PyOverflowError::new_err(format!("{}: integer is outside MVT range", path()))
                });
        }
        if let Ok(value) = value.cast::<PyFloat>() {
            return Ok(Some(Self::Float(value.value().to_bits())));
        }
        if let Ok(value) = value.cast::<PyString>() {
            let value = value.to_str().map_err(|_| {
                GeometryError::new_err(format!("{}: string must be valid UTF-8", path()))
            })?;
            return Ok(Some(Self::String(Cow::Borrowed(value))));
        }
        Err(PyTypeError::new_err(format!(
            "{}: unsupported MVT property value",
            path()
        )))
    }

    fn into_owned(self) -> Scalar<'static> {
        match self {
            Self::String(value) => Scalar::String(Cow::Owned(value.into_owned())),
            Self::Signed(value) => Scalar::Signed(value),
            Self::Unsigned(value) => Scalar::Unsigned(value),
            Self::Float(value) => Scalar::Float(value),
            Self::Boolean(value) => Scalar::Boolean(value),
        }
    }

    fn wire(&self) -> wire::Value {
        let mut value = wire::Value {
            string: None,
            float: None,
            double: None,
            int: None,
            uint: None,
            sint: None,
            boolean: None,
        };
        match self {
            Self::String(item) => value.string = Some(item.to_string()),
            Self::Signed(item) => value.int = Some(*item),
            Self::Unsigned(item) => value.uint = Some(*item),
            Self::Float(item) => value.double = Some(f64::from_bits(*item)),
            Self::Boolean(item) => value.boolean = Some(*item),
        }
        value
    }
}

fn value_to_python(py: Python<'_>, value: &wire::DecodedValue) -> PyResult<Py<PyAny>> {
    match value {
        wire::DecodedValue::String(item) => item.into_py_any(py),
        wire::DecodedValue::Float(item) => item.into_py_any(py),
        wire::DecodedValue::Double(item) => item.into_py_any(py),
        wire::DecodedValue::Int(item) | wire::DecodedValue::Sint(item) => item.into_py_any(py),
        wire::DecodedValue::Uint(item) => item.into_py_any(py),
        wire::DecodedValue::Bool(item) => item.into_py_any(py),
    }
}

#[pyfunction(name = "_mvt_validate_inputs")]
#[pyo3(signature = (geometries, properties, ids, rows, row_offset=0))]
fn validate_inputs(
    py: Python<'_>,
    geometries: &Bound<'_, PyGeometryArray>,
    properties: &Bound<'_, FeaturePropertyRows>,
    ids: &Bound<'_, PyAny>,
    rows: usize,
    row_offset: usize,
) -> PyResult<()> {
    source_row_offset(row_offset, rows)?;
    let geometries = geometries.get();
    py.detach(|| {
        for row in geometries.row_operation().rows_with_missing(|| ()) {
            if let ArrayRow::Present(row) = row {
                let logical = row_offset.wrapping_add(row.logical());
                crate::check_detached_python_signals(logical)?;
                if row.row().try_with_shape(|shape| {
                    Ok::<_, crate::error::Error>(matches!(
                        shape,
                        crate::geometry::Shape::GeometryCollection(_)
                    ))
                })? {
                    return Err(geometry_type_err_with(
                        format!("feature {logical} is a GeometryCollection"),
                        "Point, MultiPoint, LineString, MultiLineString, Polygon, or MultiPolygon",
                        Some("GeometryCollection"),
                    ));
                }
            }
        }
        Ok::<_, PyErr>(())
    })?;
    let properties = properties.borrow();
    for row in 0..rows {
        crate::check_python_signals(py, row)?;
        let logical = row_offset.wrapping_add(row);
        feature_id(&ids.get_item(row)?, logical)?;
        properties.visit_values(py, row, |key, value| {
            let key = key.cast::<PyString>()?.to_str().map_err(|_| {
                GeometryError::new_err(format!("row {logical}: property key must be valid UTF-8"))
            })?;
            Scalar::from_python(value, || format!("row {logical}, field {key:?}"))?;
            Ok(())
        })?;
    }
    Ok(())
}

#[pyfunction(name = "_mvt_prepare_grid")]
#[pyo3(signature = (sources, bounds, tile, extent, buffer, clip, raise_on_collapse, tolerance, douglas_peucker, row_offset=0, target=None, *, commands=false))]
#[expect(
    clippy::too_many_arguments,
    clippy::fn_params_excessive_bools,
    reason = "this private Python bridge transfers the preparation policy's independently typed fields"
)]
fn prepare_grid(
    py: Python<'_>,
    sources: &Bound<'_, PyAny>,
    bounds: Option<(f64, f64, f64, f64)>,
    tile: Option<(u32, u32, u32)>,
    extent: u32,
    buffer: &Bound<'_, PyBytes>,
    clip: bool,
    raise_on_collapse: bool,
    tolerance: f64,
    douglas_peucker: bool,
    row_offset: usize,
    target: Option<&PySpace>,
    commands: bool,
) -> PyResult<Py<PyAny>> {
    let command_rows = RefCell::new(Vec::new());
    let output = crate::vector_tile::prepare_xy_grid(
        py,
        sources,
        bounds,
        tile,
        extent,
        buffer,
        clip,
        raise_on_collapse,
        tolerance,
        douglas_peucker,
        row_offset,
        target,
        |logical, shape| {
            let Some(encoded) = geometry::encode_shape(shape)
                .map_err(|error| map_encode_shape_error(logical, &error))?
            else {
                return Ok(false);
            };
            if commands {
                let feature = command_feature(logical, &encoded)?;
                command_rows
                    .borrow_mut()
                    .push((logical.wrapping_sub(row_offset), feature));
                // The command sink owns this row; do not build a geometry array too.
                Ok(false)
            } else {
                wire::validate_geometry(&encoded).map_err(|error| {
                    GeometryError::new_err(format!("feature {logical}: {error}"))
                })?;
                Ok(true)
            }
        },
    )?;
    if commands {
        Ok(Py::new(py, MVTCommandRows(Some(command_rows.into_inner())))?.into_any())
    } else {
        output.into_py_any(py)
    }
}

/// One batch of commands and its source selectors, consumed by the layer encoder.
#[pyclass(name = "_MVTCommandRows", module = "gometry._lib", immutable_type)]
struct MVTCommandRows(Option<Vec<(usize, wire::Feature)>>);

fn command_feature(logical: usize, encoded: &wire::Geometry) -> PyResult<wire::Feature> {
    let (kind, geometry) = wire::encode_geometry(encoded)
        .map_err(|error| GeometryError::new_err(format!("feature {logical}: {error}")))?;
    Ok(wire::Feature {
        id: None,
        tags: Vec::new(),
        kind: Some(kind),
        geometry,
    })
}

fn map_encode_shape_error(logical: usize, error: &str) -> PyErr {
    if error == "MVT does not encode GeometryCollection" {
        geometry_type_err_with(
            format!("feature {logical}: {error}"),
            "Point, MultiPoint, LineString, MultiLineString, Polygon, or MultiPolygon",
            Some("GeometryCollection"),
        )
    } else {
        GeometryError::new_err(format!("feature {logical}: {error}"))
    }
}

fn encode_geometry_rows(
    geometries: &PyGeometryArray,
) -> PyResult<(Vec<wire::Feature>, Vec<usize>)> {
    let mut features = Vec::new();
    let mut logical_rows = Vec::new();
    for row in geometries.row_operation().rows_with_missing(|| ()) {
        let ArrayRow::Present(row) = row else {
            continue;
        };
        let logical = row.logical();
        crate::check_detached_python_signals(logical)?;
        let geometry = row
            .row()
            .try_with_shape(|shape| Ok::<_, crate::error::Error>(geometry::encode_shape(shape)))?
            .map_err(|error| map_encode_shape_error(logical, &error))?;
        let Some(geometry) = geometry else {
            continue;
        };
        features.push(command_feature(logical, &geometry)?);
        logical_rows.push(logical);
    }
    Ok((features, logical_rows))
}

fn encode_layer(
    py: Python<'_>,
    name: &str,
    geometries: &PyGeometryArray,
    properties: &Bound<'_, FeaturePropertyRows>,
    ids: &Bound<'_, PyAny>,
    extent: u32,
) -> PyResult<wire::Layer> {
    if extent == 0 {
        return Err(GeometryError::new_err("MVT extent must be positive"));
    }
    if geometries.crs_str().is_some() || geometries.epoch().is_some() {
        return Err(CRSError::new_err(
            "local MVT geometry must not have a CRS or epoch",
        ));
    }
    let (mut features, logical_rows) = py.detach(|| encode_geometry_rows(geometries))?;
    let mut encoder = LayerEncoder::new(name, extent);
    let mut prepared = logical_rows.into_iter().zip(features.iter_mut()).peekable();
    let properties = properties.borrow();
    for logical in 0..geometries.len() {
        crate::check_python_signals(py, logical)?;
        let feature = if prepared.peek().is_some_and(|(row, _)| *row == logical) {
            prepared.next().map(|(_, feature)| feature)
        } else {
            None
        };
        encoder.properties(py, logical, &properties, ids, feature)?;
    }
    encoder.layer.features = features;
    Ok(encoder.layer)
}

struct LayerEncoder<'a> {
    name: &'a str,
    layer: wire::Layer,
    keys: HashMap<String, u32>,
    values: HashMap<Scalar<'static>, u32>,
}

impl<'a> LayerEncoder<'a> {
    fn new(name: &'a str, extent: u32) -> Self {
        Self {
            name,
            layer: wire::Layer {
                name: None,
                features: Vec::new(),
                keys: Vec::new(),
                values: Vec::new(),
                extent: Some(extent),
                version: Some(2),
            },
            keys: HashMap::new(),
            values: HashMap::new(),
        }
    }

    fn properties(
        &mut self,
        py: Python<'_>,
        logical: usize,
        properties: &FeaturePropertyRows,
        ids: &Bound<'_, PyAny>,
        mut feature: Option<&mut wire::Feature>,
    ) -> PyResult<()> {
        let id = feature_id(&ids.get_item(logical)?, logical)?;
        if let Some(feature) = &mut feature {
            feature.id = id;
        }
        let name = self.name;
        properties.visit_values(py, logical, |key, value| {
            let field = key.cast::<PyString>()?.to_str().map_err(|_| {
                GeometryError::new_err(format!(
                    "layer {name:?}, row {logical}: property key must be valid UTF-8"
                ))
            })?;
            let Some(value) = Scalar::from_python(value, || {
                format!("layer {name:?}, row {logical}, field {field:?}")
            })?
            else {
                return Ok(());
            };
            let Some(feature) = &mut feature else {
                return Ok(());
            };
            let key = if let Some(index) = self.keys.get(field) {
                *index
            } else {
                let index = u32::try_from(self.layer.keys.len())
                    .map_err(|_| PyOverflowError::new_err("MVT key dictionary is too large"))?;
                self.layer.keys.push(field.to_owned());
                self.keys.insert(field.to_owned(), index);
                index
            };
            let value = if let Some(index) = self.values.get(&value) {
                *index
            } else {
                let index = u32::try_from(self.layer.values.len())
                    .map_err(|_| PyOverflowError::new_err("MVT value dictionary is too large"))?;
                self.layer.values.push(value.wire());
                self.values.insert(value.into_owned(), index);
                index
            };
            feature.tags.extend([key, value]);
            Ok(())
        })
    }

    fn append_batch(&mut self, py: Python<'_>, batch: &Bound<'_, PyAny>) -> PyResult<()> {
        let (commands, properties, ids): (
            Bound<'_, MVTCommandRows>,
            Bound<'_, FeaturePropertyRows>,
            Bound<'_, PyAny>,
        ) = batch.extract()?;
        let commands = commands
            .try_borrow_mut()?
            .0
            .take()
            .ok_or_else(|| PyTypeError::new_err("MVT commands already consumed"))?;
        let properties = properties.borrow();
        self.layer.features.reserve(commands.len());
        for (index, (logical, mut feature)) in commands.into_iter().enumerate() {
            crate::check_python_signals(py, index)?;
            self.properties(py, logical, &properties, &ids, Some(&mut feature))?;
            self.layer.features.push(feature);
        }
        Ok(())
    }
}

#[pyfunction(name = "_mvt_encode_layer")]
fn encode_layer_py(
    py: Python<'_>,
    name: &str,
    geometries: &Bound<'_, PyGeometryArray>,
    properties: &Bound<'_, FeaturePropertyRows>,
    ids: &Bound<'_, PyAny>,
    extent: u32,
) -> PyResult<Py<PyBytes>> {
    let layer = encode_layer(py, name, geometries.get(), properties, ids, extent)?;
    encode_named_layer(py, name, &layer)
}

#[pyfunction(name = "_mvt_encode_layers")]
#[pyo3(signature = (layers, *, skip_empty=false))]
fn encode_layers_py(
    py: Python<'_>,
    layers: &Bound<'_, PyAny>,
    skip_empty: bool,
) -> PyResult<Py<PyBytes>> {
    let iter = layers.try_iter()?;
    let mut encoded = Vec::with_capacity(crate::optional_len(layers)?.unwrap_or_default());
    for item in iter {
        let item = item?;
        let entry = item.cast::<pyo3::types::PyTuple>()?;
        match entry.len() {
            2 => {
                let name: String = entry.get_item(0)?.extract()?;
                let payload_obj = entry.get_item(1)?;
                let payload = payload_obj.cast::<MVTLayerPayload>()?.get();
                encoded.push((name, Arc::clone(&payload.0)));
            },
            3 => {
                let name: String = entry.get_item(0)?.extract()?;
                let extent: u32 = entry.get_item(1)?.extract()?;
                if extent == 0 {
                    return Err(GeometryError::new_err("MVT extent must be positive"));
                }
                let mut encoder = LayerEncoder::new(&name, extent);
                for batch in entry.get_item(2)?.try_iter()? {
                    encoder.append_batch(py, &batch?)?;
                }
                let layer = encoder.layer;
                encoded.push((name, Arc::new(layer)));
            },
            5 => {
                let name: String = entry.get_item(0)?.extract()?;
                let geometries = entry.get_item(1)?.cast::<PyGeometryArray>()?.clone();
                let properties = entry.get_item(2)?.cast::<FeaturePropertyRows>()?.clone();
                let ids = entry.get_item(3)?;
                let extent: u32 = entry.get_item(4)?.extract()?;
                let layer = encode_layer(py, &name, geometries.get(), &properties, &ids, extent)?;
                encoded.push((name, Arc::new(layer)));
            },
            _ => {
                return Err(PyTypeError::new_err(
                    "each MVT layer spec must be (name, payload), (name, extent, batches), or (name, geometries, properties, ids, extent)",
                ));
            },
        }
    }
    if skip_empty && encoded.iter().all(|(_, layer)| layer.features.is_empty()) {
        return Ok(PyBytes::new(py, b"").unbind());
    }
    let mut total_len = 0_usize;
    for (name, layer) in &encoded {
        let len = layer.named(name).encoded_len();
        total_len = total_len
            .checked_add(len)
            .ok_or_else(|| PyOverflowError::new_err("MVT tile length overflows"))?;
    }
    PyBytes::new_with(py, total_len, |buffer| {
        py.detach(|| {
            let mut rest = &mut buffer[..];
            for (name, layer) in &encoded {
                let tile = layer.named(name);
                let len = tile.encoded_len();
                let (head, tail) = rest.split_at_mut(len);
                let mut dst = head;
                tile.encode(&mut dst);
                rest = tail;
            }
        });
        py.check_signals()
    })
    .map(Bound::unbind)
}

fn encode_named_layer(py: Python<'_>, name: &str, layer: &wire::Layer) -> PyResult<Py<PyBytes>> {
    let tile = layer.named(name);
    PyBytes::new_with(py, tile.encoded_len(), |mut buffer| {
        py.detach(|| tile.encode(&mut buffer));
        py.check_signals()
    })
    .map(Bound::unbind)
}

/// Name-independent validated output of an immutable local feature snapshot.
#[pyclass(
    frozen,
    immutable_type,
    name = "_MVTLayerPayload",
    module = "gometry._lib"
)]
struct MVTLayerPayload(Arc<wire::Layer>);

#[pymethods]
impl MVTLayerPayload {
    fn encode(&self, py: Python<'_>, name: &str) -> PyResult<Py<PyBytes>> {
        encode_named_layer(py, name, &self.0)
    }
}

#[pyfunction(name = "_mvt_layer_payload")]
fn layer_payload_py(
    py: Python<'_>,
    geometries: &Bound<'_, PyGeometryArray>,
    properties: &Bound<'_, FeaturePropertyRows>,
    ids: &Bound<'_, PyAny>,
    extent: u32,
) -> PyResult<MVTLayerPayload> {
    encode_layer(py, "", geometries.get(), properties, ids, extent)
        .map(|layer| MVTLayerPayload(Arc::new(layer)))
}

#[pyfunction(name = "_mvt_decode_local")]
#[pyo3(signature = (data, layers = None, properties = None))]
#[expect(
    clippy::needless_pass_by_value,
    reason = "PyO3 extracts optional Python name sequences into owned vectors"
)]
fn decode_local(
    py: Python<'_>,
    data: &Bound<'_, PyAny>,
    layers: Option<Vec<String>>,
    properties: Option<Vec<String>>,
) -> PyResult<Py<PyDict>> {
    let bytes = if let Some(bytes) = exact_backed_bytes(data) {
        OwnedBytes::Backed(bytes)
    } else {
        reject_fixed_width_binary_array(
            data,
            "pass the original uncompressed MVT bytes as one byte buffer",
        )?;
        OwnedBytes::Copied(copy_one_byte_buffer(data)?)
    };
    let bytes = bytes.as_slice();
    let requested = layers
        .as_ref()
        .map(|names| names.iter().cloned().collect::<HashSet<_>>());
    let selected = py
        .detach(|| wire::select_layers(bytes, requested.as_ref()))
        .map_err(|error| parse_error(error, ParseFormat::Mvt))?;
    if let Some(requested) = &layers {
        for name in requested {
            if !selected.iter().any(|(selected, _)| selected == name) {
                return Err(PyKeyError::new_err(name.clone()));
            }
        }
    }
    let properties = properties
        .as_ref()
        .map(|values| values.iter().map(String::as_str).collect::<Vec<_>>());
    let output = PyDict::new(py);
    for (name, body) in selected {
        let layer = py
            .detach(|| wire::decode_layer(body, properties.as_deref()))
            .map_err(|error| parse_error(format!("layer {name:?}: {error}"), ParseFormat::Mvt))?;
        let name = layer.name.clone();
        let geometries = py.detach(|| {
            let mut shapes = StreamingShapes::with_capacity(0, layer.features.len());
            for (row, feature) in layer.features.iter().enumerate() {
                crate::check_detached_python_signals(row)?;
                let shape = geometry::decode_shape(&feature.geometry).map_err(|error| {
                    parse_error(
                        format!("layer {name:?}, row {row}: {error}"),
                        ParseFormat::Mvt,
                    )
                })?;
                shapes.try_push(shape)?;
            }
            shapes.finish(Space::default()).map_err(PyErr::from)
        })?;
        let mut ids = Vec::with_capacity(layer.features.len());
        let mut offsets = Vec::with_capacity(layer.features.len().saturating_add(1));
        let mut pairs = Vec::new();
        let mut key_indices = vec![None; layer.keys.len()];
        let mut value_indices = vec![None; layer.values.len()];
        let mut selected_keys = Vec::new();
        let mut selected_values = Vec::new();
        offsets.push(0);
        for (row, feature) in layer.features.into_iter().enumerate() {
            crate::check_python_signals(py, row)?;
            ids.push(feature.id);
            for (key, value) in feature.tags {
                let key_slot = key_indices.get_mut(key).expect("wire key index admitted");
                let key = if let Some(index) = *key_slot {
                    index
                } else {
                    let index = selected_keys.len();
                    selected_keys.push(
                        layer
                            .keys
                            .get(key)
                            .expect("wire key index admitted")
                            .into_py_any(py)?,
                    );
                    *key_slot = Some(index);
                    index
                };
                let value_slot = value_indices
                    .get_mut(value)
                    .expect("wire value index admitted");
                let value = if let Some(index) = *value_slot {
                    index
                } else {
                    let index = selected_values.len();
                    let value = layer
                        .values
                        .get(value)
                        .and_then(Option::as_ref)
                        .expect("selected wire value decoded");
                    selected_values.push(value_to_python(py, value)?);
                    *value_slot = Some(index);
                    index
                };
                pairs.push((key, value));
            }
            offsets.push(pairs.len());
        }
        let keys = PyTuple::new(py, selected_keys)?.unbind();
        let values = PyTuple::new(py, selected_values)?.unbind();
        let properties = Py::new(
            py,
            FeaturePropertyRows::from_tags(keys, values, offsets, pairs),
        )?;
        let role = ids.iter().any(Option::is_some).then_some("id");
        let ids = PyTuple::new(py, ids)?;
        let geometries = geometries.into_pyobject(py)?;
        let features = features_type(py)?
            .getattr("_from_property_rows")?
            .call1((geometries, properties, ids, role))?;
        output.set_item(name, (features, layer.extent))?;
    }
    Ok(output.unbind())
}

pub(crate) fn register(module: &Bound<'_, PyModule>) -> PyResult<()> {
    module.add_class::<MVTLayerPayload>()?;
    module.add_class::<MVTCommandRows>()?;
    pyo3_extra::add_functions!(
        module;
        encode_layer_py,
        encode_layers_py,
        layer_payload_py,
        decode_local,
        validate_inputs,
        prepare_grid,
    );
    Ok(())
}
