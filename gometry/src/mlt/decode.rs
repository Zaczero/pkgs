//! Decode layer-local coordinate and attribute columns. No geometry conversion occurs here:
//! an outline, tessellated polygon and mesh have different observable topology.
use std::collections::HashSet;

use mlt_core::{
    Decoder, Layer, MValueScope, MValues, MltError, NestedValue, ParsedLayer01, ParsedLayer02,
    ParsedProperty, Parser, PresentValues, PropValue,
};
use numpy::{Element, IntoPyArray as _, PyArray1};
use pyo3::IntoPyObjectExt as _;
use pyo3::prelude::*;
use pyo3::types::{PyDict, PyList, PyTuple};

use crate::error::ParseFormat;
use crate::py::errors::{RepresentabilityError, parse_error};
use crate::py::numpy::reject_fixed_width_binary_array;
use crate::py::support::{OwnedBytes, exact_backed_bytes};

pub(super) fn invalid(error: &MltError) -> PyErr {
    parse_error(error.to_string(), ParseFormat::Mlt)
}
fn array<'py, T: Element + Copy>(
    py: Python<'py>,
    values: &[T],
) -> PyResult<Bound<'py, PyArray1<T>>> {
    values.to_vec().try_into_pyarray_readonly(py)
}

/// The codec retains a compact values array. A missing mask is unnecessary for a dense column.
fn nullable<'py, T: Element + Copy>(
    py: Python<'py>,
    col: &PresentValues<'_, T>,
) -> PyResult<Bound<'py, PyTuple>> {
    let data = array(py, col.dense_values())?.into_any();
    let mask = if col.dense_values().len() == col.feature_count() {
        py.None()
    } else {
        col.iter_optional()
            .map(|v| v.is_some())
            .collect::<Vec<_>>()
            .try_into_pyarray_readonly(py)?
            .into_any()
            .unbind()
    };
    PyTuple::new(py, [data.unbind(), mask])
}

fn scalar(py: Python<'_>, value: PropValue) -> PyResult<Py<PyAny>> {
    match value {
        PropValue::Bool(x) => x.into_py_any(py),
        PropValue::I8(x) => x.into_py_any(py),
        PropValue::U8(x) => x.into_py_any(py),
        PropValue::I32(x) => x.into_py_any(py),
        PropValue::U32(x) => x.into_py_any(py),
        PropValue::I64(x) => x.into_py_any(py),
        PropValue::U64(x) => x.into_py_any(py),
        PropValue::F32(x) => x.into_py_any(py),
        PropValue::F64(x) => x.into_py_any(py),
        PropValue::Str(x) => x.as_deref().into_py_any(py),
    }
}
fn nested(py: Python<'_>, value: NestedValue) -> PyResult<Py<PyAny>> {
    match value {
        NestedValue::Leaf(x) => scalar(py, x),
        NestedValue::List(None) | NestedValue::Map(None) => Ok(py.None()),
        NestedValue::List(Some(items)) => {
            let out = PyList::empty(py);
            for item in items {
                out.append(nested(py, item)?)?;
            }
            Ok(out.into_any().unbind())
        },
        NestedValue::Map(Some(items)) => {
            let out = PyDict::new(py);
            for (key, item) in items {
                out.set_item(key.as_str(), nested(py, item)?)?;
            }
            Ok(out.into_any().unbind())
        },
    }
}
fn publish<'py>(
    py: Python<'py>,
    base: &ParsedLayer01<'_>,
    extra: Option<&ParsedLayer02<'_>>,
    decoder: &mut Decoder,
    features: bool,
) -> PyResult<Bound<'py, PyDict>> {
    let count = base.feature_count();
    let g = base.geometry_values();
    if features && extra.is_some_and(|e| !e.m_values().is_empty()) {
        return Err(RepresentabilityError::new_err(
            "Features cannot retain named vertex or triangle measures",
        ));
    }
    let (geometry_or_topology, ids) = if features {
        (
            super::topology::materialize_xy(py, g)?
                .into_pyobject(py)?
                .into_any(),
            base.id()
                .map(|ids| PyTuple::new(py, ids.iter_optional()))
                .transpose()?
                .into_pyobject(py)?
                .into_any(),
        )
    } else {
        (
            Py::new(py, super::topology::Topology(g.clone()))?.into_bound(py).into_any(),
            base.id().map(|ids| nullable(py, ids)).transpose()?.into_pyobject(py)?.into_any(),
        )
    };
    let props = PyDict::new(py);
    let mut names = base.iterate_prop_names();
    // Python string objects own their characters; account for expanded string data.
    base.charge_string_copies(decoder)
        .map_err(|e| invalid(&e))?;
    for col in base.properties() {
        macro_rules! put {
            ($v:expr) => {{
                let key = names
                    .next()
                    .expect("name iterator follows parsed columns")
                    .to_string();
                props.set_item(key, $v)?;
            }};
        }
        // A Features consumer needs aligned immutable scalar columns, not a render
        // buffer, validity bitmap, NumPy masked array and a second set of boxed values.
        macro_rules! numeric {
            ($x:expr) => {{
                if features {
                    put!(PyTuple::new(py, $x.iter_optional())?)
                } else {
                    put!(nullable(py, $x)?)
                }
            }};
        }
        match col {
            ParsedProperty::Bool(x) => numeric!(x),
            ParsedProperty::I8(x) => numeric!(x),
            ParsedProperty::U8(x) => numeric!(x),
            ParsedProperty::I32(x) => numeric!(x),
            ParsedProperty::U32(x) => numeric!(x),
            ParsedProperty::I64(x) => numeric!(x),
            ParsedProperty::U64(x) => numeric!(x),
            ParsedProperty::F32(x) => numeric!(x),
            ParsedProperty::F64(x) => numeric!(x),
            ParsedProperty::Str(s) => put!(PyTuple::new(py, (0..count).map(|i| s.get(i as u32)))?),
            ParsedProperty::SharedDict(d) => {
                for child in d.items() {
                    put!(PyTuple::new(py, (0..count).map(|i| child.get(d, i)))?);
                }
            },
            _ => {
                return Err(parse_error(
                    "unsupported MLT property encoding",
                    ParseFormat::Mlt,
                ));
            },
        }
    }
    let objects = PyDict::new(py);
    let measures = PyDict::new(py);
    if let Some(layer) = extra {
        for col in layer.nested() {
            let rows = PyList::empty(py);
            for i in 0..count {
                crate::check_python_signals(py, i)?;
                rows.append(nested(py, col.row(i).map_err(|e| invalid(&e))?)?)?;
            }
            objects.set_item(col.name(), rows)?;
        }
        for col in layer.m_values() {
            let spans = col
                .spans(g)
                .map(|s| s.map(|span| span.map(|r| (r.start, r.end))))
                .collect::<Result<Vec<_>, _>>()
                .map_err(|e| invalid(&e))?;
            let data = match col.values() {
                MValues::Bool(x) => array(py, x)?.into_any(),
                MValues::I8(x) => array(py, x)?.into_any(),
                MValues::U8(x) => array(py, x)?.into_any(),
                MValues::I32(x) => array(py, x)?.into_any(),
                MValues::U32(x) => array(py, x)?.into_any(),
                MValues::I64(x) => array(py, x)?.into_any(),
                MValues::U64(x) => array(py, x)?.into_any(),
                MValues::F32(x) => array(py, x)?.into_any(),
                MValues::F64(x) => array(py, x)?.into_any(),
                MValues::Str(s) => {
                    PyTuple::new(py, (0..s.feature_count()).map(|i| s.get(i as u32)))?.into_any()
                },
            };
            measures.set_item(
                col.name(),
                (
                    match col.scope() {
                        MValueScope::Vertex => "vertex",
                        MValueScope::Triangle => "triangle",
                    },
                    data,
                    spans,
                ),
            )?;
        }
    }
    let version: u8 = if extra.is_some() { 2 } else { 1 };
    let extent = base.extent().get();
    if features {
        Ok(pyo3_extra::dict!(py, {
            "name" => base.name(),
            "version" => version,
            "extent" => extent,
            "geometry" => geometry_or_topology,
            "ids" => ids,
            "properties" => props,
            "nested" => objects,
            "measures" => measures,
        }))
    } else {
        Ok(pyo3_extra::dict!(py, {
            "name" => base.name(),
            "version" => version,
            "extent" => extent,
            "topology" => geometry_or_topology,
            "ids" => ids,
            "properties" => props,
            "nested" => objects,
            "measures" => measures,
        }))
    }
}

#[pyfunction(name = "_mlt_decode_local")]
#[pyo3(signature=(data, layers=None, features=false))]
pub(super) fn decode_local<'py>(
    py: Python<'py>,
    data: &Bound<'py, PyAny>,
    layers: Option<Vec<String>>,
    features: bool,
) -> PyResult<Bound<'py, PyList>> {
    let owner = if let Some(bytes) = exact_backed_bytes(data) {
        OwnedBytes::Backed(bytes)
    } else {
        reject_fixed_width_binary_array(data, "pass the uncompressed MLT tile bytes")?;
        OwnedBytes::Copied(crate::copy_one_byte_buffer(data)?)
    };
    let bytes = owner.as_slice();
    let raw = py
        .detach(|| {
            Parser::default()
                .parse_layers(bytes)
                .map_err(|error| error.to_string())
        })
        .map_err(|detail| parse_error(detail, ParseFormat::Mlt))?;
    let requested = layers
        .as_ref()
        .map(|l| l.iter().map(String::as_str).collect::<HashSet<_>>());
    let mut found = HashSet::new();
    let out = PyList::empty(py);
    let mut decoder = Decoder::default();
    for frame in raw {
        let Some(name) = frame.name() else { continue };
        if requested.as_ref().is_some_and(|s| !s.contains(name)) {
            continue;
        }
        if !found.insert(name) {
            return Err(parse_error(
                format!("duplicate MLT layer name {name:?}"),
                ParseFormat::Mlt,
            ));
        }
        let parsed = py
            .detach(|| {
                frame
                    .decode_all(&mut decoder)
                    .map_err(|error| error.to_string())
            })
            .map_err(|detail| parse_error(detail, ParseFormat::Mlt))?;
        let decoded = match &parsed {
            Layer::Tag01(l) => publish(py, l, None, &mut decoder, features)?,
            Layer::Tag02(l) => publish(py, l.layer(), Some(l), &mut decoder, features)?,
            Layer::Unknown(_) => continue,
            _ => {
                return Err(parse_error(
                    "unsupported MLT layer variant",
                    ParseFormat::Mlt,
                ));
            },
        };
        out.append(decoded)?;
    }
    if let Some(names) = layers {
        for name in names {
            if !found.contains(name.as_str()) {
                return Err(pyo3::exceptions::PyKeyError::new_err(name));
            }
        }
    }
    Ok(out)
}
