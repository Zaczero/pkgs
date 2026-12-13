//! Decode MLT into a render layer's immutable columns or directly into XY feature snapshots.
use std::collections::HashSet;

use mlt_core::{
    Decoder, Layer, MValueScope, MValues, MltError, NestedValue, ParsedLayer01, ParsedLayer02,
    ParsedProperty, ParsedStrings, Parser, PresentValues, PropValue,
};
use numpy::{Element, IntoPyArray as _, PyArray1};
use pyo3::IntoPyObjectExt as _;
use pyo3::prelude::*;
use pyo3::types::{PyDict, PyList, PyMappingProxy, PyString, PyTuple};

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

/// Dense arrays are ready to expose. Only compact columns need a validity mask.
fn nullable<'py, T: Element + Copy>(
    py: Python<'py>,
    col: &PresentValues<'_, T>,
) -> PyResult<Bound<'py, PyAny>> {
    let data = array(py, col.dense_values())?;
    if col.dense_values().len() == col.feature_count() {
        return Ok(data.into_any());
    }
    let mask = col
        .iter_optional()
        .map(|v| v.is_some())
        .collect::<Vec<_>>()
        .try_into_pyarray_readonly(py)?;
    (data, mask).into_bound_py_any(py)
}

// V1 streams declare their lengths independently. Neither a layer nor a
// Features snapshot can represent a property or ID missing its trailing rows.
fn check_rows(actual: usize, expected: usize) -> PyResult<()> {
    if actual != expected {
        return Err(parse_error(
            format!("MLT column length mismatch: expected {expected}, got {actual}"),
            ParseFormat::Mlt,
        ));
    }
    Ok(())
}

/// Reuse immutable Python strings within one coded column, without interning
/// input text or expanding dictionary entries that no row uses.
fn strings<'py>(py: Python<'py>, values: &ParsedStrings<'_>) -> PyResult<Bound<'py, PyTuple>> {
    let count = values.feature_count();
    if let Some((entries, codes)) = values.dictionary()
        && entries.len() < codes.len()
    {
        let mut table = vec![None; entries.len()];
        return PyTuple::new(
            py,
            codes.iter().enumerate().map(|(i, &code)| {
                if code == ParsedStrings::NULL_CODE {
                    return None;
                }
                // ParsedStrings has already validated each non-null dictionary code.
                let entry = table
                    .get_mut(code as usize)
                    .expect("validated string code")
                    .get_or_insert_with(|| {
                        PyString::new(py, values.get(i as u32).expect("validated string code"))
                    });
                Some(entry.clone())
            }),
        );
    }
    PyTuple::new(py, (0..count).map(|i| values.get(i as u32)))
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

/// The codec owns an acyclic tree. Features keeps its dictionaries private;
/// MLTLayer exposes its maps directly and therefore needs read-only proxies.
fn nested(py: Python<'_>, value: NestedValue, features: bool) -> PyResult<Py<PyAny>> {
    match value {
        NestedValue::Leaf(x) => scalar(py, x),
        NestedValue::List(None) | NestedValue::Map(None) => Ok(py.None()),
        NestedValue::List(Some(items)) => {
            let children = items
                .into_iter()
                .map(|item| nested(py, item, features))
                .collect::<PyResult<Vec<_>>>()?;
            Ok(PyTuple::new(py, children)?.into_any().unbind())
        },
        NestedValue::Map(Some(items)) => {
            let out = PyDict::new(py);
            for (key, item) in items {
                out.set_item(key.as_str(), nested(py, item, features)?)?;
            }
            if features {
                Ok(out.into_any().unbind())
            } else {
                Ok(PyMappingProxy::try_new(py, &out)?.into_any().unbind())
            }
        },
    }
}

fn properties<'py>(
    py: Python<'py>,
    base: &ParsedLayer01<'_>,
    extra: Option<&ParsedLayer02<'_>>,
    decoder: &mut Decoder,
    features: bool,
) -> PyResult<Bound<'py, PyDict>> {
    let count = base.feature_count();
    if let Some(ids) = base.id() {
        check_rows(ids.feature_count(), count)?;
    }
    let props = PyDict::new(py);
    let mut names = base.iterate_prop_names();
    // Python string objects own their characters; account for expanded string data.
    base.charge_string_copies(decoder)
        .map_err(|e| invalid(&e))?;
    for col in base.properties() {
        macro_rules! put {
            ($col:expr, $v:expr) => {{
                check_rows($col.feature_count(), count)?;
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
                    put!($x, PyTuple::new(py, $x.iter_optional())?)
                } else {
                    put!($x, nullable(py, $x)?)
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
            ParsedProperty::Str(s) => put!(s, strings(py, s)?),
            ParsedProperty::SharedDict(d) => {
                for child in d.items() {
                    put!(
                        child,
                        PyTuple::new(py, (0..count).map(|i| child.get(d, i)))?
                    );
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
    if let Some(layer) = extra {
        for col in layer.nested() {
            let mut rows = Vec::with_capacity(count);
            for i in 0..count {
                crate::check_python_signals(py, i)?;
                // Asking for an absent row reconstructs the entire nested
                // schema (including all map keys) just to return a typed null.
                rows.push(if col.is_present(i) {
                    nested(py, col.row(i).map_err(|e| invalid(&e))?, features)?
                } else {
                    py.None()
                });
            }
            props.set_item(col.name(), PyTuple::new(py, rows)?)?;
        }
    }
    Ok(props)
}

fn measures<'py>(py: Python<'py>, layer: &ParsedLayer02<'_>) -> PyResult<Bound<'py, PyDict>> {
    let measures = PyDict::new(py);
    let g = layer.layer().geometry_values();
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
            MValues::Str(s) => strings(py, s)?.into_any(),
        };
        measures.set_item(
            col.name(),
            (
                match col.scope() {
                    MValueScope::Vertex => "vertex",
                    MValueScope::Triangle => "triangle",
                },
                data,
                PyTuple::new(py, spans)?,
            ),
        )?;
    }
    Ok(measures)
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
        let (version, base, props, columns) = match parsed {
            Layer::Tag01(l) => {
                let props = properties(py, &l, None, &mut decoder, features)?;
                (1_u8, l, props, None)
            },
            Layer::Tag02(l) => {
                if features && !l.m_values().is_empty() {
                    return Err(RepresentabilityError::new_err(
                        "Features cannot retain named vertex or triangle measures",
                    ));
                }
                // Measure spans borrow geometry. Finish all v2 columns before
                // moving the common core into its final owner.
                let props = properties(py, l.layer(), Some(&l), &mut decoder, features)?;
                let columns = if features {
                    None
                } else {
                    Some(measures(py, &l)?)
                };
                (2, l.into_layer(), props, columns)
            },
            Layer::Unknown(_) => continue,
            _ => {
                return Err(parse_error(
                    "unsupported MLT layer variant",
                    ParseFormat::Mlt,
                ));
            },
        };
        let extent = base.extent().get();
        if features {
            let geometry = super::topology::materialize_xy(py, base.geometry_values())?;
            let ids = base
                .id()
                .map(|ids| PyTuple::new(py, ids.iter_optional()))
                .transpose()?;
            out.append((name, extent, geometry, ids, props))?;
        } else {
            let ids = base.id().map(|ids| nullable(py, ids)).transpose()?;
            let topology = super::topology::Topology(base.into_geometry_values());
            let measures = columns.unwrap_or_else(|| PyDict::new(py));
            out.append((name, version, extent, ids, props, measures, topology))?;
        }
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
