//! Admission of ordinary feature property values into owned snapshots.

use pyo3::exceptions::PyTypeError;
use pyo3::prelude::*;
use pyo3::types::{
    PyBool, PyByteArray, PyBytes, PyDict, PyFloat, PyInt, PyList, PyString, PyTuple,
};

use crate::GeometryError;
use crate::collections::{HashSet, try_hash_set};
use crate::py::support::{is_mapping_like, loaded_class, loaded_modules};

fn atomic(value: &Bound<'_, PyAny>) -> bool {
    value.is_none()
        || value.cast_exact::<PyBool>().is_ok()
        || value.cast_exact::<PyInt>().is_ok()
        || value.cast_exact::<PyFloat>().is_ok()
        || value.cast_exact::<PyString>().is_ok()
        || value.cast_exact::<PyBytes>().is_ok()
}

fn snapshot_sequence<'py, T: pyo3::BoundObject<'py, PyAny>>(
    value: &Bound<'py, PyAny>,
    path: &str,
    active: &mut HashSet<usize>,
    children: impl ExactSizeIterator<Item = T>,
) -> PyResult<Py<PyAny>> {
    let identity = value.as_ptr() as usize;
    if !active.insert(identity) {
        return Err(GeometryError::new_err(format!(
            "{path}: cyclic property value"
        )));
    }
    let result = (|| {
        let mut output = Vec::with_capacity(children.len());
        for (index, child) in children.enumerate() {
            output.push(if atomic(&child.as_borrowed()) {
                child.unbind()
            } else {
                snapshot(&child.as_borrowed(), &format!("{path}[{index}]"), active)?
            });
        }
        Ok(PyTuple::new(value.py(), output)?.into_any().unbind())
    })();
    active.remove(&identity);
    result
}

fn is_arrow_scalar(value: &Bound<'_, PyAny>) -> PyResult<bool> {
    let Some(scalar) = loaded_class(&loaded_modules(value.py())?, "pyarrow", "Scalar")? else {
        return Ok(false);
    };
    value.get_type().is_subclass(&scalar)
}

fn snapshot(
    value: &Bound<'_, PyAny>,
    path: &str,
    active: &mut HashSet<usize>,
) -> PyResult<Py<PyAny>> {
    let py = value.py();
    if atomic(value) {
        return Ok(value.clone().unbind());
    }
    if let Ok(mapping) = value.cast_exact::<PyDict>() {
        let identity = value.as_ptr() as usize;
        if !active.insert(identity) {
            return Err(GeometryError::new_err(format!(
                "{path}: cyclic property value"
            )));
        }
        let result = (|| {
            let owned = mapping.copy()?;
            let mut nested = Vec::new();
            for (key, child) in owned.iter() {
                if !key.is_instance_of::<PyString>() {
                    return Err(PyTypeError::new_err(format!(
                        "{path}: property keys must be strings"
                    )));
                }
                if !atomic(&child) {
                    nested.push((key.unbind(), child.unbind()));
                }
            }
            for (key, child) in nested {
                let key = key.bind(py);
                let child_path = format!("{path}.{}", key.cast::<PyString>()?.to_string_lossy());
                let child = snapshot(child.bind(py), &child_path, active)?;
                owned.set_item(key, child)?;
            }
            Ok(owned.into_any().unbind())
        })();
        active.remove(&identity);
        return result;
    }
    if let Ok(tuple) = value.cast_exact::<PyTuple>() {
        return snapshot_sequence(value, path, active, tuple.iter_borrowed());
    }
    if let Ok(list) = value.cast_exact::<PyList>() {
        // Child normalization can execute Python and mutate the source list.
        let children: Vec<_> = list.iter().collect();
        return snapshot_sequence(value, path, active, children.into_iter());
    }

    // Arrow struct and map cells also have keys(), but must keep their
    // validity and field positions just like a cell read from a column.
    if let Some(keys) = value.getattr_opt(pyo3::intern!(py, "keys"))?
        && keys.is_callable()
        && !is_arrow_scalar(value)?
    {
        let identity = value.as_ptr() as usize;
        if !active.insert(identity) {
            return Err(GeometryError::new_err(format!(
                "{path}: cyclic property value"
            )));
        }
        let result = (|| {
            let owned = PyDict::new(py);
            let keys = keys.call0()?;
            if keys.is_instance_of::<PyString>()
                || keys.is_instance_of::<PyBytes>()
                || keys.is_instance_of::<PyByteArray>()
            {
                return Err(PyTypeError::new_err(
                    "mapping keys() must return an iterable of keys",
                ));
            }
            for (index, key) in keys.try_iter()?.enumerate() {
                crate::check_python_signals(py, index)?;
                let key = key?;
                if !key.is_instance_of::<PyString>() {
                    return Err(PyTypeError::new_err(format!(
                        "{path}: property keys must be strings"
                    )));
                }
                if owned.contains(&key)? {
                    return Err(GeometryError::new_err(format!(
                        "{path}: duplicate property key"
                    )));
                }
                let child = value.get_item(&key)?;
                if atomic(&child) {
                    owned.set_item(key, child)?;
                } else {
                    let child_path =
                        format!("{path}.{}", key.cast::<PyString>()?.to_string_lossy());
                    let child = snapshot(&child, &child_path, active)?;
                    owned.set_item(key, child)?;
                }
            }
            Ok(owned.into_any().unbind())
        })();
        active.remove(&identity);
        return result;
    }

    if value.cast::<PyList>().is_ok() || value.cast::<PyTuple>().is_ok() {
        let identity = value.as_ptr() as usize;
        if !active.insert(identity) {
            return Err(GeometryError::new_err(format!(
                "{path}: cyclic property value"
            )));
        }
        let result = (|| {
            let mut output = Vec::new();
            for (index, child) in value.try_iter()?.enumerate() {
                crate::check_python_signals(py, index)?;
                let child = child?;
                if atomic(&child) {
                    output.push(child.unbind());
                } else {
                    output.push(snapshot(&child, &format!("{path}[{index}]"), active)?);
                }
            }
            Ok(PyTuple::new(py, output)?.into_any().unbind())
        })();
        active.remove(&identity);
        return result;
    }

    let (normalized, complete): (Py<PyAny>, bool) = py
        .import("gometry._feature_values")?
        .getattr("normalize_scalar")?
        .call1((value, path))?
        .extract()?;
    if complete {
        Ok(normalized)
    } else {
        snapshot(normalized.bind(py), path, active)
    }
}

/// Unlike an individual property value, the whole record must be a mapping.
fn snapshot_properties(
    value: &Bound<'_, PyAny>,
    path: &str,
    active: &mut HashSet<usize>,
) -> PyResult<Py<PyAny>> {
    if !value.is_instance_of::<PyDict>() && is_arrow_scalar(value)? {
        let mapping = value
            .py()
            .import("gometry._feature_values")?
            .call_method1("arrow_properties", (value, path))?;
        return snapshot(&mapping, path, active);
    }
    snapshot(value, path, active)
}

#[pyfunction(name = "_snapshot_feature_value")]
pub(crate) fn snapshot_feature_value(value: &Bound<'_, PyAny>, path: &str) -> PyResult<Py<PyAny>> {
    snapshot_properties(value, path, &mut try_hash_set()?)
}

#[pyfunction(name = "_snapshot_feature_rows")]
pub(crate) fn snapshot_feature_rows(
    py: Python<'_>,
    values: &Bound<'_, PyAny>,
    expected: usize,
) -> PyResult<Py<PyTuple>> {
    let mut index = 0_usize;
    let mut active = try_hash_set()?;
    let rows = crate::collect_py_iter_exact(
        values,
        expected,
        |value| {
            let row = if value.is_none() {
                py.None()
            } else {
                if !is_mapping_like(&value)? {
                    return Err(PyTypeError::new_err(
                        "properties rows must be mappings or None",
                    ));
                }
                snapshot_properties(&value, &format!("properties[{index}]"), &mut active)?
            };
            index = index.saturating_add(1);
            Ok(row)
        },
        |got| {
            GeometryError::new_err(format!(
                "properties length {} does not match geometries length {expected}",
                if got > expected {
                    format!(">{expected}")
                } else {
                    got.to_string()
                }
            ))
        },
    )?;
    Ok(PyTuple::new(py, rows)?.unbind())
}

// Facts consumed by Python only at export. Keep the metadata with the tuple
// whose values establish it; the untyped snapshot never changes afterwards.
const NULL: u16 = 1;
const INT: u16 = 2;
const FLOAT: u16 = 4;
const BOOL: u16 = 8;
const NESTED: u16 = 16;
const SPECIAL: u16 = 32;
const WIDE: u16 = 64;
const INEXACT: u16 = 128;
const TEXT: u16 = 256;
const BYTES: u16 = 512;

fn mark(flags: &mut u16, value: &Bound<'_, PyAny>) {
    *flags |= if value.is_exact_instance_of::<PyInt>() {
        value.extract::<i64>().map_or(INT | WIDE, |value| {
            let magnitude = value.unsigned_abs();
            // A binary64 significand has 53 bits; trailing zeros are exact.
            if (magnitude >> magnitude.trailing_zeros().min(63)).leading_zeros() < 11 {
                INT | INEXACT
            } else {
                INT
            }
        })
    } else if value.is_none() {
        NULL
    } else if value.is_exact_instance_of::<PyFloat>() {
        FLOAT
    } else if value.is_exact_instance_of::<PyBool>() {
        BOOL
    } else if value.is_exact_instance_of::<PyString>() {
        TEXT
    } else if value.is_exact_instance_of::<PyBytes>() {
        BYTES
    } else if value.is_exact_instance_of::<PyTuple>()
        || value.is_exact_instance_of::<PyDict>()
        || value.is_exact_instance_of::<PyList>()
    {
        NESTED
    } else {
        SPECIAL
    };
}

/// Conversion hints for an existing untyped tuple (e.g. a selected window).
pub(super) fn tuple_flags(values: &Bound<'_, PyTuple>) -> PyResult<u16> {
    let mut flags = 0;
    for (index, value) in values.iter_borrowed().enumerate() {
        crate::check_python_signals(values.py(), index)?;
        mark(&mut flags, &value);
    }
    Ok(flags)
}

#[pyfunction(name = "_feature_property_flags")]
fn feature_property_flags(values: &Bound<'_, PyAny>) -> PyResult<u16> {
    if let Ok(tuple) = values.cast_exact::<PyTuple>() {
        return tuple_flags(tuple);
    }
    let mut flags = 0;
    for (index, value) in values.try_iter()?.enumerate() {
        crate::check_python_signals(values.py(), index)?;
        mark(&mut flags, &value?);
    }
    Ok(flags)
}

#[pyfunction(name = "_snapshot_feature_column")]
fn snapshot_feature_column(
    py: Python<'_>,
    values: &Bound<'_, PyAny>,
    name: &Bound<'_, PyString>,
    expected: usize,
) -> PyResult<(Py<PyTuple>, u16)> {
    let mut flags = 0;
    let mut index = 0_usize;
    let mut active = try_hash_set()?;
    let result = crate::collect_py_iter_exact(
        values,
        expected,
        |value| {
            let owned = if atomic(&value) {
                value.unbind()
            } else {
                snapshot(
                    &value,
                    &format!("columns.{}[{index}]", name.to_string_lossy()),
                    &mut active,
                )?
            };
            mark(&mut flags, owned.bind(py));
            index = index.saturating_add(1);
            Ok(owned)
        },
        |got| {
            GeometryError::new_err(format!(
                "column {} length {got} does not match geometries length {expected}",
                name.repr().map_or_else(
                    |_| name.to_string_lossy().into_owned(),
                    |value| value.to_string_lossy().into_owned()
                ),
            ))
        },
    )?;
    Ok((PyTuple::new(py, result)?.unbind(), flags))
}

pub(crate) fn register(module: &Bound<'_, PyModule>) -> PyResult<()> {
    pyo3_extra::add_functions!(module; snapshot_feature_value, snapshot_feature_rows, snapshot_feature_column, feature_property_flags);
    module.add(
        "_FEATURE_PROPERTY_FLAGS",
        (
            NULL, INT, FLOAT, BOOL, NESTED, SPECIAL, WIDE, INEXACT, TEXT, BYTES,
        ),
    )?;
    Ok(())
}
