//! Recognize dataframe storage before iteration can erase its geometry frame.
//! Only declared geometry is decoded here. The caller still owns the semantics
//! of anonymous rows, including bytes, missing values and Feature projection.

use pyo3::exceptions::PyTypeError;
use pyo3::prelude::*;
use pyo3::types::{PyByteArray, PyBytes, PyDict, PyMemoryView, PyString};

use crate::PyGeometryArray;
use crate::py::arrow::{ArrowSourceContext, geometries_from_pyarrow};

/// A column already carrying a geometry declaration, not just values which
/// look like geometries. In particular WKB in a binary attribute stays bytes.
enum Storage<'py> {
    Native(Bound<'py, PyAny>),
    GeoPandas(Bound<'py, PyAny>),
    GeoArrow(Bound<'py, PyAny>),
}

impl<'py> Storage<'py> {
    fn decode(self) -> PyResult<Bound<'py, PyGeometryArray>> {
        let array = match self {
            Self::Native(storage) => {
                storage.getattr(pyo3::intern!(storage.py(), "geometry_array"))?
            },
            Self::GeoPandas(storage) => {
                let py = storage.py();
                let crs = storage.getattr(pyo3::intern!(py, "crs"))?;
                let wkb = super::shapely::to_wkb(&storage)?;
                crate::from_wkb(
                    py,
                    &wkb,
                    (!crs.is_none()).then_some(&crs),
                    None,
                    None,
                    None,
                    None,
                    None,
                )?
                .into_bound(py)
            },
            Self::GeoArrow(storage) => {
                let py = storage.py();
                let context = ArrowSourceContext::from_python(None, None, None, None, None)?;
                geometries_from_pyarrow(py, &storage, context, None)?.into_bound(py)
            },
        };
        Ok(array.cast_into_exact()?)
    }

    fn format_error(&self) -> PyErr {
        PyTypeError::new_err(match self {
            Self::Native(_) => "geometry column is already decoded; use from_pandas instead",
            Self::GeoPandas(_) => {
                "GeoPandas geometries are already decoded; use from_geopandas instead"
            },
            Self::GeoArrow(_) => "use from_arrow for GeoArrow extension metadata",
        })
    }
}

enum Column<'py> {
    Geometry(Storage<'py>),
    Pandas,
    Polars,
    Arrow(Bound<'py, PyAny>),
}

/// Test the actual storage type, not an instance-level `__class__` descriptor.
fn instance(
    modules: &Bound<'_, PyDict>,
    value: &Bound<'_, PyAny>,
    module: &str,
    name: &str,
) -> PyResult<bool> {
    let Some(class) = super::loaded_class(modules, module, name)? else {
        return Ok(false);
    };
    value.get_type().is_subclass(&class)
}

/// Built-in buffers have no column metadata. A subclass can still carry its
/// own storage contract, so keep it on the ordinary adapter path.
pub(crate) fn is_builtin_buffer(value: &Bound<'_, PyAny>) -> bool {
    value.is_exact_instance_of::<PyBytes>()
        || value.is_exact_instance_of::<PyByteArray>()
        || value.is_exact_instance_of::<PyMemoryView>()
}

fn column<'py>(value: &Bound<'py, PyAny>) -> PyResult<Option<Column<'py>>> {
    if value.is_exact_instance_of::<PyDict>()
        || value.is_exact_instance_of::<PyString>()
        || is_builtin_buffer(value)
        || super::is_concrete_batch(value)?
    {
        return Ok(None);
    }
    let py = value.py();
    let modules = super::loaded_modules(py)?;
    if instance(&modules, value, "geopandas", "GeoDataFrame")? {
        return Err(PyTypeError::new_err(
            "use from_geopandas(frame) to keep GeoPandas columns, or select frame.geometry",
        ));
    }
    let array = if instance(&modules, value, "pandas", "Series")?
        || instance(&modules, value, "pandas", "Index")?
    {
        value.getattr(pyo3::intern!(py, "array"))?
    } else if instance(&modules, value, "pandas.api.extensions", "ExtensionArray")? {
        value.clone()
    } else if instance(&modules, value, "pyarrow", "Array")?
        || instance(&modules, value, "pyarrow", "ChunkedArray")?
    {
        return arrow_column(value.clone()).map(Some);
    } else {
        return Ok(instance(&modules, value, "polars", "Series")?.then_some(Column::Polars));
    };
    if instance(&modules, &array, "pandas", "Categorical")? {
        let categories = array.getattr("categories")?.getattr("array")?;
        if !matches!(
            pandas_column(&modules, categories.clone())?,
            Column::Geometry(_)
        ) {
            return Ok(Some(Column::Pandas));
        }
        // Take through the extension array: -1 is missing, and even an empty
        // selection still has the categories' declared geometry frame.
        let kwargs = PyDict::new(py);
        kwargs.set_item("allow_fill", true)?;
        let rows = categories.call_method("take", (array.getattr("codes")?,), Some(&kwargs))?;
        let Column::Geometry(storage) = pandas_column(&modules, rows)? else {
            return Err(PyTypeError::new_err(
                "categorical take lost geometry storage",
            ));
        };
        return Ok(Some(Column::Geometry(storage)));
    }
    pandas_column(&modules, array).map(Some)
}

fn pandas_column<'py>(
    modules: &Bound<'py, PyDict>,
    array: Bound<'py, PyAny>,
) -> PyResult<Column<'py>> {
    let py = array.py();
    if instance(modules, &array, "gometry._pandas", "GeometryExtensionArray")? {
        return Ok(Column::Geometry(Storage::Native(array)));
    }
    if instance(modules, &array, "geopandas.array", "GeometryArray")? {
        return Ok(Column::Geometry(Storage::GeoPandas(array)));
    }
    if instance(
        modules,
        &array.getattr(pyo3::intern!(py, "dtype"))?,
        "pandas",
        "ArrowDtype",
    )? {
        return arrow_column(array.call_method0(pyo3::intern!(py, "__arrow_array__"))?);
    }
    Ok(Column::Pandas)
}

fn arrow_column(array: Bound<'_, PyAny>) -> PyResult<Column<'_>> {
    let dtype = array.getattr(pyo3::intern!(array.py(), "type"))?;
    // A dictionary, union or run-end array can expose bare WKB via
    // to_pylist() even though its values carry extension metadata.
    let mut pending = vec![dtype.clone()];
    while let Some(parent) = pending.pop() {
        if let Some(name) = parent.getattr_opt("extension_name")? {
            let name = name.extract::<String>()?;
            if !parent.is(&dtype) {
                return Err(PyTypeError::new_err(format!(
                    "unsupported nested Arrow extension {name:?}"
                )));
            }
            if !name.starts_with("geoarrow.") {
                return Err(PyTypeError::new_err(format!(
                    "unsupported Arrow extension {name:?}"
                )));
            }
            return Ok(Column::Geometry(Storage::GeoArrow(array)));
        }
        let fields = parent.getattr("num_fields")?.extract::<usize>()?;
        if fields == 0
            && let Some(values) = parent.getattr_opt("value_type")?
        {
            // Dictionary values are not fields in PyArrow.
            pending.push(values);
        }
        for i in 0..fields {
            let field = parent.call_method1("field", (i,))?;
            let metadata = field.getattr("metadata")?;
            if !metadata.is_none()
                && metadata.contains(PyBytes::new(array.py(), b"ARROW:extension:name"))?
            {
                return Err(PyTypeError::new_err(
                    "unsupported nested Arrow extension metadata",
                ));
            }
            pending.push(field.getattr("type")?);
        }
    }
    Ok(Column::Arrow(array))
}

/// Read declared storage for geometry-valued attributes and native operands
/// without ever probing ordinary rows for a geometry to infer from.
pub(crate) fn declared_geometry_column<'py>(
    value: &Bound<'py, PyAny>,
) -> PyResult<Option<Bound<'py, PyGeometryArray>>> {
    match column(value)? {
        Some(Column::Geometry(storage)) => storage.decode().map(Some),
        _ => Ok(None),
    }
}

pub(crate) fn reject_geometry_storage(value: &Bound<'_, PyAny>) -> PyResult<()> {
    if let Some(Column::Geometry(storage)) = column(value)? {
        return Err(storage.format_error());
    }
    Ok(())
}

/// Feature snapshots and raw WKB readers consume Arrow buffers directly.
/// Other format readers need ordinary Python scalars, not Arrow scalar proxies.
#[derive(Clone, Copy)]
pub(crate) enum ColumnReader {
    Geometry,
    Feature,
    Wkb,
    Rows,
}

pub(crate) fn normalize_column<'py>(
    value: &Bound<'py, PyAny>,
    reader: ColumnReader,
) -> PyResult<Option<Bound<'py, PyAny>>> {
    let py = value.py();
    let normalized = match column(value)? {
        Some(Column::Geometry(storage)) => {
            if !matches!(reader, ColumnReader::Geometry | ColumnReader::Feature) {
                return Err(storage.format_error());
            }
            storage.decode()?.into_any()
        },
        // The property adapter handles nullable labels and actual NaNs. Do
        // not issue another Arrow export after inspecting the first one's type.
        Some(Column::Pandas | Column::Polars) if matches!(reader, ColumnReader::Feature) => {
            return Ok(None);
        },
        Some(Column::Pandas) => {
            let kwargs = PyDict::new(py);
            kwargs.set_item(pyo3::intern!(py, "dtype"), "object")?;
            kwargs.set_item(pyo3::intern!(py, "na_value"), py.None())?;
            value.call_method(pyo3::intern!(py, "to_numpy"), (), Some(&kwargs))?
        },
        Some(Column::Polars) => value.call_method0(pyo3::intern!(py, "to_list"))?,
        Some(Column::Arrow(array))
            if matches!(reader, ColumnReader::Wkb | ColumnReader::Feature) =>
        {
            array
        },
        Some(Column::Arrow(array)) => array.call_method0(pyo3::intern!(py, "to_pylist"))?,
        None => return Ok(None),
    };
    Ok(Some(normalized))
}
