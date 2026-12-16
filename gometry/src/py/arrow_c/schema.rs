//! Owned Arrow schema exposed independently of Python Arrow providers.

use std::sync::Arc;

use arrow_schema::DataType;
use pyo3::IntoPyObjectExt as _;
use pyo3::exceptions::PyIndexError;
use pyo3::prelude::*;
use pyo3::types::{PyBytes, PyCapsule, PyDict};

use super::NativeArrowClassification;
use super::admitted::{AdmittedArrowSchema, classify_admitted_geometry_array};
use super::table::ArrowColumnBuilder;
use super::values::{arrow_error, export_schema};
use crate::py::arrow::{ArrowGeometryDecoder, probe_geometry};

#[pyclass(name = "_ArrowSchema", module = "gometry._lib", frozen, immutable_type)]
pub(crate) struct OwnedArrowSchema {
    pub(super) schema: Arc<AdmittedArrowSchema>,
}

impl OwnedArrowSchema {
    fn child(&self, index: usize) -> PyResult<&AdmittedArrowSchema> {
        self.schema
            .children
            .get(index)
            .ok_or_else(|| PyIndexError::new_err("Arrow column index out of bounds"))
    }
}

#[pymethods]
impl OwnedArrowSchema {
    #[getter]
    fn names(&self) -> Vec<String> {
        self.schema
            .children
            .iter()
            .map(|child| child.name().to_owned())
            .collect()
    }

    #[getter]
    fn metadata(&self, py: Python<'_>) -> PyResult<Py<PyDict>> {
        let result = PyDict::new(py);
        for (key, value) in self.schema.metadata.iter() {
            result.set_item(PyBytes::new(py, key), PyBytes::new(py, value))?;
        }
        Ok(result.unbind())
    }

    fn _column_builder(&self, index: usize, name: Option<String>) -> PyResult<ArrowColumnBuilder> {
        let child = self.child(index)?;
        let ty = DataType::try_from(&export_schema(child, false)?)
            .map_err(|error| arrow_error(&error))?;
        ArrowColumnBuilder::from_schema(Arc::new(child.clone()), ty, name)
    }

    #[pyo3(name = "_geometry_decoder")]
    fn geometry_decoder(&self, index: usize) -> PyResult<ArrowGeometryDecoder> {
        let field = classify_admitted_geometry_array(self.child(index)?)?;
        let (classification, _) = NativeArrowClassification::from_schema(field);
        Ok(ArrowGeometryDecoder::new(classification))
    }

    /// Admit each geometry-like field directly from the owned table schema.
    fn _geometry_decoders(&self, py: Python<'_>) -> PyResult<Vec<(String, ArrowGeometryDecoder)>> {
        let mut result = Vec::new();
        for (index, child) in self.schema.children.iter().enumerate() {
            if let Some(decoder) = probe_geometry(self.geometry_decoder(index), py)? {
                result.push((child.name().to_owned(), decoder));
            }
        }
        Ok(result)
    }

    #[getter]
    fn geoarrow_columns(&self) -> PyResult<Vec<String>> {
        let mut result = Vec::new();
        for child in self.schema.children.iter() {
            if child
                .extension_name()?
                .is_some_and(|name| name.starts_with("geoarrow."))
            {
                result.push(child.name().to_owned());
            }
        }
        Ok(result)
    }

    fn __arrow_c_schema__<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyCapsule>> {
        PyCapsule::new_with_value(py, export_schema(&self.schema, true)?, c"arrow_schema")
    }

    fn __reduce__(&self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        let schema = super::state::schema_to_python(py, &self.schema)?;
        let restore = py
            .import("gometry._lib")?
            .getattr("_restore_arrow_schema")?;
        (restore, (schema,)).into_py_any(py)
    }
}

#[pyfunction(name = "_restore_arrow_schema")]
fn restore_arrow_schema(
    py: Python<'_>,
    schema: &Bound<'_, PyAny>,
) -> PyResult<Py<OwnedArrowSchema>> {
    Py::new(py, OwnedArrowSchema {
        schema: Arc::new(super::state::schema_from_python(schema)?),
    })
}

pub(super) fn register(module: &Bound<'_, PyModule>) -> PyResult<()> {
    pyo3_extra::add_classes!(module; OwnedArrowSchema);
    pyo3_extra::add_functions!(module; restore_arrow_schema);
    Ok(())
}
