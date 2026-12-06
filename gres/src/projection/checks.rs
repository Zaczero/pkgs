//! Runtime checks left after planning from the statement's resolved row codecs.
use pyo3::class::gc::{PyTraverseError, PyVisit};
use pyo3::prelude::*;
use pyo3::types::{PyString, PyType};

use crate::failure::Failure;

#[cold]
pub(super) fn null_field() -> PyErr {
    Failure::Decoding("NULL cannot be decoded into a nonnullable row field").python(true, false)
}

/// How a projected non-NULL object reaches the declared annotation.
/// Exact matches cover native representations; nominal matches accept subclasses of
/// a declared type when an application decoder produces the value.
type Classes = (bool, Vec<Py<PyType>>);
pub(super) type Column = (bool, Option<Classes>);

#[pyclass(frozen, module = "gres._lib")]
pub(crate) struct RowChecks {
    /// Reject SQL NULL in these columns before producing any Python objects.
    pub(super) required: Vec<usize>,
    /// Optional projected-value checks. An empty table permits the raw-only path.
    pub(super) outputs: Vec<Option<Column>>,
    /// Constructor keys in SQL-column order, from the checked field declaration.
    pub(super) keys: Option<Vec<Py<PyString>>>,
}

#[pymethods]
impl RowChecks {
    #[new]
    #[pyo3(signature=(required, outputs, keys=None))]
    const fn new(
        required: Vec<usize>,
        outputs: Vec<Option<Column>>,
        keys: Option<Vec<Py<PyString>>>,
    ) -> Self {
        Self {
            required,
            outputs,
            keys,
        }
    }

    #[expect(clippy::same_name_method, reason = "PyO3 garbage collector slot")]
    fn __traverse__(&self, visit: PyVisit<'_>) -> Result<(), PyTraverseError> {
        for (_, classes) in self.outputs.iter().flatten() {
            if let Some((_, classes)) = classes {
                for cls in classes {
                    visit.call(cls)?;
                }
            }
        }
        Ok(())
    }
}

impl RowChecks {
    pub(super) fn check((nullable, classes): &Column, value: &Bound<'_, PyAny>) -> PyResult<()> {
        if value.is_none() {
            return if *nullable { Ok(()) } else { Err(null_field()) };
        }
        if let Some((exact, classes)) = classes {
            let py = value.py();
            // User decoders can return a shared object whose __class__ can change
            // on a free-threaded interpreter. Snapshot and retain it under its lock.
            let ty =
                pyo3::sync::critical_section::with_critical_section(value, || value.get_type());
            let matches = |cls: &Py<PyType>| {
                let other = cls.bind(py);
                if ty.is(other) {
                    return true;
                }
                if *exact
                    || (ty.is(py.get_type::<pyo3::types::PyBool>())
                        && other.is(py.get_type::<pyo3::types::PyInt>()))
                {
                    return false;
                }
                // SAFETY: both pointers come from owned, attached Python type references.
                // CPython's nominal subtype check does not invoke Python hooks.
                unsafe {
                    !(other.is(py.get_type::<pyo3::types::PyDate>())
                        && pyo3::ffi::PyType_IsSubtype(
                            ty.as_type_ptr(),
                            py.get_type::<pyo3::types::PyDateTime>().as_type_ptr(),
                        ) != 0)
                        && pyo3::ffi::PyType_IsSubtype(ty.as_type_ptr(), other.as_type_ptr()) != 0
                }
            };
            if !classes.iter().any(matches) {
                return Err(mismatch(&ty));
            }
        }
        Ok(())
    }
}

#[cold]
fn mismatch(ty: &Bound<'_, PyType>) -> PyErr {
    let py = ty.py();
    let error = ty.name().and_then(|name| {
        let message = format!("{} value does not match the row field type", name.to_str()?);
        let err = py
            .import("gres.errors")?
            .getattr("DecodingError")?
            .call1((message,))?;
        err.setattr("_python_type", ty)?;
        err.setattr("_dispatch_state", "possibly_sent")?;
        err.setattr("_connection_invalidated", false)?;
        Ok(PyErr::from_value(err))
    });
    error.unwrap_or_else(std::convert::identity)
}
