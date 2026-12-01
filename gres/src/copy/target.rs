//! Typed COPY selects a single ordered list of columns for PostgreSQL's Parse and COPY exchanges.
use std::collections::{HashMap, HashSet};
use std::fmt::Write as _;

use pyo3::exceptions::{PyTypeError, PyValueError};
use pyo3::prelude::*;

/// Quote each component separately; a dot in a component is data, not a separator.
fn quoted(name: &str) -> PyResult<String> {
    if name.is_empty() || name.contains('\0') {
        return Err(PyValueError::new_err(
            "empty or NUL-containing PostgreSQL identifier",
        ));
    }
    Ok(format!("\"{}\"", name.replace('"', "\"\"")))
}

#[pyclass(frozen, module = "gres._lib")]
pub(crate) struct CopyTarget {
    #[pyo3(get)]
    describe_sql: String,
    #[pyo3(get)]
    copy_sql: String,
    /// Original selected names, not quoted SQL, for Arrow name matching.
    pub(crate) columns: Vec<String>,
}
#[pymethods]
impl CopyTarget {
    #[new]
    fn new(parts: Vec<String>, columns: Vec<String>) -> PyResult<Self> {
        if parts.is_empty() || columns.is_empty() {
            return Err(PyValueError::new_err(
                "COPY needs a table and at least one column",
            ));
        }
        let table = parts
            .into_iter()
            .map(|part| quoted(&part))
            .collect::<PyResult<Vec<_>>>()?
            .join(".");
        let mut seen = HashSet::with_capacity(columns.len());
        let mut names = String::new();
        let mut params = String::new();
        for (pos, col) in columns.iter().enumerate() {
            if !seen.insert(col) {
                return Err(PyValueError::new_err(format!(
                    "duplicate target column {col:?}"
                )));
            }
            if pos != 0 {
                names.push(',');
                params.push(',');
            }
            names.push_str(&quoted(col)?);
            write!(params, "${}", pos.wrapping_add(1)).expect("writing to String");
        }
        let target = format!("{table} ({names})");
        Ok(Self {
            // COPY accepts explicit identity values even for GENERATED ALWAYS. Match that
            // admission rule in the unexecuted INSERT used to lock and describe the target.
            describe_sql: format!("INSERT INTO {target} OVERRIDING SYSTEM VALUE VALUES ({params})"),
            copy_sql: format!("COPY {target} FROM STDIN (FORMAT binary)"),
            columns,
        })
    }
    pub(super) fn indices(&self, names: Vec<String>) -> PyResult<Vec<usize>> {
        let mut positions = HashMap::with_capacity(names.len());
        for (index, name) in names.into_iter().enumerate() {
            positions
                .entry(name)
                .and_modify(|slot| *slot = None)
                .or_insert(Some(index));
        }
        self.columns
            .iter()
            .map(|name| match positions.get(name) {
                Some(Some(i)) => Ok(*i),
                Some(None) => Err(PyTypeError::new_err(format!(
                    "ambiguous Arrow column {name:?}"
                ))),
                None => Err(PyTypeError::new_err(format!(
                    "missing Arrow column {name:?}"
                ))),
            })
            .collect()
    }
}
