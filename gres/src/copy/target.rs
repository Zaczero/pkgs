//! Typed COPY selects a single ordered list of columns for PostgreSQL's Parse and COPY exchanges.
use std::collections::{HashMap, HashSet};
use std::fmt::Write as _;

use pyo3::exceptions::{PyTypeError, PyValueError};
use pyo3::prelude::*;

/// Quote each component separately; a dot in a component is data, not a separator.
fn push_quoted_identifier(out: &mut String, name: &str) -> PyResult<()> {
    if name.is_empty() || name.contains('\0') {
        return Err(PyValueError::new_err(
            "empty or NUL-containing PostgreSQL identifier",
        ));
    }
    out.push('"');
    for chunk in name.split_inclusive('"') {
        out.push_str(chunk);
        if chunk.ends_with('"') {
            out.push('"');
        }
    }
    out.push('"');
    Ok(())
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
        let mut target = String::new();
        for (pos, part) in parts.into_iter().enumerate() {
            if pos != 0 {
                target.push('.');
            }
            push_quoted_identifier(&mut target, &part)?;
        }
        target.push_str(" (");
        let mut seen = HashSet::with_capacity(columns.len());
        let mut params = String::new();
        for (pos, col) in columns.iter().enumerate() {
            if !seen.insert(col) {
                return Err(PyValueError::new_err(format!(
                    "duplicate target column {col:?}"
                )));
            }
            if pos != 0 {
                target.push(',');
                params.push(',');
            }
            push_quoted_identifier(&mut target, col)?;
            write!(params, "${}", pos.wrapping_add(1)).expect("writing to String");
        }
        target.push(')');
        Ok(Self {
            // COPY accepts explicit identity values even for GENERATED ALWAYS. Match that
            // admission rule in the unexecuted INSERT used to lock and describe the target.
            describe_sql: format!("INSERT INTO {target} OVERRIDING SYSTEM VALUE VALUES ({params})"),
            copy_sql: format!("COPY {target} FROM STDIN (FORMAT binary)"),
            columns,
        })
    }
    fn indices(&self, names: Vec<String>) -> PyResult<Vec<usize>> {
        self.column_indices(names.into_iter())
    }
}
impl CopyTarget {
    pub(super) fn column_indices<K: std::borrow::Borrow<str> + std::hash::Hash + Eq>(
        &self,
        names: impl ExactSizeIterator<Item = K>,
    ) -> PyResult<Vec<usize>> {
        let mut positions = HashMap::with_capacity(names.len());
        for (index, name) in names.enumerate() {
            positions
                .entry(name)
                .and_modify(|slot| *slot = None)
                .or_insert(Some(index));
        }
        self.columns
            .iter()
            .map(|name| match positions.get(name.as_str()) {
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

#[cfg(test)]
mod tests {
    use super::{CopyTarget, Python};

    #[test]
    fn typed_copy_sql_quotes_each_identifier_component() {
        let target = CopyTarget::new(vec!["app.v1".into(), r#"é""t\"#.into()], vec![
            r#""a.b""#.into(),
            "plain".into(),
        ])
        .expect("valid COPY target");
        assert_eq!(
            target.describe_sql,
            r#"INSERT INTO "app.v1"."é""""t\" ("""a.b""","plain") OVERRIDING SYSTEM VALUE VALUES ($1,$2)"#
        );
        assert_eq!(
            target.copy_sql,
            r#"COPY "app.v1"."é""""t\" ("""a.b""","plain") FROM STDIN (FORMAT binary)"#
        );
    }

    #[test]
    fn typed_copy_target_reports_the_first_identifier_error() {
        Python::initialize();
        let invalid = "ValueError: empty or NUL-containing PostgreSQL identifier";
        let duplicate = r#"ValueError: duplicate target column "dup""#;
        for (part, columns, expected) in [
            ("bad\0table", ["dup", "dup", ""], invalid),
            ("table", ["dup", "dup", ""], duplicate),
            ("table", ["", "dup", "dup"], invalid),
        ] {
            let error = CopyTarget::new(vec![part.into()], columns.map(String::from).into())
                .map(drop)
                .expect_err("invalid COPY target accepted");
            assert_eq!(error.to_string(), expected);
        }
    }
}
