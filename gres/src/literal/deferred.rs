//! Splice destination-dependent literals into one already-lexed SQL graph on the calling task.
use std::collections::HashMap;

use pyo3::class::gc::{PyTraverseError, PyVisit};
use pyo3::prelude::*;
use pyo3::sync::PyOnceLock;
use pyo3::types::{PyFloat, PyInt, PyString, PyType};

use super::targets::LiteralTargets;
use crate::catalog::Scalar;
use crate::failure::Failure;
use crate::pgvector::SparseVector;
use crate::rows::Codec;
use crate::rows::bits::BitString;
use crate::rows::hstore::Hstore;
use crate::rows::tid::Tid;
use crate::temporal::interval::Interval;

/// Capture the selected opaque payload at admission. Its SQL is never supplied by the carrier.
pub(crate) enum Input {
    Native(Py<PyAny>),
    Labelled {
        name: (String, String),
        text: String,
    },
}
/// Whether `value` is a `PgValue`, whose payload follows its declared type rather than a
/// built-in conversion.
pub(crate) fn is_carrier(value: &Bound<'_, PyAny>) -> PyResult<bool> {
    static CARRIER: PyOnceLock<Py<PyType>> = PyOnceLock::new();
    value.is_instance(CARRIER.import(value.py(), "gres._pgvalue", "PgValue")?)
}
impl Input {
    pub(crate) fn admit(value: Bound<'_, PyAny>) -> PyResult<Self> {
        if is_carrier(&value)? {
            let name = value
                .getattr(pyo3::intern!(value.py(), "type"))?
                .getattr(pyo3::intern!(value.py(), "parts"))?
                .extract()?;
            let payload = value.getattr(pyo3::intern!(value.py(), "data"))?;
            let text = payload
                .cast::<PyString>()
                .map_err(|_| {
                    super::encoding("binary PgValue cannot be expressed as a SQL literal")
                })?
                .to_str()?
                .to_owned();
            return Ok(Self::Labelled { name, text });
        }
        Ok(Self::Native(value.unbind()))
    }
}
/// SQL-selected destinations and carrier-selected extension members have different lookup rules.
#[derive(Clone, PartialEq, Eq, Hash)]
pub(crate) enum Destination {
    Expression(String),
    Embedding(&'static str),
}
pub(crate) struct Hole {
    pub(crate) at: usize,
    pub(crate) destination: Destination,
    pub(crate) value: Input,
}
#[derive(IntoPyObject)]
pub(crate) enum Rendered {
    #[pyo3(transparent)]
    Text(String),
    #[pyo3(transparent)]
    Pending(Deferred),
}
#[pyclass(frozen, module = "gres._lib")]
pub(crate) struct Deferred {
    text: String,
    pub(crate) types: std::sync::Arc<[(Destination, bool)]>,
    values: Vec<(usize, usize, Input)>,
}
impl Rendered {
    pub(crate) fn new(text: String, holes: Vec<Hole>, adapt_literals: bool) -> Self {
        if holes.is_empty() {
            return Self::Text(text);
        }
        let mut slots = HashMap::new();
        let mut types = Vec::new();
        let mut values = Vec::with_capacity(holes.len());
        for h in holes {
            let index = *slots.entry(h.destination).or_insert_with_key(|name| {
                types.push((name.clone(), adapt_literals));
                types.len().wrapping_sub(1)
            });
            if matches!(h.value, Input::Labelled { .. }) {
                types.get_mut(index).expect("admitted index").1 = true;
            }
            values.push((h.at, index, h.value));
        }
        Self::Pending(Deferred {
            text,
            types: types.into(),
            values,
        })
    }
}
/// These tokens have the same meaning independently of the selected native codec. PostgreSQL
/// applies the explicit cast, constraints and modifiers. Complex values need the actual type.
pub(crate) fn simple(value: &Bound<'_, PyAny>) -> bool {
    value.is_none() || value.is_instance_of::<PyInt>() || value.is_instance_of::<PyString>()
}
#[pymethods]
impl Deferred {
    #[expect(clippy::same_name_method, reason = "PyO3 garbage collector slot")]
    fn __traverse__(&self, visit: PyVisit<'_>) -> Result<(), PyTraverseError> {
        for (_, _, input) in &self.values {
            if let Input::Native(value) = input {
                visit.call(value)?;
            }
        }
        Ok(())
    }
    /// The destinations of unlabelled inputs, once each. Already-labelled values bypass application callbacks.
    fn inputs(&self, targets: &LiteralTargets) -> PyResult<Vec<crate::catalog::Entry>> {
        let mut seen = std::collections::HashSet::new();
        let mut entries = Vec::new();
        for (_, index, input) in &self.values {
            if let Input::Native(_) = input {
                let oid = targets
                    .get(*index)
                    .ok_or_else(|| super::encoding("missing literal destination"))?
                    .declared;
                if seen.insert(oid)
                    && let Some(entry) = targets.destinations.get(&oid)
                {
                    entries.push(entry.clone());
                }
            }
        }
        Ok(entries)
    }
    #[pyo3(signature=(targets,encoders=None,transforms=None))]
    fn render(
        &self,
        py: Python<'_>,
        targets: &LiteralTargets,
        encoders: Option<&Bound<'_, pyo3::types::PyDict>>,
        transforms: Option<&Bound<'_, pyo3::types::PyDict>>,
    ) -> PyResult<(String, super::LiteralChecks)> {
        if self.types != targets.types {
            return Err(
                Failure::Shape("literal destinations do not match query").python(false, false)
            );
        }
        let mut out = String::with_capacity(self.text.len());
        let mut rest = self.text.as_str();
        let mut previous = 0;
        let mut array_nulls = false;
        for (ordinal, (at, index, value)) in self.values.iter().enumerate() {
            let (before, after) = rest.split_at(at.wrapping_sub(previous));
            out.push_str(before);
            let ty = targets.get(*index).expect("admitted type index");
            rest = after;
            previous = *at;
            let mut write_value = || -> PyResult<()> {
                let lowered;
                let value = if let Input::Native(v) = value
                    && let Some(map) = transforms
                    && let Some(f) = map.get_item(ty.declared)?
                {
                    lowered = Input::admit(f.call1((v.bind(py),))?)?;
                    &lowered
                } else {
                    value
                };
                let value = match value {
                    Input::Native(v) => v.bind(py),
                    Input::Labelled { name, text } => {
                        if targets.destinations.get(&ty.declared).map(|e| &e.parts) != Some(name) {
                            return Err(super::encoding(
                                "PgValue type does not match the declared literal destination",
                            ));
                        }
                        super::quoted(py, &mut out, text)?;
                        return Ok(());
                    },
                };
                if value.is_none() {
                    super::write(&mut out, value, true)?;
                    return Ok(());
                }
                if let Some(encoders) = encoders
                    && let Some(encode) = encoders.get_item(ty.declared)?
                {
                    let converted = encode.call1((value,))?;
                    let (text, nulls): (pyo3::pybacked::PyBackedStr, bool) = converted.extract()?;
                    super::quoted(py, &mut out, &text)?;
                    array_nulls |= nulls;
                    return Ok(());
                }
                if simple(value) {
                    super::write(&mut out, value, true)?;
                    return Ok(());
                }
                if let Some(element) = targets.arrays.get(&ty.base) {
                    array_nulls |= super::arrays::write(&mut out, value, element)?;
                    return Ok(());
                }
                match targets
                    .destinations
                    .get(&ty.declared)
                    .and_then(|e| e.scalar)
                    .and_then(Scalar::codec)
                    .or_else(|| Codec::from_oid(ty.base))
                {
                    Some(Codec::Sparse) => {
                        super::quoted(py, &mut out, &SparseVector::bind(value)?.to_string())?;
                    },
                    Some(Codec::Dense(k)) => {
                        super::quoted(py, &mut out, &k.bind(value)?.to_string())?;
                    },
                    Some(Codec::Hstore) => {
                        let mut text = String::new();
                        Hstore::bind(value)?.text(&mut text);
                        super::quoted(py, &mut out, &text)?;
                    },
                    Some(Codec::BoundingBox(kind)) => {
                        let mut text = String::new();
                        kind.bind(value)?.text(&mut text);
                        super::quoted(py, &mut out, &text)?;
                    },
                    Some(codec) if codec.json_document() => {
                        crate::json::with_document(value, |text| {
                            super::quoted(py, &mut out, &text)
                        })??;
                    },
                    Some(Codec::Mac(kind)) => {
                        let bytes = crate::bytea::snapshot(value)?;
                        kind.check_input(&bytes)
                            .map_err(|e| e.python(false, false))?;
                        out.push('\'');
                        super::hex(&mut out, &bytes);
                        out.push('\'');
                    },
                    Some(Codec::Bytea) => {
                        super::bytes_literal(py, &mut out, &crate::bytea::snapshot(value)?, true);
                    },
                    Some(Codec::Numeric) => {
                        let n = crate::numeric::DecimalText::extract(value, true)?.ok_or_else(
                            || super::encoding("numeric literal requires Decimal or int"),
                        )?;
                        crate::numeric::literal(&mut out, &n, true);
                    },
                    Some(Codec::Float4 | Codec::Float8) if value.is_instance_of::<PyFloat>() => {
                        super::write(&mut out, value, true)?;
                    },
                    Some(Codec::Interval) => {
                        let v = Interval::extract(value, true)?.ok_or_else(|| {
                            super::encoding(
                                "interval literal requires Interval, timedelta or Infinity",
                            )
                        })?;
                        super::quoted(py, &mut out, &v.to_string())?;
                    },
                    Some(Codec::Timestamp(kind)) => {
                        super::quoted(py, &mut out, &kind.bind(value)?.to_string())?;
                    },
                    Some(Codec::Bits) => {
                        super::quoted(py, &mut out, &BitString::bind(value)?.to_string())?;
                    },
                    Some(Codec::Network(kind)) => {
                        super::quoted(py, &mut out, &kind.bind(value)?.to_string())?;
                    },
                    Some(Codec::Time(clock)) => {
                        super::quoted(py, &mut out, &clock.bind(value)?.to_string())?;
                    },
                    Some(Codec::Date) => {
                        let d = crate::temporal::Date::extract(value, true)?.ok_or_else(|| {
                            super::encoding("date literal requires date, PgDate or Infinity")
                        })?;
                        super::quoted(py, &mut out, &d.to_string())?;
                    },
                    Some(Codec::Vector(k)) => {
                        super::quoted(py, &mut out, &k.bind(value)?.to_string())?;
                    },
                    Some(Codec::Geometry(k)) => {
                        super::quoted(py, &mut out, &k.bind(value)?.to_string())?;
                    },
                    Some(Codec::Tid) => {
                        super::quoted(py, &mut out, &Tid::bind(value)?.to_string())?;
                    },
                    Some(Codec::Uuid) => {
                        let id = crate::rows::extract_uuid(value)?
                            .ok_or_else(|| super::encoding("uuid literal requires UUID"))?;
                        super::quoted(py, &mut out, &id.to_string())?;
                    },
                    _ => {
                        return Err(super::encoding(
                            "no compatible literal encoder for the destination type",
                        ));
                    },
                }
                Ok(())
            };
            write_value().map_err(|e| {
                crate::failure::label_input(e, py, |_| {
                    Ok(format!("deferred Literal {}", ordinal.wrapping_add(1)))
                })
            })?;
            if let Destination::Embedding(name) = self.types.get(*index).expect("admitted index").0
            {
                out.push_str("::");
                out.push_str(&targets.embeddings.get(name).expect("resolved member").1);
            }
        }
        out.push_str(rest);
        Ok((out, targets.checks(array_nulls)))
    }
}
