//! Text and binary PostgreSQL records. A plan owns the live fields in database order; Python names need not follow constructor order.
pub(crate) mod text;
use bytes::{BufMut as _, BytesMut};
use pyo3::class::gc::{PyTraverseError, PyVisit};
use pyo3::exceptions::{PyAttributeError, PyKeyError, PyTypeError, PyValueError};
use pyo3::prelude::*;
use pyo3::sync::PyOnceLock;
use pyo3::types::{PyBytes, PyDict, PyString, PyTuple, PyType};

use crate::catalog::Entry;
use crate::failure::{Failure, label_input};
use crate::projection::ValueCheck;
use crate::rows::Fields;
use crate::rows::field::{FieldCodec, remaining};

struct Attribute {
    name: Py<PyString>,
    declared: u32,
    finish: Option<Py<PyAny>>,
    codec: FieldCodec,
    adapt: Option<Py<PyAny>>,
    check: Option<Py<ValueCheck>>,
}
type AttributeSpec<'py> = (
    Py<PyString>,
    u32,
    Option<PyRef<'py, Entry>>,
    Option<Py<PyAny>>,
    Option<Py<PyAny>>,
);

enum Factory {
    Dict,
    Explicit(Py<PyAny>),
    Dataclass(Py<PyType>),
}

/// Compile one direction; callbacks transform native values, or bytes when a child plan owns the field.
#[pyclass(frozen, module = "gres._lib")]
pub(crate) struct RecordCodec {
    limit: Option<u32>,
    fields: Vec<Attribute>,
    count: u32,
    binary: bool,
    temporal_exact: bool,
    factory: Factory,
    extract: Option<Py<PyAny>>,
}
#[pymethods]
impl RecordCodec {
    #[expect(clippy::same_name_method, reason = "PyO3 garbage collector slot")]
    fn __traverse__(&self, visit: PyVisit<'_>) -> Result<(), PyTraverseError> {
        match &self.factory {
            Factory::Dict => (),
            Factory::Explicit(f) => visit.call(f)?,
            Factory::Dataclass(f) => visit.call(f)?,
        }
        visit.call(&self.extract)?;
        for field in &self.fields {
            visit.call(&field.name)?;
            visit.call(&field.adapt)?;
            visit.call(&field.finish)?;
            visit.call(&field.check)?;
        }
        Ok(())
    }
    #[new]
    #[pyo3(signature=(fields,factory=None,extract=None,binary=true,temporal_exact=false,limit=None,*,dataclass=None,checks=None))]
    fn new(
        fields: Vec<AttributeSpec<'_>>,
        factory: Option<Py<PyAny>>,
        extract: Option<Py<PyAny>>,
        binary: bool,
        temporal_exact: bool,
        limit: Option<u32>,
        dataclass: Option<Py<PyType>>,
        checks: Option<Vec<Option<Py<ValueCheck>>>>,
    ) -> PyResult<Self> {
        let factory = match (factory, dataclass) {
            (None, None) => Factory::Dict,
            (Some(f), None) => Factory::Explicit(f),
            (None, Some(cls)) => Factory::Dataclass(cls),
            (Some(_), Some(_)) => {
                return Err(PyValueError::new_err("record cannot have two factories"));
            },
        };
        if checks.as_ref().is_some_and(|c| c.len() != fields.len()) {
            return Err(PyValueError::new_err(
                "record checks do not match its fields",
            ));
        }
        let mut checks = checks.into_iter().flatten();
        let count = u32::try_from(fields.len())
            .map_err(|_| Failure::Encoding("too many composite attributes").python(false, false))?;
        let fields = fields
            .into_iter()
            .map(|(name, declared, storage, adapt, finish)| {
                Ok(Attribute {
                    name,
                    declared,
                    finish,
                    codec: FieldCodec::compile(storage)?,
                    adapt,
                    check: checks.next().flatten(),
                })
            })
            .collect::<PyResult<_>>()?;
        Ok(Self {
            limit,
            fields,
            count,
            binary,
            temporal_exact,
            factory,
            extract,
        })
    }
    fn decode<'py>(&self, py: Python<'py>, payload: &[u8]) -> PyResult<Bound<'py, PyAny>> {
        let bad = |e: Failure| e.python(true, true);
        let mut fields = Fields(payload);
        let mut record_text = if self.binary {
            if fields.oid().map_err(bad)? != self.count {
                return Err(Failure::Decoding("composite field count changed").python(true, false));
            }
            None
        } else {
            Some(text::Fields::new(payload).map_err(bad)?)
        };
        let result = PyDict::new(py);
        for (i, field) in self.fields.iter().enumerate() {
            let bytes = if let Some(reader) = &mut record_text {
                reader
                    .next(i.wrapping_add(1) == self.fields.len())
                    .map_err(bad)?
            } else {
                if fields.oid().map_err(bad)? != field.declared {
                    return Err(
                        Failure::Decoding("composite field type changed").python(true, false)
                    );
                }
                fields.value().map_err(bad)?
            };
            let value = if let Some(bytes) = bytes {
                let v = field
                    .codec
                    .decode(py, bytes, self.binary, self.temporal_exact)?;
                if let Some(f) = &field.adapt {
                    f.bind(py).call1((v,))?
                } else {
                    v
                }
            } else {
                py.None().into_bound(py)
            };
            // Adapters skip SQL NULL; target checks must still see it.
            let value = match &field.check {
                Some(check) => check.get().apply(value)?,
                None => value,
            };
            result.set_item(field.name.bind(py), value)?;
        }
        if let Some(reader) = record_text {
            reader.finish().map_err(bad)?;
        } else {
            fields.finish().map_err(bad)?;
        }
        match &self.factory {
            Factory::Dict => Ok(result.into_any()),
            Factory::Explicit(factory) => factory.bind(py).call((), Some(&result)),
            Factory::Dataclass(cls) => {
                let cls = cls.bind(py);
                let value = cls.call((), Some(&result)).map_err(|cause| {
                    if cause.is_instance_of::<PyTypeError>(py)
                        || cause.is_instance_of::<PyValueError>(py)
                    {
                        let error = Failure::Decoding(
                            "dataclass constructor rejected the composite attributes",
                        )
                        .python(true, false);
                        error.set_cause(py, Some(cause));
                        error
                    } else {
                        cause
                    }
                })?;
                if value.is_instance(cls)? {
                    Ok(value)
                } else {
                    Err(
                        Failure::Decoding("dataclass constructor returned a different type")
                            .python(true, false),
                    )
                }
            },
        }
    }
    fn encode<'py>(&self, value: &Bound<'py, PyAny>) -> PyResult<Bound<'py, PyBytes>> {
        let py = value.py();
        let (value, mapping) = self.source(value)?;
        let mut out = BytesMut::new();
        if self.binary {
            out.put_u32(self.count);
        } else {
            out.put_u8(b'(');
        }
        let mut scratch = Default::default();
        let mut field_text = String::new();
        for (i, f) in self.fields.iter().enumerate() {
            if self.binary {
                out.put_u32(f.declared);
            } else if i != 0 {
                out.put_u8(b',');
            }
            remaining(self.limit, out.len())?;
            let v = f.input(&value, mapping)?;
            if v.is_none() {
                if self.binary {
                    out.put_i32(-1);
                }
                continue;
            }
            if !self.binary {
                let text = f
                    .codec
                    .text(&v, &mut field_text)
                    .map_err(|e| f.label(py, e))?;
                text::quoted(&mut out, text, self.limit).map_err(|e| f.label(py, e))?;
                continue;
            }
            let at = out.len();
            out.put_i32(0);
            let start = out.len();
            let available = remaining(self.limit, start)?;
            f.codec
                .binary(&v, &mut out, &mut scratch, available)
                .map_err(|e| f.label(py, e))?;
            let n = field_length(out.len().wrapping_sub(start)).map_err(|e| f.label(py, e))?;
            out.get_mut(at..start)
                .expect("reserved length")
                .copy_from_slice(&n.to_be_bytes());
        }
        if !self.binary {
            out.put_u8(b')');
        }
        remaining(self.limit, out.len())?;
        Ok(PyBytes::new(py, &out))
    }

    /// Freeze ordinary fields to their wire payload; a spatial child instead supplies owned input for finalization.
    fn capture<'py>(&self, value: &Bound<'py, PyAny>) -> PyResult<Bound<'py, PyTuple>> {
        let py = value.py();
        let (value, mapping) = self.source(value)?;
        let mut cells = Vec::with_capacity(self.fields.len());
        let mut buf = BytesMut::new();
        let mut scratch = Default::default();
        for f in &self.fields {
            let v = f.input(&value, mapping)?;
            cells.push(
                if f.finish.is_some()
                    || v.is_none()
                    || (f.codec.bytes() && v.is_exact_instance_of::<PyBytes>())
                {
                    v
                } else {
                    buf.clear();
                    f.codec
                        .binary(&v, &mut buf, &mut scratch, self.limit)
                        .map_err(|e| f.label(py, e))?;
                    PyBytes::new(py, &buf).into_any()
                },
            );
        }
        PyTuple::new(py, cells)
    }

    /// Frame an owned capture. Only driver spatial conversions, never application extractors, run here.
    fn finish<'py>(
        &self,
        plan: &Bound<'py, PyAny>,
        cells: &Bound<'py, PyTuple>,
    ) -> PyResult<Bound<'py, PyBytes>> {
        if cells.len() != self.fields.len() {
            return Err(
                Failure::Encoding("record capture has wrong field count").python(false, false)
            );
        }
        let mut out = BytesMut::new();
        out.put_u32(self.count);
        for (f, v) in self.fields.iter().zip(cells.iter()) {
            out.put_u32(f.declared);
            if v.is_none() {
                out.put_i32(-1);
                continue;
            }
            let v = if let Some(finish) = &f.finish {
                finish
                    .bind(plan.py())
                    .call1((plan, v))
                    .map_err(|e| f.label(plan.py(), e))?
            } else {
                v
            };
            let b = v.cast::<PyBytes>()?.as_bytes();
            out.put_i32(field_length(b.len())?);
            remaining(self.limit, out.len().saturating_add(b.len()))?;
            out.extend_from_slice(b);
        }
        remaining(self.limit, out.len())?;
        Ok(PyBytes::new(plan.py(), &out))
    }
}

fn field_length(n: usize) -> PyResult<i32> {
    i32::try_from(n)
        .map_err(|_| Failure::Encoding("record attribute exceeds wire length").python(false, false))
}

impl RecordCodec {
    fn source<'py>(&self, value: &Bound<'py, PyAny>) -> PyResult<(Bound<'py, PyAny>, bool)> {
        static MAPPING: PyOnceLock<Py<PyType>> = PyOnceLock::new();
        let py = value.py();
        let value = if let Some(f) = &self.extract {
            f.bind(py).call1((value,))?
        } else {
            value.clone()
        };
        let mapping = value.is_instance_of::<PyDict>()
            || value.is_instance(MAPPING.import(py, "collections.abc", "Mapping")?)?;
        Ok((value, mapping))
    }
}
impl Attribute {
    fn label(&self, py: Python<'_>, err: PyErr) -> PyErr {
        label_input(err, py, |_| {
            Ok(format!("composite field {}", self.name.bind(py).repr()?))
        })
    }
    fn input<'py>(&self, value: &Bound<'py, PyAny>, mapping: bool) -> PyResult<Bound<'py, PyAny>> {
        let py = value.py();
        let key = self.name.bind(py);
        let v = if mapping {
            value.get_item(key).map_err(|e| {
                if e.is_instance_of::<PyKeyError>(py) {
                    self.label(
                        py,
                        Failure::Encoding("expected a mapping key for the field")
                            .python(false, false),
                    )
                } else {
                    e
                }
            })?
        } else {
            value.getattr(key).map_err(|e| {
                if e.is_instance_of::<PyAttributeError>(py) {
                    self.label(
                        py,
                        Failure::Encoding(
                            "expected a named attribute, or a mapping with the field as a key",
                        )
                        .python(false, false),
                    )
                } else {
                    e
                }
            })?
        };
        if let Some(adapt) = &self.adapt
            && !v.is_none()
        {
            adapt.bind(py).call1((v,)).map_err(|e| self.label(py, e))
        } else {
            Ok(v)
        }
    }
}
