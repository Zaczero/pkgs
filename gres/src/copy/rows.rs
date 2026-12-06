//! Binary COPY of Python records. Each selected value is consumed before requesting the next row.
use bytes::{BufMut as _, BytesMut};
use pyo3::class::gc::{PyTraverseError, PyVisit};
use pyo3::exceptions::{PyAttributeError, PyKeyError};
use pyo3::intern;
use pyo3::prelude::*;
use pyo3::sync::PyOnceLock;
use pyo3::types::{
    PyByteArray, PyBytes, PyDict, PyInt, PyIterator, PyList, PyString, PyTuple, PyType,
};

use super::EncodedBatch;
use crate::failure::{Failure, label_input};
use crate::rows::Codec;
use crate::rows::field::{append_payload, encode_python_binary};

fn error(s: &'static str) -> PyErr {
    Failure::Encoding(s).python(true, false)
}
fn label_row(err: PyErr, py: Python<'_>, index: usize) -> PyErr {
    label_input(err, py, |error| {
        // The server already accepted COPY, even before the first row is sent.
        error.setattr("_dispatch_state", "possibly_sent")?;
        error.setattr("_connection_invalidated", false)?;
        error.setattr("_phase", "encode")?;
        Ok(format!("COPY row {}", index.wrapping_add(1)))
    })
}
struct Column {
    name: Py<PyString>,
    codec: Option<Codec>,
    identity: Py<PyAny>,
    adapt: Option<Py<PyAny>>,
    convert: Option<Py<PyAny>>,
}
/// A bounded group of final wire rows. A single row may exceed the scheduling quantum.
#[pyclass(module = "gres._lib")]
pub(crate) struct RowEncoder {
    columns: Vec<Column>,
    arity: i16,
    row_index: usize,
    max_value_bytes: Option<u32>,
    carrier: Py<PyType>,
    native_carrier: bool,
    bytes: BytesMut,
    numeric: (String, Vec<u8>),
}
type FieldSpec<'py> = (
    Py<PyString>,
    PyRef<'py, crate::catalog::Entry>,
    Py<PyAny>,
    Option<Py<PyAny>>,
    Option<Py<PyAny>>,
);
#[pymethods]
impl RowEncoder {
    // Encoding mutates only native scratch. The invoking Python call keeps the encoder
    // alive if an adapter triggers collection while PyO3 holds its mutable borrow.
    #[expect(clippy::same_name_method, reason = "PyO3 garbage collector slot")]
    fn __traverse__(&self, visit: PyVisit<'_>) -> Result<(), PyTraverseError> {
        visit.call(&self.carrier)?;
        for col in &self.columns {
            visit.call(&col.name)?;
            visit.call(&col.identity)?;
            visit.call(&col.adapt)?;
            visit.call(&col.convert)?;
        }
        Ok(())
    }
    #[new]
    fn new(
        py: Python<'_>,
        columns: Vec<FieldSpec<'_>>,
        carrier: Py<PyType>,
        max_value_bytes: Option<u32>,
    ) -> PyResult<Self> {
        static PG_VALUE: PyOnceLock<Py<PyType>> = PyOnceLock::new();
        let arity = i16::try_from(columns.len()).map_err(|_| {
            Failure::Encoding("COPY row exceeds wire column count").python(false, false)
        })?;
        let native_carrier =
            carrier
                .bind(py)
                .is(PG_VALUE.import(py, "gres._pgvalue", "PgValue")?);
        Ok(Self {
            columns: columns
                .into_iter()
                .map(|(name, oid, identity, adapt, convert)| Column {
                    name,
                    codec: oid.scalar.and_then(crate::catalog::Scalar::codec),
                    identity,
                    adapt,
                    convert,
                })
                .collect(),
            arity,
            row_index: 0,
            max_value_bytes,
            carrier,
            native_carrier,
            bytes: BytesMut::new(),
            numeric: Default::default(),
        })
    }
    /// Encode one async-produced row and indicate whether to flush before the next pull.
    fn push(&mut self, row: &Bound<'_, PyAny>) -> PyResult<bool> {
        self.encode(row)
            .map_err(|err| label_row(err, row.py(), self.row_index))?;
        self.row_index = self.row_index.wrapping_add(1);
        Ok(self.bytes.len() >= 256 * 1024)
    }
    /// Consume synchronous Python producers on the calling task. Network backpressure limits read-ahead.
    fn next_block(&mut self, source: &Bound<'_, PyIterator>) -> PyResult<Option<EncodedBatch>> {
        let start = std::time::Instant::now();
        let mut iter = source.clone();
        let mut index = self.row_index;
        let end = index.wrapping_add(8192);
        while index != end {
            let Some(row) = iter.next().transpose()? else {
                break;
            };
            self.encode(&row)
                .map_err(|err| label_row(err, row.py(), index))?;
            index = index.wrapping_add(1);
            if self.bytes.len() >= 256 * 1024
                || start.elapsed() >= std::time::Duration::from_millis(2)
            {
                break;
            }
        }
        self.row_index = index;
        Ok(self.take())
    }
    fn take(&mut self) -> Option<EncodedBatch> {
        (!self.bytes.is_empty())
            .then(|| EncodedBatch::single(std::mem::take(&mut self.bytes).into()))
    }
}
impl RowEncoder {
    fn encode(&mut self, row: &Bound<'_, PyAny>) -> PyResult<()> {
        enum Shape<'a, 'py> {
            Tuple(&'a Bound<'py, PyTuple>),
            List(&'a Bound<'py, PyList>),
            Dict(&'a Bound<'py, PyDict>),
            Position,
            Key,
            Attribute,
        }
        static MAPPING: PyOnceLock<Py<PyType>> = PyOnceLock::new();
        static SEQUENCE: PyOnceLock<Py<PyType>> = PyOnceLock::new();
        let py = row.py();
        // Plain tuples and sequences match the selected columns by position. Records with
        // field names, such as NamedTuples, dataclasses, attrs classes, pydantic models and
        // msgspec structs, match by name, so their field order cannot swap columns.
        let shape = if let Ok(tuple) = row.cast_exact::<PyTuple>() {
            Shape::Tuple(tuple)
        } else if let Ok(list) = row.cast_exact::<PyList>() {
            Shape::List(list)
        } else if let Ok(dict) = row.cast_exact::<PyDict>() {
            Shape::Dict(dict)
        } else if row.is_instance_of::<PyList>() {
            Shape::Position
        } else if row.is_instance_of::<PyTuple>() {
            if row.get_type().hasattr(intern!(py, "_fields"))? {
                Shape::Attribute
            } else {
                Shape::Position
            }
        } else if row.is_instance_of::<PyDict>()
            || row.is_instance(MAPPING.import(py, "collections.abc", "Mapping")?)?
        {
            Shape::Key
        } else if row.is_instance_of::<PyString>()
            || row.is_instance_of::<PyBytes>()
            || row.is_instance_of::<PyByteArray>()
            || row.is_instance_of::<PyType>()
        {
            return Err(error(
                "expected a sequence of values, mapping, or record with named fields",
            ));
        } else if crate::value_protocol::is_sequence_value(row) {
            return Err(error(
                "a vector, bit string, path or polygon fills one COPY field; write (value,) for a one-column row",
            ));
        } else if row.is_instance(SEQUENCE.import(py, "collections.abc", "Sequence")?)? {
            Shape::Position
        } else {
            Shape::Attribute
        };
        let length = match shape {
            Shape::Tuple(row) => Some(row.len()),
            Shape::List(row) => Some(row.len()),
            Shape::Position => Some(row.len()?),
            Shape::Dict(_) | Shape::Key | Shape::Attribute => None,
        };
        if let Some(n) = length.filter(|&n| n != self.columns.len()) {
            let err = error("positional COPY row does not match the selected columns");
            err.value(py).setattr(
                "args",
                (format!(
                    "expected {} values, received {n}",
                    self.columns.len()
                ),),
            )?;
            return Err(err);
        }
        self.bytes.put_i16(self.arity);
        for (i, col) in self.columns.iter().enumerate() {
            let key = col.name.bind(py);
            let mut write = || -> PyResult<()> {
                let mut owned = None;
                let borrowed;
                let value = if let Shape::Tuple(tuple) = shape {
                    borrowed = tuple.get_borrowed_item(i)?;
                    &*borrowed
                } else {
                    owned.insert(match shape {
                    Shape::Tuple(_) => unreachable!(),
                    Shape::List(list) => list.get_item(i)?,
                    Shape::Dict(dict) => dict
                        .get_item(key)?
                        .ok_or_else(|| error("expected a mapping key for the selected column"))?,
                    Shape::Position => row.get_item(i)?,
                    Shape::Key => row.get_item(key).map_err(|err| {
                        if err.is_instance_of::<PyKeyError>(py) {
                            error("expected a mapping key for the selected column")
                        } else { err }
                    })?,
                    Shape::Attribute => match row.getattr(key) {
                        Ok(value) => value,
                        Err(e) if e.is_instance_of::<PyAttributeError>(py) => {
                            let err = error("expected a record attribute for the selected column");
                            err.value(py).setattr("args", (format!("no field {}; expected a record attribute for the selected column", key.repr()?),))?;
                            return Err(err);
                        },
                        Err(e) => return Err(e),
                    },
                })
                };
                if value.is_none() {
                    self.bytes.put_i32(-1);
                    return Ok(());
                }
                let carrier = self.carrier.bind(py);
                // An exact Python int cannot be an instance of the canonical PgValue class.
                // Custom carriers (including private test providers) still get their instance check.
                let mut qualified = !(self.native_carrier && value.is_exact_instance_of::<PyInt>())
                    && value.is_instance(carrier)?;
                let adapted;
                let value = if !qualified && let Some(adapt) = &col.adapt {
                    adapted = adapt.bind(py).call1((value,))?;
                    drop(owned);
                    if adapted.is_none() {
                        self.bytes.put_i32(-1);
                        return Ok(());
                    }
                    qualified = adapted.is_instance(carrier)?;
                    &adapted
                } else {
                    value
                };
                let pos = self.bytes.len();
                self.bytes.put_i32(0);
                let start = self.bytes.len();
                if qualified {
                    if !value
                        .getattr(intern!(py, "type"))?
                        .eq(col.identity.bind(py))?
                    {
                        return Err(error("PgValue does not match the COPY destination type"));
                    }
                    let data = value.getattr(intern!(py, "data"))?;
                    let payload = data
                        .cast::<PyBytes>()
                        .map_err(|_| error("binary COPY requires binary PgValue data"))?
                        .as_bytes();
                    append_payload(&mut self.bytes, [payload], self.max_value_bytes)
                        .map_err(|e| e.python(true, false))?;
                } else if let Some(convert) = &col.convert {
                    let wire = convert.bind(py).call1((value,))?;
                    append_payload(
                        &mut self.bytes,
                        [wire.cast::<PyBytes>()?.as_bytes()],
                        self.max_value_bytes,
                    )
                    .map_err(|e| e.python(true, false))?;
                } else if let Some(codec) = col.codec {
                    encode_python_binary(
                        codec,
                        value,
                        &mut self.bytes,
                        self.max_value_bytes,
                        &mut self.numeric,
                        true,
                    )?;
                } else {
                    return Err(error(
                        "COPY destination requires a qualified binary PgValue",
                    ));
                }
                let len = self.bytes.len().wrapping_sub(start);
                if self.max_value_bytes.is_some_and(|n| len > n as usize) {
                    return Err(error("COPY field exceeds max_value_bytes"));
                }
                let n = i32::try_from(len)
                    .map_err(|_| error("COPY field exceeds the wire length limit"))?;
                self.bytes
                    .get_mut(pos..start)
                    .expect("reserved field length")
                    .copy_from_slice(&n.to_be_bytes());
                Ok(())
            };
            write().map_err(|err| {
                label_input(err, py, |error| {
                    error.setattr("_column_name", key)?;
                    error.setattr("_column_index", i)?;
                    Ok(format!("column {}", key.repr()?))
                })
            })?;
        }
        Ok(())
    }
}
