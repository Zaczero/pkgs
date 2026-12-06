//! Admit Arrow storage against selected SQL destinations and write binary COPY fields without Python cells.
mod arrays;
mod fixed;
mod plan;
mod ranges;
use std::fmt::{Display, Write as _};

use arrow_array::{
    Array as _, ArrayRef, BinaryArray, BinaryViewArray, BooleanArray, Date32Array, Decimal32Array,
    Decimal64Array, Decimal128Array, Decimal256Array, FixedSizeBinaryArray, Float32Array,
    Float64Array, Int8Array, Int16Array, Int32Array, Int64Array, IntervalMonthDayNanoArray,
    LargeBinaryArray, LargeStringArray, StringArray, StringViewArray, StructArray,
    Time64MicrosecondArray, TimestampMicrosecondArray, UInt8Array, UInt16Array, UInt32Array,
    UInt64Array,
};
use arrow_schema::{Field, Fields, Schema};
use plan::ColumnPlan;
use pyo3::exceptions::PyValueError;
use pyo3::prelude::*;
use pyo3::types::PyCapsule;

use super::CopyTarget;
use crate::columnar::interop::{take_column, take_schema};
use crate::columnar::records::{Kind, RecordTypes};
use crate::columnar::{
    bits, catalog_vectors, dates, embeddings, geometric, hstore, intervals, networks,
    sparse_vectors, tids, times, timestamps,
};
use crate::failure::Failure;
use crate::rows::{Codec, xml};
use crate::temporal::time::PgTime;

/// Borrowed columns retain any slice offsets through the Arrow array's own accessors.
enum Input<'a> {
    Record(Vec<(u32, Column<'a>)>),
    Range(Box<ranges::RangeInput<'a>>),
    Multi(Box<ranges::MultiInput<'a>>),
    Array(Box<arrays::ArrayInput<'a>>),
    Bool(&'a BooleanArray),
    Timestamp(&'a TimestampMicrosecondArray),
    ExactStamp(timestamps::Reader<'a>),
    Network(networks::Reader<'a>),
    Bits(bits::Reader<'a>),
    Geometry(geometric::Reader<'a>),
    Tid(tids::Reader<'a>),
    Hstore(hstore::Reader<'a>),
    Dense(embeddings::Reader<'a>),
    Sparse(sparse_vectors::Reader<'a>),
    CatalogVector(catalog_vectors::Reader<'a>),
    Time(&'a Time64MicrosecondArray),
    ExactTime(&'a Int64Array),
    ZonedTime(times::ZonedReader<'a>),
    Date(&'a Date32Array),
    ExactDate(dates::Reader<'a>),
    Interval(intervals::Reader<'a>),
    NanoInterval(&'a IntervalMonthDayNanoArray),
    D32(&'a Decimal32Array),
    D64(&'a Decimal64Array),
    D128(&'a Decimal128Array),
    D256(&'a Decimal256Array),

    I8(&'a Int8Array),
    U8(&'a UInt8Array),
    U16(&'a UInt16Array),
    U32(&'a UInt32Array),
    U64(&'a UInt64Array),
    I16(&'a Int16Array),
    I32(&'a Int32Array),
    I64(&'a Int64Array),
    F32(&'a Float32Array),
    F64(&'a Float64Array),
    Text(&'a StringArray),
    LongText(&'a LargeStringArray),
    TextView(&'a StringViewArray),
    Bytes(&'a BinaryArray),
    LongBytes(&'a LargeBinaryArray),
    ByteView(&'a BinaryViewArray),
    Fixed(&'a FixedSizeBinaryArray),
}
struct Column<'a> {
    array: &'a ArrayRef,
    input: Input<'a>,
    codec: Codec,
    family: Option<&'a str>,
}
fn error(msg: &'static str) -> PyErr {
    Failure::Encoding(msg).python(false, false)
}
/// A stable wire snapshot of the selected fields. No foreign buffer or callback leaves admission.
/// Chunk boundaries are independent of COPY rows and fields, including oversized single values.
#[derive(Default)]
struct WireChunks {
    chunks: Vec<Vec<u8>>,
    /// Capacity of each new chunk: the batch's estimated size, at most one chunk target.
    reserve: usize,
    /// Remaining bytes of the outer SQL field, including its four-byte length prefix.
    remaining: Option<usize>,
    exceeded: bool,
}
impl WireChunks {
    /// Write a nested binary field directly into final chunks; publish its length after the children.
    fn nested_field(&mut self, write: impl FnOnce(&mut Self) -> PyResult<()>) -> PyResult<()> {
        let width = size_of::<i32>();
        if !self.charge(width) {
            return Err(error("COPY field exceeds max_value_bytes"));
        }
        if self
            .chunks
            .last()
            .is_none_or(|chunk| Self::TARGET.wrapping_sub(chunk.len()) < width)
        {
            self.chunks.push(Vec::with_capacity(self.reserve));
        }
        let index = self.chunks.len().wrapping_sub(1);
        let chunk = self.chunks.last_mut().expect("length chunk");
        let at = chunk.len();
        chunk.extend_from_slice(&[0; 4]);
        let payload_start = chunk.len();
        write(self)?;
        let chunks = self.chunks.get_mut(index..).expect("length chunk retained");
        let size = chunks
            .iter()
            .map(Vec::len)
            .sum::<usize>()
            .wrapping_sub(payload_start);
        let n =
            i32::try_from(size).map_err(|_| error("COPY field exceeds the wire length limit"))?;
        chunks
            .first_mut()
            .and_then(|c| c.get_mut(at..payload_start))
            .expect("reserved length")
            .copy_from_slice(&n.to_be_bytes());
        Ok(())
    }
    const TARGET: usize = 256 * 1024;
    /// The chunk that takes `n` more bytes without crossing the chunk target; `n` is far below it.
    fn tail(&mut self, n: usize) -> &mut Vec<u8> {
        match self.chunks.last_mut() {
            Some(chunk) if Self::TARGET.saturating_sub(chunk.len()) >= n => chunk,
            _ => self.chunks.push_mut(Vec::with_capacity(self.reserve)),
        }
    }
    const fn charge(&mut self, n: usize) -> bool {
        if let Some(left) = &mut self.remaining {
            if let Some(rest) = left.checked_sub(n) {
                *left = rest;
            } else {
                self.exceeded = true;
                return false;
            }
        }
        !self.exceeded
    }
    fn append(&mut self, mut value: &[u8]) {
        if !self.charge(value.len()) {
            return;
        }
        while !value.is_empty() {
            let out = match self.chunks.last_mut() {
                Some(out) if out.len() < Self::TARGET => out,
                _ => self.chunks.push_mut(Vec::with_capacity(self.reserve)),
            };
            let (part, rest) =
                value.split_at(value.len().min(Self::TARGET.wrapping_sub(out.len())));
            out.extend_from_slice(part);
            value = rest;
        }
    }
}
/// Single-use handoff to the session; its buffers move rather than being copied into Python bytes.
#[pyclass(module = "gres._lib")]
pub(crate) struct EncodedBatch(Option<Vec<Vec<u8>>>);
impl EncodedBatch {
    pub(super) fn single(bytes: Vec<u8>) -> Self {
        Self(Some(vec![bytes]))
    }
    pub(super) fn take(&mut self) -> PyResult<Vec<Vec<u8>>> {
        self.0
            .take()
            .ok_or_else(|| PyValueError::new_err("COPY batch already sent"))
    }
}
fn bytes(out: &mut WireChunks, value: &[u8]) -> PyResult<()> {
    field(out, &[], value)
}
/// Frame one field without concatenating a format prefix and its payload in scratch storage.
fn field(out: &mut WireChunks, prefix: &[u8], value: &[u8]) -> PyResult<()> {
    let n = i32::try_from(prefix.len().saturating_add(value.len()))
        .map_err(|_| error("COPY field exceeds the wire length limit"))?;
    out.append(&n.to_be_bytes());
    out.append(prefix);
    out.append(value);
    Ok(())
}
/// Scratch is shared by consecutive COPY fields, not retained with an Arrow input or sent to the socket.
#[derive(Default)]
struct NumericScratch {
    digits: String,
    payload: Vec<u8>,
}
impl NumericScratch {
    fn scaled(&mut self, n: impl Display, scale: i32, out: &mut WireChunks) -> PyResult<()> {
        self.digits.clear();
        write!(self.digits, "{n}").expect("String formatting");
        crate::numeric::pack_digits(&self.digits, scale, &mut self.payload)
            .map_err(|e| e.python(false, false))?;
        bytes(out, &self.payload)
    }
}
impl Column<'_> {
    fn integer(&self, n: i128, out: &mut WireChunks, numeric: &mut NumericScratch) -> PyResult<()> {
        if matches!(self.codec, Codec::Numeric) {
            return numeric.scaled(n, 0, out);
        }
        let Codec::Integer(kind) = self.codec else {
            return Err(error("incompatible integer destination"));
        };
        kind.encode(n, |b| bytes(out, b))
            .map_err(|e| e.python(false, false))?
    }
    fn text(&self, text: &str, out: &mut WireChunks, numeric: &mut NumericScratch) -> PyResult<()> {
        if matches!(self.codec, Codec::Numeric) {
            crate::numeric::pack_text(text, &mut numeric.digits, &mut numeric.payload)
                .map_err(|e| e.python(false, false))?;
            bytes(out, &numeric.payload)
        } else if matches!(self.codec, Codec::Xml) {
            let (prefix, body) = xml::utf8_parts(text);
            field(out, prefix, body)
        } else if let Codec::Json(format) = self.codec {
            field(out, format.prefix(), text.as_bytes())
        } else if matches!(self.codec, Codec::Uuid) {
            let id = uuid::Uuid::try_parse(text).map_err(|_| error("invalid UUID text"))?;
            bytes(out, id.as_bytes())
        } else {
            bytes(out, text.as_bytes())
        }
    }
    fn binary(&self, b: &[u8], out: &mut WireChunks) -> PyResult<()> {
        if let Codec::Mac(kind) = self.codec {
            kind.check_input(b).map_err(|e| e.python(false, false))?;
        }
        if let Some(f) = self.family {
            crate::ewkb::check_wire(b, f == "geography").map_err(error)?;
        }
        bytes(out, b)
    }
    fn write(&self, i: usize, out: &mut WireChunks, numeric: &mut NumericScratch) -> PyResult<()> {
        if self.array.is_null(i) {
            out.append(&(-1_i32).to_be_bytes());
            return Ok(());
        }
        match &self.input {
            Input::Geometry(v) => out.nested_field(|out| {
                v.write(i, |b| out.append(b))
                    .map_err(|e| e.python(false, false))
            }),
            Input::Sparse(v) => out.nested_field(|out| {
                v.write(i, |b| out.append(b))
                    .map_err(|e| e.python(false, false))
            }),
            Input::Dense(v) => {
                let Codec::Dense(k) = self.codec else {
                    unreachable!("admitted dense vector")
                };
                out.nested_field(|out| {
                    v.write(i, k, |b| out.append(b))
                        .map_err(|e| e.python(false, false))
                })
            },
            Input::Hstore(v) => out.nested_field(|out| {
                v.write(i, |b| out.append(b))
                    .map_err(|e| e.python(false, false))
            }),
            Input::CatalogVector(v) => out.nested_field(|out| {
                v.write(i, |b| out.append(b))
                    .map_err(|e| e.python(false, false))
            }),
            Input::Tid(t) => bytes(
                out,
                &t.read(i)
                    .ok_or_else(|| error("present tid requires block and offset"))?
                    .wire(),
            ),
            Input::Range(r) => r.write(i, out, numeric),
            Input::Multi(r) => r.write(i, out, numeric),
            Input::Array(a) => a.write(i, out, numeric),
            Input::Record(fields) => out.nested_field(|out| {
                out.append(
                    &u32::try_from(fields.len())
                        .expect("catalog field count")
                        .to_be_bytes(),
                );
                for (oid, col) in fields {
                    out.append(&oid.to_be_bytes());
                    col.write(i, out, numeric)?;
                }
                Ok(())
            }),
            Input::D32(a) => numeric.scaled(a.value(i), a.scale().into(), out),
            Input::D64(a) => numeric.scaled(a.value(i), a.scale().into(), out),
            Input::D128(a) => numeric.scaled(a.value(i), a.scale().into(), out),
            Input::D256(a) => numeric.scaled(a.value(i), a.scale().into(), out),
            Input::Bool(a) => bytes(out, &[u8::from(a.value(i))]),
            Input::I8(a) => self.integer(a.value(i).into(), out, numeric),
            Input::U8(a) => self.integer(a.value(i).into(), out, numeric),
            Input::U16(a) => self.integer(a.value(i).into(), out, numeric),
            Input::U32(a) => self.integer(a.value(i).into(), out, numeric),
            Input::U64(a) => self.integer(a.value(i).into(), out, numeric),
            Input::I16(a) => self.integer(a.value(i).into(), out, numeric),
            Input::NanoInterval(a) => bytes(
                out,
                &intervals::from_nanos(a.value(i))
                    .map_err(|e| e.python(false, false))?
                    .wire(),
            ),
            Input::Interval(a) => {
                bytes(out, &a.read(i).map_err(|e| e.python(false, false))?.wire())
            },
            Input::ExactDate(a) => bytes(
                out,
                &a.read(i)
                    .map_err(|e| e.python(false, false))?
                    .days()
                    .to_be_bytes(),
            ),
            Input::Timestamp(a) => {
                let Codec::Timestamp(kind) = self.codec else {
                    unreachable!("admitted timestamp")
                };
                bytes(
                    out,
                    &kind
                        .decode_unix(a.value(i))
                        .map_err(|e| e.python(false, false))?
                        .count()
                        .to_be_bytes(),
                )
            },
            Input::ExactStamp(a) => {
                let Codec::Timestamp(kind) = self.codec else {
                    unreachable!("admitted exact timestamp")
                };
                bytes(
                    out,
                    &a.read(i, kind)
                        .ok_or_else(|| error("invalid exact timestamp components"))?
                        .count()
                        .to_be_bytes(),
                )
            },
            Input::Bits(a) => {
                let (n, data) = a
                    .read(i)
                    .ok_or_else(|| error("invalid packed bit-string length or padding"))?;
                field(out, &n.to_be_bytes(), data)
            },
            Input::Network(a) => {
                let Codec::Network(kind) = self.codec else {
                    unreachable!("admitted network address")
                };
                a.read(i, kind)
                    .ok_or_else(|| error("invalid address bytes, prefix or cidr host bits"))?
                    .wire(|h, a| field(out, h, a))
            },
            Input::Time(a) => PgTime::from_counts(a.value(i), None)
                .filter(|t| t.standard_micros().is_ok())
                .ok_or_else(|| error("invalid Arrow time64 microsecond count"))?
                .wire(|t, z| field(out, t, z)),
            Input::ExactTime(a) => PgTime::from_counts(a.value(i), None)
                .ok_or_else(|| error("invalid exact time count"))?
                .wire(|t, z| field(out, t, z)),
            Input::ZonedTime(a) => a
                .read(i)
                .ok_or_else(|| error("invalid timetz count or offset"))?
                .wire(|t, z| field(out, t, z)),
            Input::Date(a) => bytes(
                out,
                &crate::temporal::Date::from_arrow(a.value(i))
                    .map_err(|e| e.python(false, false))?
                    .to_be_bytes(),
            ),
            Input::I32(a) => self.integer(a.value(i).into(), out, numeric),
            Input::I64(a) => self.integer(a.value(i).into(), out, numeric),
            Input::F32(a) if matches!(self.codec, Codec::Float8) => {
                bytes(out, &f64::from(a.value(i)).to_be_bytes())
            },
            Input::F32(a) => bytes(out, &a.value(i).to_be_bytes()),
            Input::F64(a) => bytes(out, &a.value(i).to_be_bytes()),
            Input::Text(a) => self.text(a.value(i), out, numeric),
            Input::LongText(a) => self.text(a.value(i), out, numeric),
            Input::TextView(a) => self.text(a.value(i), out, numeric),
            Input::Bytes(a) => self.binary(a.value(i), out),
            Input::LongBytes(a) => self.binary(a.value(i), out),
            Input::ByteView(a) => self.binary(a.value(i), out),
            Input::Fixed(a) => self.binary(a.value(i), out),
        }
    }
}

#[pyclass(frozen, module = "gres._lib")]
pub(crate) struct CopyEncoder {
    max_value_bytes: Option<u32>,
    records: Option<Py<RecordTypes>>,
    target: Py<CopyTarget>,
    oids: Vec<u32>,
}
#[pymethods]
impl CopyEncoder {
    #[new]
    #[pyo3(signature=(target,oids,records=None,max_value_bytes=None))]
    fn new(
        target: Py<CopyTarget>,
        oids: Vec<u32>,
        records: Option<Py<RecordTypes>>,
        max_value_bytes: Option<u32>,
    ) -> PyResult<Self> {
        if target.get().columns.len() != oids.len() {
            return Err(error("COPY target arity disagrees with PostgreSQL"));
        }
        for &oid in &oids {
            if let Some(node) = records.as_ref().and_then(|r| r.get().0.get(&oid)) {
                match &node.kind {
                    Kind::Scalar(s) if matches!(s.codec(), Some(Codec::Search(_))) => {
                        return Err(error(
                            "text-search expressions require text COPY or a text parameter",
                        ));
                    },
                    Kind::Opaque(_) => return Err(Failure::Unsupported(oid).python(false, false)),
                    Kind::Array(e, item)
                        if !e.io.binary_input
                            || matches!(item.kind, Kind::Opaque(_))
                            || matches!(item.kind,Kind::Scalar(s) if matches!(s.codec(),Some(Codec::Search(_)))) =>
                    {
                        return Err(error(
                            "typed Arrow COPY has no native binary input for this array element",
                        ));
                    },
                    Kind::Array(..)
                    | Kind::Record(_)
                    | Kind::Spatial(_)
                    | Kind::Scalar(_)
                    | Kind::Range(..)
                    | Kind::Multirange(_) => {},
                }
            } else if matches!(Codec::from_oid(oid), Some(Codec::Search(_))) {
                return Err(error(
                    "text-search expressions require text COPY or a text parameter",
                ));
            } else if Codec::from_oid(oid).is_none() {
                return Err(Failure::Unsupported(oid).python(false, false));
            }
        }
        Ok(Self {
            max_value_bytes,
            records,
            target,
            oids,
        })
    }
    /// Validate a C stream's advertised schema without requesting a batch or running target SQL.
    fn check_schema(&self, schema: &Bound<'_, PyCapsule>) -> PyResult<()> {
        let schema = take_schema(schema)?;
        let schema = Schema::try_from(&schema).map_err(|e| PyValueError::new_err(e.to_string()))?;
        self.plan(schema.fields()).map(|_| ())
    }
    /// Fresh capsules come from one admitted record batch. Consume and release both on this thread.
    fn encode<'py>(
        &self,
        schema: &Bound<'py, PyCapsule>,
        array: &Bound<'py, PyCapsule>,
        row_offset: usize,
    ) -> PyResult<EncodedBatch> {
        let (_, arr) = take_column(schema, array)?;
        let batch = arr
            .as_any()
            .downcast_ref::<StructArray>()
            .ok_or_else(|| error("expected an Arrow record batch"))?;
        if batch.null_count() != 0 {
            return Err(error("record batch cannot have null parent rows"));
        }
        let planned = self.plan(batch.fields())?;
        let sources = planned
            .iter()
            .map(|&(i, _)| {
                batch
                    .fields()
                    .get(i)
                    .ok_or_else(|| error("missing batch field"))
            })
            .collect::<PyResult<Vec<_>>>()?;
        let cols = planned
            .into_iter()
            .zip(&sources)
            .map(|((i, plan), field)| {
                plan.bind(batch.column(i))
                    .map_err(|e| label_column(e, field, None))
            })
            .collect::<PyResult<Vec<_>>>()?;
        let arity = i16::try_from(cols.len())
            .map_err(|_| error("COPY row exceeds wire column count"))?
            .to_be_bytes();
        let cells = cols
            .iter()
            .map(|col| fixed::Cell::new(col, self.max_value_bytes))
            .collect::<Vec<_>>();
        let row = cells
            .iter()
            .fold(arity.len(), |n, cell| n.saturating_add(cell.width()));
        let mut out = WireChunks {
            reserve: row.saturating_mul(batch.len()).min(WireChunks::TARGET),
            ..WireChunks::default()
        };
        let mut numeric = NumericScratch::default();
        for i in 0..batch.len() {
            out.append(&arity);
            for (cell, source) in cells.iter().zip(&sources) {
                let Some(col) = cell.write(i, &mut out) else {
                    continue;
                };
                out.remaining = self
                    .max_value_bytes
                    .map(|n| (n as usize).wrapping_add(size_of::<i32>()));
                let written = col.write(i, &mut out, &mut numeric);
                let written = if written.is_ok() && out.exceeded {
                    Err(error("COPY field exceeds max_value_bytes"))
                } else {
                    written
                };
                written.map_err(|e| label_column(e, source, Some(row_offset.wrapping_add(i))))?;
                out.remaining = None;
            }
        }
        Ok(EncodedBatch(Some(out.chunks)))
    }
}

/// Name the source field of a rejected column, and the batch row of a rejected value:
/// the destination type alone does not say which.
fn label_column(err: PyErr, field: &Field, row: Option<usize>) -> PyErr {
    Python::attach(|py| {
        let value = err.value(py);
        if !value.hasattr("_column_name").unwrap_or(false) {
            return err;
        }
        let relabel = || -> PyResult<()> {
            let place = row.map_or_else(String::new, |i| format!(" at batch index {i}"));
            let message = format!(
                "column {:?} ({}){place}: {}",
                field.name(),
                field.data_type(),
                value.str()?
            );
            value.setattr("_column_name", field.name().as_str())?;
            value.setattr("args", (message,))
        };
        relabel().err().unwrap_or(err)
    })
}

impl CopyEncoder {
    fn plan(&self, fields: &Fields) -> PyResult<Vec<(usize, ColumnPlan<'_>)>> {
        self.target
            .get()
            .indices(fields.iter().map(|f| f.name().clone()).collect())?
            .into_iter()
            .zip(&self.oids)
            .map(|(i, &oid)| {
                let field = fields.get(i).ok_or_else(|| error("missing batch field"))?;
                let label = |err: PyErr| label_column(err, field, None);
                Ok((
                    i,
                    if let Some(node) = self.records.as_ref().and_then(|r| r.get().0.get(&oid)) {
                        ColumnPlan::node(field, node).map_err(label)?
                    } else {
                        if field
                            .metadata()
                            .keys()
                            .any(|k| k.starts_with("gres.domain."))
                        {
                            return Err(label(error(
                                "Arrow domain identity must match the COPY destination",
                            )));
                        }
                        ColumnPlan::admit(
                            field,
                            Codec::from_oid(oid)
                                .ok_or_else(|| Failure::Unsupported(oid).python(false, false))?,
                            None,
                        )
                        .map_err(label)?
                    },
                ))
            })
            .collect()
    }
}
