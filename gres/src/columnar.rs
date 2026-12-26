//! Construct owned Arrow columns directly from PostgreSQL fields; the Python boundary is one capsule pair per batch.
mod arrays;
mod bboxes;
pub(crate) mod bits;
pub(crate) mod catalog_vectors;
pub(crate) mod dates;
pub(crate) mod embeddings;
pub(crate) mod geometric;
pub(crate) mod hstore;
pub(crate) mod interop;
pub(crate) mod intervals;
pub(crate) mod lists;
pub(crate) mod networks;
pub(crate) mod points;
mod ranges;
pub(crate) mod records;
pub(crate) mod sparse_vectors;
pub(crate) mod tids;
pub(crate) mod times;
pub(crate) mod timestamps;
use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use arrow_array::builder::{
    BooleanBuilder, Date32Builder, Decimal128Builder, Decimal256Builder, FixedSizeBinaryBuilder,
    Float32Builder, Float64Builder, Int16Builder, Int32Builder, Int64Builder,
    IntervalMonthDayNanoBuilder, LargeBinaryBuilder, LargeStringBuilder, UInt32Builder,
    UInt64Builder,
};
use arrow_array::ffi::{FFI_ArrowArray, FFI_ArrowSchema};
use arrow_array::ffi_stream::FFI_ArrowArrayStream;
use arrow_array::types::{Decimal128Type, Decimal256Type, validate_decimal_precision_and_scale};
use arrow_array::{Array as _, ArrayRef, RecordBatch, RecordBatchReader, StructArray, new_null_array};
use arrow_schema::{DataType, Field, Fields, Schema};
use interop::take_schema;
use pyo3::exceptions::PyValueError;
use pyo3::prelude::*;
use pyo3::types::PyCapsule;
use tokio::sync::{mpsc, watch};

use crate::failure::Failure;
use crate::numeric;
use crate::portal::{self, Sink};
use crate::pull::Read;
use crate::query::{Description, Query, WirePlan};
use crate::rows::bits::BitString;
use crate::rows::network::NetworkKind;
use crate::rows::tid::Tid;
use crate::rows::{Codec, Fields as WireFields, Integer, WireValue as _};
#[cfg(unix)]
use crate::supervisor::direct::{DirectSession, DirectState};
use crate::supervisor::{Next, Response, request, request_blocking, request_detached};
use crate::temporal::interval::Interval;
use crate::temporal::time::Clock;
use crate::temporal::timestamp::StampKind;
use crate::wire::Wire;

/// Allocate typed missing values without allocating Python cells. The caller supplies a validated GeoArrow field.
#[pyfunction]
pub(crate) fn null_column<'py>(
    py: Python<'py>,
    field: &Bound<'py, PyCapsule>,
    length: usize,
) -> PyResult<(Bound<'py, PyCapsule>, Bound<'py, PyCapsule>)> {
    let schema = take_schema(field)?;
    let dtype = DataType::try_from(&schema).map_err(|e| PyValueError::new_err(e.to_string()))?;
    let values = new_null_array(&dtype, length);
    Ok((
        PyCapsule::new_with_value(py, schema, c"arrow_schema")?,
        PyCapsule::new_with_value(py, FFI_ArrowArray::new(&values.to_data()), c"arrow_array")?,
    ))
}
type RecordColumns = Vec<Option<(Arc<records::Node>, bool)>>;
#[pyclass(frozen, module = "gres._lib")]
pub(crate) struct ArrowLayout(Fields, RecordColumns);
#[pymethods]
impl ArrowLayout {
    #[new]
    #[pyo3(signature=(desc, plan=None, records=None, temporal_exact=false))]
    fn new(
        desc: &Description,
        plan: Option<&WirePlan>,
        records: Option<&records::RecordTypes>,
        temporal_exact: bool,
    ) -> PyResult<Self> {
        Self::from_catalog(desc, plan, records, temporal_exact)
    }
    /// Select native decimal and array sinks before opening the portal. Spatial conversion
    /// consumes the original EWKB columns after each native batch arrives.
    fn with_storage(&self, requested: &Bound<'_, PyCapsule>) -> PyResult<Self> {
        let schema = Schema::try_from(&take_schema(requested)?)
            .map_err(|e| PyValueError::new_err(e.to_string()))?;
        if schema.fields().len() != self.0.len() {
            return Err(PyValueError::new_err("requested layout width mismatch"));
        }
        let fields = self
            .0
            .iter()
            .zip(schema.fields())
            .zip(&self.1)
            .map(|((old, new), shape)| {
                if new.data_type() == &intervals::NANO {
                    if !intervals::accepts(old, false)
                        || shape.as_ref().is_some_and(|(n, _)| {
                            !matches!(
                                n.kind,
                                records::Kind::Scalar(crate::catalog::Scalar { oid: 1186, .. })
                            )
                        })
                        || new.metadata() != old.metadata()
                    {
                        return Err(Failure::Shape(
                            "month-day-nano storage requires a PostgreSQL interval",
                        )
                        .python(false, false));
                    }
                    Ok(Arc::clone(new))
                } else if old.metadata().contains_key(embeddings::TYPE) && old.data_type()!=new.data_type() {
                    if !embeddings::can_widen(old,new){return Err(Failure::Shape("pgvector Arrow override must preserve dimensions and widen float16 to float32").python(false,false));}
                    Ok(Arc::clone(new))
                } else if old.metadata().contains_key("gres.numeric.typmod") {
                    let dtype = new.data_type();
                    let validation = if let DataType::Decimal128(p, s) = dtype {
                        validate_decimal_precision_and_scale::<Decimal128Type>(*p, *s)
                    } else if let DataType::Decimal256(p, s) = dtype {
                        validate_decimal_precision_and_scale::<Decimal256Type>(*p, *s)
                    } else if *dtype == DataType::LargeUtf8 {
                        Ok(())
                    } else {
                        return Err(PyValueError::new_err("incompatible numeric Arrow storage"));
                    };
                    validation.map_err(|e| PyValueError::new_err(e.to_string()))?;
                    Ok(Arc::new(
                        old.as_ref().clone().with_data_type(new.data_type().clone()),
                    ))
                } else if matches!(old.data_type(), DataType::Struct(_))
                    && matches!(new.data_type(), DataType::List(_) | DataType::LargeList(_))
                {
                    if shape
                        .as_ref()
                        .is_some_and(|(n, _)| !matches!(n.kind, records::Kind::Array(..)))
                    {
                        return Err(Failure::Shape(
                            "Arrow list storage requires a PostgreSQL array, not a record",
                        )
                        .python(false, false));
                    }
                    arrays::validate_list(old, new)?;
                    Ok(Arc::clone(new))
                } else if matches!(old.data_type(), DataType::Struct(_))
                    && new.data_type() != old.data_type()
                {
                    Err(Failure::Shape(
                        "Arrow override changes a nested field or its logical metadata",
                    )
                    .python(false, false))
                } else {
                    Ok(Arc::clone(old))
                }
            })
            .collect::<PyResult<Fields>>()?;
        Ok(Self(fields, self.1.clone()))
    }
    fn __arrow_c_schema__<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyCapsule>> {
        schema_capsule(py, &self.0)
    }
}
impl Codec {
    fn field(self, name: &str, typmod: i32, temporal_exact: bool) -> Field {
        if let Some(builtin) = self.rendered_type() {
            return rendered_field(name, "pg_catalog", builtin);
        }
        if temporal_exact && matches!(self, Self::Date) {
            return dates::field(name);
        }
        let dtype = match self {
            Self::Array(_) => unreachable!("array fields use catalog element metadata"),
            Self::Bool => DataType::Boolean,
            Self::Date => DataType::Date32,
            Self::Timestamp(kind) => return timestamps::field(name, kind, temporal_exact),
            Self::Sparse => return sparse_vectors::field(name),
            Self::Dense(k) => return embeddings::field(name, k, typmod),
            Self::Hstore => return hstore::field(name),
            Self::BoundingBox(k) => return bboxes::field(name, k),
            Self::Vector(kind) => return catalog_vectors::field(name, kind),
            Self::Geometry(k) => return geometric::field(name, k),
            Self::Tid => return tids::field(name),
            Self::Bits => return bits::field(name),
            Self::Network(kind) => return networks::field(name, kind),
            Self::Time(clock) => return times::field(name, clock, temporal_exact),
            Self::Interval => return intervals::field(name, temporal_exact),
            Self::Integer(Integer::I16) => DataType::Int16,
            Self::Integer(Integer::I32) => DataType::Int32,
            Self::Integer(Integer::I64) => DataType::Int64,
            Self::Integer(Integer::U32) => DataType::UInt32,
            Self::Integer(Integer::U64) => DataType::UInt64,
            Self::Float4 => DataType::Float32,
            Self::Float8 => DataType::Float64,
            Self::Numeric => numeric::arrow_type(typmod),
            Self::Text | Self::Xml | Self::Search(_) | Self::Json(_) => DataType::LargeUtf8,
            Self::Bytea => DataType::LargeBinary,
            Self::Mac(kind) => DataType::FixedSizeBinary(kind.width().into()),
            Self::Uuid => DataType::FixedSizeBinary(16),
        };
        let field = Field::new(name, dtype, true);
        if matches!(self, Self::Numeric) {
            field.with_metadata(HashMap::from([(
                "gres.numeric.typmod".into(),
                typmod.to_string(),
            )]))
        } else if matches!(self, Self::Uuid) {
            field.with_extension_type(arrow_schema::extension::Uuid)
        } else if self.json_document() {
            field.with_extension_type(arrow_schema::extension::Json::default())
        } else {
            field
        }
    }
}
/// A producer may declare struct children nullable even when each present SQL value requires
/// them. Match child names, types and semantic metadata; validate actual nulls while writing rows.
fn matches_struct(input: &Field, expected: &Fields) -> bool {
    let DataType::Struct(children) = input.data_type() else {
        return false;
    };
    children.len() == expected.len()
        && children.iter().zip(expected).all(|(a, b)| {
            a.name() == b.name() && a.data_type() == b.data_type() && a.metadata() == b.metadata()
        })
}
/// PostgreSQL supplies the logical identity; the Arrow value contains rendered text, not its binary wire payload.
fn rendered_field(label: &str, schema: &str, name: &str) -> Field {
    Field::new(label, DataType::LargeUtf8, true).with_metadata(HashMap::from([
        ("gres.postgres.schema".into(), schema.into()),
        ("gres.postgres.type".into(), name.into()),
        ("gres.postgres.format".into(), "text".into()),
    ]))
}
impl ArrowLayout {
    fn from_catalog(
        desc: &Description,
        plan: Option<&WirePlan>,
        records: Option<&records::RecordTypes>,
        temporal_exact: bool,
    ) -> PyResult<Self> {
        let mut shapes = Vec::new();
        let fields = desc
            .layout
            .names
            .iter()
            .zip(&desc.layout.oids)
            .zip(&desc.layout.typmods)
            .map(|((name, &oid), &typmod)| {
                if let Some(r) = records.and_then(|r| r.0.get(&oid)) {
                    let binary = plan
                        .and_then(|p| p.raw_outputs.get(&shapes.len()))
                        .copied()
                        .expect("record output format");
                    shapes.push(Some((Arc::clone(r), binary)));
                    return Ok(r.field(name, typmod, temporal_exact));
                }
                shapes.push(None);
                let family = plan.and_then(|p| p.spatial.get(&oid));
                let opaque = plan.and_then(|p| p.opaque.get(&oid));
                let codec = plan.map_or_else(|| Codec::from_oid(oid), |p| p.scalar_codec(oid));
                let mut field = if let Some(codec) = codec {
                    codec.field(name, typmod, temporal_exact)
                } else if let Some(element) = plan.and_then(|p| p.arrays.get(&oid)) {
                    arrays::field(name, element, typmod, temporal_exact)
                } else if family.is_some() {
                    Field::new(name, DataType::LargeBinary, true)
                } else if let Some(identity) = opaque {
                    rendered_field(name, &identity.0, &identity.1)
                } else {
                    return Err(Failure::Unsupported(oid).python(false, false));
                };
                if let Some(family) = family {
                    field = field
                        .with_metadata(HashMap::from([("gres.postgis".into(), family.clone())]));
                }
                Ok(field)
            })
            .collect::<PyResult<Fields>>()?;
        Ok(Self(fields, shapes))
    }
}
fn schema_capsule<'py>(py: Python<'py>, fields: &Fields) -> PyResult<Bound<'py, PyCapsule>> {
    let ffi = FFI_ArrowSchema::try_from(&Schema::new(fields.clone()))
        .map_err(|e| PyValueError::new_err(e.to_string()))?;
    PyCapsule::new_with_value(py, ffi, c"arrow_schema")
}
#[pyclass(frozen, module = "gres._lib")]
struct Batch(StructArray);
#[pymethods]
impl Batch {
    #[pyo3(signature=(requested_schema=None))]
    fn __arrow_c_array__<'py>(
        &self,
        py: Python<'py>,
        requested_schema: Option<&Bound<'py, PyAny>>,
    ) -> PyResult<(Bound<'py, PyCapsule>, Bound<'py, PyCapsule>)> {
        let _ = requested_schema;
        Ok((
            schema_capsule(py, self.0.fields())?,
            PyCapsule::new_with_value(py, FFI_ArrowArray::new(&self.0.to_data()), c"arrow_array")?,
        ))
    }
}
enum Column {
    Record(Box<records::RecordColumn>),
    Range(Box<ranges::RangeColumn>),
    Multirange(Box<ranges::MultiColumn>),
    BinaryNumeric(Box<Self>, String),
    TextScalar(Box<Self>, Codec, u32),
    Array(Box<arrays::Arrays>),
    Bool(BooleanBuilder),
    Date(Date32Builder),
    Time(Clock, Box<times::Builder>),
    Network(NetworkKind, Box<networks::Builder>),
    Bits(Box<bits::Builder>),
    Geometry(crate::geometric::Kind, Box<geometric::Builder>, bool),
    Tid(Box<tids::Builder>),
    Vector(Box<catalog_vectors::Builder>),
    Hstore(Box<hstore::Builder>, bool),
    BoundingBox(Box<bboxes::Builder>),
    Dense(Box<embeddings::Builder>),
    Sparse(Box<sparse_vectors::Builder>),
    Timestamp(StampKind, Box<timestamps::Builder>),
    Interval(Box<intervals::Builder>),
    NanoInterval(IntervalMonthDayNanoBuilder),
    ExactDate(Box<dates::Builder>),
    Decimal128(Decimal128Builder, u8, i8, String),
    Decimal256(Decimal256Builder, u8, i8, String),
    Int2(Int16Builder),
    Int4(Int32Builder),
    Int8(Int64Builder),
    U32(UInt32Builder),
    U64(UInt64Builder),
    Float4(Float32Builder),
    Float8(Float64Builder),
    Json(crate::json::Format, LargeStringBuilder),
    Text(LargeStringBuilder),
    Bytes(LargeBinaryBuilder),
    Fixed(FixedSizeBinaryBuilder),
}
impl Column {
    fn new(codec: Codec, dtype: &DataType) -> Self {
        match codec {
            #[expect(
                clippy::wildcard_enum_match_arm,
                reason = "Numeric fields have only the two admitted decimal layouts or exact UTF-8 storage"
            )]
            Codec::Numeric => match *dtype {
                DataType::Decimal128(p, s) => Self::Decimal128(
                    Decimal128Builder::new()
                        .with_precision_and_scale(p, s)
                        .expect("admitted precision/scale"),
                    p,
                    s,
                    String::new(),
                ),
                DataType::Decimal256(p, s) => Self::Decimal256(
                    Decimal256Builder::new()
                        .with_precision_and_scale(p, s)
                        .expect("admitted precision/scale"),
                    p,
                    s,
                    String::new(),
                ),
                _ => Self::Text(LargeStringBuilder::new()),
            },
            Codec::Array(element) => Self::Array(Box::new(arrays::Arrays::new(element, dtype))),
            Codec::Date if matches!(dtype, DataType::Struct(_)) => {
                Self::ExactDate(Box::new(dates::Builder::new()))
            },
            Codec::Timestamp(k) => Self::Timestamp(k, Box::new(timestamps::Builder::new(k, dtype))),
            Codec::Sparse => Self::Sparse(Box::new(sparse_vectors::Builder::new(true))),
            Codec::Dense(k) => Self::Dense(Box::new(embeddings::Builder::new(dtype, k, true))),
            Codec::Hstore => Self::Hstore(Box::new(hstore::Builder::new()), true),
            Codec::BoundingBox(k) => Self::BoundingBox(Box::new(bboxes::Builder::new(k))),
            Codec::Vector(k) => Self::Vector(Box::new(catalog_vectors::Builder::new(k))),
            Codec::Geometry(k) => Self::Geometry(k, Box::new(geometric::Builder::new(k)), true),
            Codec::Tid => Self::Tid(Box::new(tids::Builder::new())),
            Codec::Bits => Self::Bits(Box::new(bits::Builder::new())),
            Codec::Network(k) => Self::Network(k, Box::new(networks::Builder::new())),
            Codec::Time(clock) => Self::Time(clock, Box::new(times::Builder::new(clock, dtype))),
            Codec::Interval if dtype == &intervals::NANO => {
                Self::NanoInterval(IntervalMonthDayNanoBuilder::new())
            },
            Codec::Interval => Self::Interval(Box::new(intervals::Builder::new(dtype))),
            Codec::Date => Self::Date(Date32Builder::new()),
            Codec::Bool => Self::Bool(BooleanBuilder::new()),
            Codec::Integer(Integer::I16) => Self::Int2(Int16Builder::new()),
            Codec::Integer(Integer::I32) => Self::Int4(Int32Builder::new()),
            Codec::Integer(Integer::I64) => Self::Int8(Int64Builder::new()),
            Codec::Integer(Integer::U32) => Self::U32(UInt32Builder::new()),
            Codec::Integer(Integer::U64) => Self::U64(UInt64Builder::new()),
            Codec::Float4 => Self::Float4(Float32Builder::new()),
            Codec::Float8 => Self::Float8(Float64Builder::new()),
            Codec::Json(format) => Self::Json(format, LargeStringBuilder::new()),
            Codec::Text | Codec::Xml | Codec::Search(_) => Self::Text(LargeStringBuilder::new()),
            Codec::Bytea => Self::Bytes(LargeBinaryBuilder::new()),
            Codec::Uuid => Self::Fixed(FixedSizeBinaryBuilder::new(16)),
            Codec::Mac(kind) => Self::Fixed(FixedSizeBinaryBuilder::new(kind.width().into())),
        }
    }
    fn nested_scalar(oid: u32, codec: Codec, dtype: &DataType, binary: bool) -> Self {
        if let Codec::Geometry(k) = codec {
            return Self::Geometry(k, Box::new(geometric::Builder::new(k)), binary);
        }
        if matches!(codec, Codec::Sparse) {
            return Self::Sparse(Box::new(sparse_vectors::Builder::new(binary)));
        }
        if let Codec::Dense(k) = codec {
            return Self::Dense(Box::new(embeddings::Builder::new(dtype, k, binary)));
        }
        if matches!(codec, Codec::Hstore) {
            return Self::Hstore(Box::new(hstore::Builder::new()), binary);
        }
        let child = Self::new(codec, dtype);
        match (codec, binary) {
            (Codec::Numeric, true) => Self::BinaryNumeric(Box::new(child), String::new()),
            (
                Codec::Integer(_)
                | Codec::Bytea
                | Codec::Bool
                | Codec::Timestamp(_)
                | Codec::Vector(_)
                | Codec::Tid
                | Codec::Bits
                | Codec::Network(_)
                | Codec::Time(_)
                | Codec::Date
                | Codec::Interval
                | Codec::Mac(_)
                | Codec::Uuid
                | Codec::Float4
                | Codec::Float8,
                false,
            ) => Self::TextScalar(Box::new(child), codec, oid),
            (Codec::Json(_), false) => Self::Text(LargeStringBuilder::new()),
            _ => child,
        }
    }
    fn append(&mut self, value: Option<&[u8]>) -> Result<(), Failure> {
        macro_rules! decimal {
            ($b:ident,$p:ident,$s:ident,$scratch:ident) => {
                match value {
                    Some(bytes) => {
                        numeric::coefficient(<&str>::parse(bytes)?, *$p, *$s, $scratch)?;
                        $b.append_value($scratch.parse().map_err(|_| {
                            Failure::Decoding("numeric coefficient exceeds Arrow precision")
                        })?);
                    },
                    None => $b.append_null(),
                }
            };
        }
        match self {
            Self::Record(r) => r.append(value)?,
            Self::Range(r) => r.append(value)?,
            Self::Multirange(r) => r.append(value)?,
            Self::BinaryNumeric(child, scratch) => {
                if let Some(b) = value {
                    numeric::unpack(b, scratch)?;
                    child.append(Some(scratch.as_bytes()))?;
                } else {
                    child.append(None)?;
                }
            },
            Self::TextScalar(child, codec, oid) => {
                if let Some(b) = value {
                    use crate::rows::Value;
                    match (codec.decode_text(*oid, b)?, child.as_mut()) {
                        (Value::Interval(v), Self::NanoInterval(c)) => {
                            c.append_value(intervals::nanos(v)?);
                        },
                        (Value::Interval(v), Self::Interval(c)) => c.append(Some(v))?,
                        (Value::Timestamp(t), Self::Timestamp(_, c)) => c.append(Some(t))?,
                        (Value::Vector(v), Self::Vector(c)) => c.parsed(v)?,
                        (Value::Tid(t), Self::Tid(c)) => c.append(Some(t)),
                        (Value::Bits(bits), Self::Bits(c)) => {
                            c.append(Some((bits.len(), bits.bytes_ref())));
                        },
                        (Value::Network(n), Self::Network(_, c)) => c.append(Some(n)),
                        (Value::Time(t), Self::Time(_, c)) => c.append(Some(t))?,
                        (Value::Date(d), Self::ExactDate(c)) => c.append(Some(d)),
                        (Value::Date(d), Self::Date(c)) => c.append_value(d.arrow()?),
                        (Value::Bool(n), Self::Bool(c)) => c.append_value(n),
                        (Value::Int(n), Self::Int2(c)) => c.append_value(
                            i16::try_from(n).map_err(|_| Failure::Decoding("invalid int2 text"))?,
                        ),
                        (Value::Int(n), Self::Int4(c)) => c.append_value(
                            i32::try_from(n).map_err(|_| Failure::Decoding("invalid int4 text"))?,
                        ),
                        (Value::Int(n), Self::Int8(c)) => c.append_value(n),
                        (Value::UInt(n), Self::U32(c)) => c.append_value(
                            u32::try_from(n).map_err(|_| Failure::Decoding("invalid oid text"))?,
                        ),
                        (Value::UInt(n), Self::U64(c)) => c.append_value(n),
                        (Value::Float(n), Self::Float4(c)) => c.append_value(n as f32),
                        (Value::Float(n), Self::Float8(c)) => c.append_value(n),
                        (Value::Bytes(b), Self::Bytes(c)) => c.append_value(&b),
                        (Value::Bytes(b), Self::Fixed(c)) => {
                            c.append_value(&b).map_err(|_| {
                                Failure::Decoding("invalid fixed-width binary text value")
                            })?;
                        },
                        (Value::Uuid(n), Self::Fixed(c)) => {
                            c.append_value(n.as_bytes()).expect("UUID width");
                        },
                        _ => {
                            return Err(Failure::Protocol(
                                "text scalar differs from its Arrow layout",
                            ));
                        },
                    }
                } else {
                    child.append(None)?;
                }
            },
            Self::Decimal128(b, p, s, scratch) => decimal!(b, p, s, scratch),
            Self::Decimal256(b, p, s, scratch) => decimal!(b, p, s, scratch),
            Self::Array(a) => a.append(value)?,
            Self::NanoInterval(b) => b.append_option(
                value
                    .map(|v| intervals::nanos(Interval::unpack(v)?))
                    .transpose()?,
            ),
            Self::Interval(b) => b.append(value.map(Interval::unpack).transpose()?)?,
            Self::Timestamp(k, b) => {
                b.append(value.map(|v| k.unpack(i64::parse(v)?)).transpose()?)?;
            },
            Self::Dense(b) => b.append(value)?,
            Self::Sparse(b) => b.append(value)?,
            Self::Hstore(b, binary) => b.append(value, *binary)?,
            Self::BoundingBox(b) => b.append(value)?,
            Self::Vector(b) => b.wire(value)?,
            Self::Geometry(k, b, binary) => {
                let v = value
                    .map(|v| if *binary { k.unpack(v) } else { k.parse(v) })
                    .transpose()?;
                b.append(v.as_ref());
            },
            Self::Tid(b) => b.append(value.map(Tid::unpack).transpose()?),
            Self::Bits(b) => b.append(value.map(BitString::inspect).transpose()?),
            Self::Network(k, b) => b.append(value.map(|v| k.unpack(v)).transpose()?),
            Self::Time(clock, b) => b.append(value.map(|v| clock.unpack(v)).transpose()?)?,
            Self::ExactDate(b) => b.append(
                value
                    .map(|v| crate::temporal::Date::unpack(i32::parse(v)?))
                    .transpose()?,
            ),
            Self::Date(b) => b.append_option(
                value
                    .map(|v| crate::temporal::Date::unpack(i32::parse(v)?)?.arrow())
                    .transpose()?,
            ),
            Self::Bool(b) => match value {
                Some(v) => b.append_value(bool::parse(v)?),
                None => b.append_null(),
            },
            Self::Int2(b) => match value {
                Some(v) => b.append_value(i16::parse(v)?),
                None => b.append_null(),
            },
            Self::Int4(b) => match value {
                Some(v) => b.append_value(i32::parse(v)?),
                None => b.append_null(),
            },
            Self::Int8(b) => match value {
                Some(v) => b.append_value(i64::parse(v)?),
                None => b.append_null(),
            },
            Self::U32(b) => match value {
                Some(v) => b.append_value(u32::parse(v)?),
                None => b.append_null(),
            },
            Self::U64(b) => match value {
                Some(v) => b.append_value(u64::parse(v)?),
                None => b.append_null(),
            },
            Self::Float4(b) => match value {
                Some(v) => b.append_value(f32::parse(v)?),
                None => b.append_null(),
            },
            Self::Float8(b) => match value {
                Some(v) => b.append_value(f64::parse(v)?),
                None => b.append_null(),
            },
            Self::Json(format, b) => match value {
                Some(v) => b.append_value(format.text(v)?),
                None => b.append_null(),
            },
            Self::Text(b) => match value {
                Some(v) => b.append_value(<&str>::parse(v)?),
                None => b.append_null(),
            },
            Self::Bytes(b) => match value {
                Some(v) => b.append_value(v),
                None => b.append_null(),
            },
            Self::Fixed(b) => match value {
                Some(data) => b
                    .append_value(data)
                    .map_err(|_| Failure::Protocol("invalid fixed-width binary field"))?,
                None => b.append_null(),
            },
        }
        Ok(())
    }
    fn finish(&mut self) -> ArrayRef {
        match self {
            Self::Record(r) => r.finish(),
            Self::Range(r) => r.finish(),
            Self::Multirange(r) => r.finish(),
            Self::BinaryNumeric(child, _) | Self::TextScalar(child, ..) => child.finish(),
            Self::Decimal128(b, ..) => Arc::new(b.finish()),
            Self::Decimal256(b, ..) => Arc::new(b.finish()),
            Self::Array(a) => a.finish(),
            Self::Bool(b) => Arc::new(b.finish()),
            Self::Date(b) => Arc::new(b.finish()),
            Self::ExactDate(b) => b.finish(),
            Self::Time(_, b) => b.finish(),
            Self::Network(_, b) => b.finish(),
            Self::Dense(b) => b.finish(),
            Self::Sparse(b) => b.finish(),
            Self::Hstore(b, _) => b.finish(),
            Self::BoundingBox(b) => b.finish(),
            Self::Vector(b) => b.finish(),
            Self::Geometry(_, b, _) => b.finish(),
            Self::Tid(b) => b.finish(),
            Self::Bits(b) => b.finish(),
            Self::Timestamp(_, b) => b.finish(),
            Self::Interval(b) => b.finish(),
            Self::NanoInterval(b) => Arc::new(b.finish()),
            Self::Int2(b) => Arc::new(b.finish()),
            Self::Int4(b) => Arc::new(b.finish()),
            Self::Int8(b) => Arc::new(b.finish()),
            Self::U32(b) => Arc::new(b.finish()),
            Self::U64(b) => Arc::new(b.finish()),
            Self::Float4(b) => Arc::new(b.finish()),
            Self::Float8(b) => Arc::new(b.finish()),
            Self::Text(b) | Self::Json(_, b) => Arc::new(b.finish()),
            Self::Bytes(b) => Arc::new(b.finish()),
            Self::Fixed(b) => Arc::new(b.finish()),
        }
    }
}
struct Columns {
    fields: Fields,
    columns: Vec<Column>,
}
impl Sink for Columns {
    type Item = Batch;
    const TARGET_ROWS: usize = 4096;
    const TARGET_BYTES: u64 = 1024 * 1024;
    const RELEASE_ON_STALL: bool = false;
    fn push(&mut self, data: &[u8]) -> Result<(), Failure> {
        append_columns(&mut self.columns, data)
    }
    fn finish(&mut self, count: usize) -> Result<Batch, Failure> {
        StructArray::try_new_with_length(
            self.fields.clone(),
            self.columns.iter_mut().map(Column::finish).collect(),
            None,
            count,
        )
        .map(Batch)
        .map_err(|_| Failure::Protocol("invalid native Arrow column layout"))
    }
}
fn append_columns(columns: &mut [Column], data: &[u8]) -> Result<(), Failure> {
    let mut fields = WireFields(data);
    if fields.count()? != columns.len() {
        return Err(Failure::Protocol(
            "row width does not match result descriptor",
        ));
    }
    for (index, column) in columns.iter_mut().enumerate() {
        column
            .append(fields.value()?)
            .map_err(|e| e.at_column(index))?;
    }
    fields.finish()
}

#[derive(Clone)]
enum ArrowSource {
    Tokio(mpsc::Sender<Read<Batch>>),
    #[cfg(unix)]
    Direct(Arc<parking_lot::Mutex<portal::DirectPortal<Columns>>>),
}
struct NativeArrowStream {
    source: ArrowSource,
    schema: Arc<Schema>,
    closed: Arc<AtomicBool>,
    finished: Arc<AtomicBool>,
    deadline: Option<Instant>,
    read_timeout: Option<Duration>,
    first_result: Option<Py<PyAny>>,
    done: bool,
}
impl NativeArrowStream {
    fn notify_first_result(&mut self) -> Result<(), arrow_schema::ArrowError> {
        let Some(callback) = self.first_result.take() else {
            return Ok(());
        };
        Python::attach(|py| callback.call0(py).map(|_| ()))
            .map_err(|err| arrow_schema::ArrowError::ExternalError(Box::new(err)))
    }
}
impl Iterator for NativeArrowStream {
    type Item = Result<RecordBatch, arrow_schema::ArrowError>;

    fn next(&mut self) -> Option<Self::Item> {
        if self.done {
            return None;
        }
        if self.closed.load(Ordering::Acquire) {
            self.done = true;
            return Some(Err(arrow_schema::ArrowError::ExternalError(
                "result stream is closed".into(),
            )));
        }
        let remaining = match (self.deadline, self.read_timeout) {
            (Some(end), opt) => {
                let now = Instant::now();
                if now >= end {
                    self.done = true;
                    return Some(Err(arrow_schema::ArrowError::ExternalError(
                        "result stream deadline expired".into(),
                    )));
                }
                let left = end.saturating_duration_since(now);
                Some(opt.map_or(left, |r| left.min(r)))
            },
            (None, opt) => opt,
        };
        let polled = match &self.source {
            ArrowSource::Tokio(tx) => request_detached(tx, Read::Next, remaining),
            #[cfg(unix)]
            ArrowSource::Direct(inner) => inner.lock().read_detached(remaining),
        };
        match polled {
            Ok(Ok(Some(batch))) => {
                if let Err(err) = self.notify_first_result() {
                    self.done = true;
                    return Some(Err(err));
                }
                Some(Ok(RecordBatch::from(&batch.0)))
            },
            Ok(Ok(None)) => {
                self.done = true;
                self.finished.store(true, Ordering::Release);
                if let Err(err) = self.notify_first_result() {
                    return Some(Err(err));
                }
                None
            },
            Ok(Err((failure, _))) => {
                self.done = true;
                if !failure.is_decoding() {
                    self.finished.store(true, Ordering::Release);
                }
                Some(Err(arrow_schema::ArrowError::ExternalError(Box::new(
                    failure,
                ))))
            },
            Err(msg) => {
                self.done = true;
                if msg == "connection unavailable" {
                    self.finished.store(true, Ordering::Release);
                }
                Some(Err(arrow_schema::ArrowError::ExternalError(msg.into())))
            },
        }
    }
}
impl RecordBatchReader for NativeArrowStream {
    fn schema(&self) -> Arc<Schema> {
        Arc::clone(&self.schema)
    }
}
#[pyclass(frozen, module = "gres._lib")]
pub(crate) struct ArrowPortal(ArrowSource, Arc<AtomicBool>, Arc<AtomicBool>);
#[pymethods]
impl ArrowPortal {
    async fn read(&self) -> PyResult<Option<Batch>> {
        match &self.0 {
            ArrowSource::Tokio(tx) => request(tx, Read::Next, true).await,
            #[cfg(unix)]
            ArrowSource::Direct(_) => Err(Failure::Interface(
                "direct Arrow portal cannot be awaited asynchronously",
            )
            .python(false, false)),
        }
    }
    async fn close(&self) -> PyResult<()> {
        self.1.store(true, Ordering::Release);
        if self.2.load(Ordering::Acquire) {
            return Ok(());
        }
        match &self.0 {
            ArrowSource::Tokio(tx) => request(tx, Read::Close, true).await,
            #[cfg(unix)]
            ArrowSource::Direct(_) => Err(Failure::Interface(
                "direct Arrow portal cannot be awaited asynchronously",
            )
            .python(false, false)),
        }
    }
    #[pyo3(signature=(timeout=None))]
    fn read_sync(&self, py: Python<'_>, timeout: Option<f64>) -> PyResult<Option<Batch>> {
        match &self.0 {
            ArrowSource::Tokio(tx) => {
                request_blocking(py, tx, Read::Next, true, timeout, "operation")
            },
            #[cfg(unix)]
            ArrowSource::Direct(inner) => inner.lock().read_sync(py, timeout),
        }
    }
    #[pyo3(signature=(timeout=None))]
    fn close_sync(&self, py: Python<'_>, timeout: Option<f64>) -> PyResult<()> {
        self.1.store(true, Ordering::Release);
        if self.2.load(Ordering::Acquire) {
            return Ok(());
        }
        match &self.0 {
            ArrowSource::Tokio(tx) => {
                request_blocking(py, tx, Read::Close, true, timeout, "cleanup")
            },
            #[cfg(unix)]
            ArrowSource::Direct(inner) => inner.lock().close_sync(py, timeout),
        }
    }
    fn mark_closed(&self) {
        self.1.store(true, Ordering::Release);
    }
    /// Export a zero-copy `arrow_array_stream` PyCapsule backed directly by this portal.
    #[pyo3(signature=(schema, expires_in=None, read_timeout=None, first_result=None))]
    fn export_stream<'py>(
        &self,
        py: Python<'py>,
        schema: &Bound<'py, PyCapsule>,
        expires_in: Option<f64>,
        read_timeout: Option<f64>,
        first_result: Option<Py<PyAny>>,
    ) -> PyResult<Bound<'py, PyCapsule>> {
        let ffi_schema = take_schema(schema)?;
        let parsed = Schema::try_from(&ffi_schema)
            .map_err(|e| PyValueError::new_err(e.to_string()))?;
        let deadline = crate::blocking::timeout_duration(expires_in)?
            .and_then(|d| Instant::now().checked_add(d));
        let read_timeout = crate::blocking::timeout_duration(read_timeout)?;
        let reader = NativeArrowStream {
            source: self.0.clone(),
            schema: Arc::new(parsed),
            closed: Arc::clone(&self.1),
            finished: Arc::clone(&self.2),
            deadline,
            read_timeout,
            first_result,
            done: false,
        };
        let stream = FFI_ArrowArrayStream::new(Box::new(reader));
        PyCapsule::new_with_value(py, stream, c"arrow_array_stream")
    }
}
pub(crate) async fn open(
    query: Query,
    count: i32,
    layout: Py<ArrowLayout>,
    wire: &mut Wire,
    reply: Response<ArrowPortal>,
    stop: &mut watch::Receiver<bool>,
) -> Next {
    portal::run(
        query,
        count,
        wire,
        reply,
        stop,
        |codecs| Columns {
            fields: layout.get().0.clone(),
            columns: codecs
                .iter()
                .copied()
                .zip(&layout.get().0)
                .zip(&layout.get().1)
                .map(|((codec, field), record)| {
                    record.as_ref().map_or_else(
                        || Column::new(codec, field.data_type()),
                        |(r, binary)| r.column(field.data_type(), *binary),
                    )
                })
                .collect(),
        },
        |tx| {
            ArrowPortal(
                ArrowSource::Tokio(tx),
                Arc::new(AtomicBool::new(false)),
                Arc::new(AtomicBool::new(false)),
            )
        },
    )
    .await
}

#[cfg(unix)]
pub(crate) fn open_direct(
    py: Python<'_>,
    state: Arc<DirectState>,
    ds: DirectSession,
    interrupted: &AtomicBool,
    query: Query,
    count: i32,
    layout: &ArrowLayout,
    timeout: Option<Duration>,
) -> PyResult<ArrowPortal> {
    let direct = portal::run_direct(py, state, ds, interrupted, query, count, timeout, |codecs| {
        Columns {
            fields: layout.0.clone(),
            columns: codecs
                .iter()
                .copied()
                .zip(&layout.0)
                .zip(&layout.1)
                .map(|((codec, field), record)| {
                    record.as_ref().map_or_else(
                        || Column::new(codec, field.data_type()),
                        |(r, binary)| r.column(field.data_type(), *binary),
                    )
                })
                .collect(),
        }
    })?;
    Ok(ArrowPortal(
        ArrowSource::Direct(Arc::new(parking_lot::Mutex::new(direct))),
        Arc::new(AtomicBool::new(false)),
        Arc::new(AtomicBool::new(false)),
    ))
}
