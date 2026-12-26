//! Admit one Arrow field against its SQL destination, before any exporter data buffer is read.
use std::collections::HashMap;

use arrow_array::{
    Array as _, ArrayRef, BinaryArray, BinaryViewArray, BooleanArray, Date32Array, Decimal32Array,
    Decimal64Array, Decimal128Array, Decimal256Array, FixedSizeBinaryArray, Float32Array,
    Float64Array, Int8Array, Int16Array, Int32Array, Int64Array, IntervalMonthDayNanoArray,
    LargeBinaryArray, LargeStringArray, StringArray, StringViewArray, StructArray,
    Time64MicrosecondArray, TimestampMicrosecondArray, UInt8Array, UInt16Array, UInt32Array,
    UInt64Array,
};
use arrow_schema::{DataType, Field};
use pyo3::prelude::*;

use super::{Column, Input, arrays, error, ranges};
use crate::columnar::records::{Kind, Node};
use crate::columnar::{
    bits, catalog_vectors, dates, embeddings, geometric, hstore, intervals, networks,
    sparse_vectors, tids, times, timestamps,
};
use crate::pgvector::Precision;
use crate::rows::Codec;
use crate::rows::network::NetworkKind;
use crate::temporal::time::Clock;
use crate::temporal::timestamp::StampKind;

/// Borrows one admitted array as its typed input. Non-capturing, so a plan stays plain data.
type Bind = for<'b> fn(&'b ArrayRef) -> PyResult<Input<'b>>;

/// Downcast to the concrete array type the admitted schema names.
macro_rules! array {
    ($t:ty, $v:ident) => {
        |array| {
            array
                .as_any()
                .downcast_ref::<$t>()
                .map(Input::$v)
                .ok_or_else(|| error("Arrow array does not match its schema"))
        }
    };
}
/// Borrow a structured column through the reader that owns its layout.
macro_rules! reader {
    ($reader:ty, $v:ident, $invalid:literal) => {
        |array| {
            <$reader>::new(array)
                .map(Input::$v)
                .ok_or_else(|| error($invalid))
        }
    };
}
fn require(holds: bool, msg: &'static str) -> PyResult<()> {
    if holds { Ok(()) } else { Err(error(msg)) }
}

/// The schema selects the conversion before an exporter is asked for any data buffers.
pub(super) enum Binding<'a> {
    Record(Vec<(usize, u32, ColumnPlan<'a>)>),
    Range(Box<ranges::RangePlan<'a>>),
    Multi(Box<ColumnPlan<'a>>),
    Geometry(crate::geometric::Kind),
    Network(NetworkKind),
    Dense(Precision),
    Timestamp(StampKind),
    ExactStamp(StampKind),
    Scalar(Bind),
    Array(Box<arrays::ArrayPlan<'a>>),
}
pub(super) struct ColumnPlan<'a> {
    pub(super) codec: Codec,
    pub(super) family: Option<&'a str>,
    pub(super) bind: Binding<'a>,
}

/// Reject logical annotations that name a different PostgreSQL type, family or converter.
fn annotations(field: &Field, codec: Codec, family: Option<&str>) -> PyResult<()> {
    let metadata = field.metadata();
    if metadata.keys().any(|key| key.starts_with("gres.postgres.")) {
        let same = codec.rendered_type().is_some_and(|name| {
            metadata
                .get("gres.postgres.type")
                .is_some_and(|t| t == name)
        }) && metadata
            .get("gres.postgres.schema")
            .is_some_and(|s| s == "pg_catalog")
            && metadata
                .get("gres.postgres.format")
                .is_some_and(|s| s == "text");
        require(same, "opaque PostgreSQL text is not binary COPY input")?;
    }
    require(
        metadata
            .get("gres.postgis")
            .is_none_or(|marker| Some(marker.as_str()) == family),
        "Arrow PostGIS family does not match the destination",
    )?;
    require(
        field.extension_type_name().is_none()
            || (matches!(codec, Codec::Uuid)
                && field
                    .try_extension_type::<arrow_schema::extension::Uuid>()
                    .is_ok())
            || (codec.json_document()
                && field
                    .try_extension_type::<arrow_schema::extension::Json>()
                    .is_ok()),
        "annotated Arrow values require a compatible logical converter",
    )
}

/// Match the field's storage to the destination codec. Structured families are decided by the
/// codec; the remaining codecs accept the primitive storages listed in [`primitive`].
fn storage<'a>(field: &Field, codec: Codec) -> PyResult<Binding<'a>> {
    let metadata = field.metadata();
    let exact = metadata.contains_key(dates::FORMAT) || metadata.contains_key(dates::TYPE);
    if let Codec::Network(kind) = codec {
        require(
            networks::accepts(field, kind) && !exact,
            "incompatible PostgreSQL network address storage",
        )?;
        return Ok(Binding::Network(kind));
    }
    require(
        !metadata.contains_key(networks::TYPE),
        "network metadata requires a matching destination",
    )?;
    require(
        metadata
            .get(geometric::TYPE)
            .is_none_or(|label| matches!(codec, Codec::Geometry(k) if label == k.name())),
        "PostgreSQL geometric type differs from destination",
    )?;
    if let Codec::Geometry(k) = codec {
        require(
            geometric::accepts(field, k),
            "incompatible PostgreSQL geometric struct",
        )?;
        return Ok(Binding::Geometry(k));
    }
    let bind: Bind = if matches!(codec, Codec::Sparse) {
        require(
            sparse_vectors::accepts(field),
            "sparsevec requires dimensions and parallel index and value lists",
        )?;
        reader!(sparse_vectors::Reader, Sparse, "invalid sparsevec struct")
    } else if let Codec::Dense(precision) = codec {
        require(
            embeddings::accepts(field),
            "pgvector requires a list of float16 or float32 components",
        )?;
        return Ok(Binding::Dense(precision));
    } else if matches!(codec, Codec::Hstore) {
        require(
            hstore::accepts(field),
            "hstore requires an Arrow map of string keys and string values",
        )?;
        reader!(hstore::Reader, Hstore, "invalid hstore map")
    } else if let Codec::Vector(k) = codec {
        require(
            catalog_vectors::accepts(field, k),
            "catalog vector requires a large list of matching integers",
        )?;
        reader!(
            catalog_vectors::Reader,
            CatalogVector,
            "invalid catalog vector list"
        )
    } else if matches!(codec, Codec::Tid) {
        require(
            tids::accepts(field),
            "invalid tid struct; expected block and offset",
        )?;
        reader!(tids::Reader, Tid, "invalid tid struct")
    } else if let Codec::Timestamp(kind) = codec {
        let expected = timestamps::field(field.name(), kind, exact);
        let compatible = if !exact
            && let DataType::Timestamp(arrow_schema::TimeUnit::Microsecond, zone) =
                field.data_type()
        {
            zone.is_some() == matches!(kind, StampKind::Utc)
        } else {
            expected.data_type() == field.data_type()
        };
        require(
            compatible
                && [dates::TYPE, dates::FORMAT]
                    .iter()
                    .all(|&k| metadata.get(k) == expected.metadata().get(k)),
            "incompatible PostgreSQL timestamp storage",
        )?;
        return Ok(if exact {
            Binding::ExactStamp(kind)
        } else {
            Binding::Timestamp(kind)
        });
    } else if let Codec::Time(clock) = codec {
        require(
            times::accepts(field, clock, exact),
            "incompatible PostgreSQL time storage",
        )?;
        match (clock, exact) {
            (Clock::Local, false) => array!(Time64MicrosecondArray, Time),
            (Clock::Local, true) => array!(Int64Array, ExactTime),
            (Clock::WithOffset, _) => {
                reader!(times::ZonedReader, ZonedTime, "invalid timetz struct")
            },
        }
    } else if matches!(codec, Codec::Interval) {
        if !exact && field.data_type() == &intervals::NANO {
            array!(IntervalMonthDayNanoArray, NanoInterval)
        } else {
            require(
                intervals::accepts(field, exact),
                "incompatible PostgreSQL interval storage",
            )?;
            reader!(intervals::Reader, Interval, "invalid interval struct")
        }
    } else if exact {
        require(
            matches!(codec, Codec::Date) && dates::matches(field),
            "exact temporal metadata or storage does not match the COPY destination",
        )?;
        reader!(dates::Reader, ExactDate, "invalid exact date struct")
    } else if matches!(codec, Codec::Bits) {
        require(
            bits::accepts(field),
            "incompatible PostgreSQL bit-string storage",
        )?;
        reader!(bits::Reader, Bits, "invalid bit-string struct")
    } else {
        primitive(codec, field.data_type())?
    };
    Ok(Binding::Scalar(bind))
}

/// Destinations whose values Arrow text can carry exactly: text itself, and types read from
/// their PostgreSQL text form (numeric digits, XML, JSON documents, UUIDs).
const fn textual(codec: Codec) -> bool {
    matches!(
        codec,
        Codec::Numeric | Codec::Text | Codec::Xml | Codec::Json(_) | Codec::Uuid
    )
}

/// Primitive Arrow storages each remaining codec accepts, including lossless widening.
fn primitive(codec: Codec, storage: &DataType) -> PyResult<Bind> {
    Ok(match (codec, storage) {
        (Codec::Numeric, DataType::Decimal32(..)) => array!(Decimal32Array, D32),
        (Codec::Numeric, DataType::Decimal64(..)) => array!(Decimal64Array, D64),
        (Codec::Numeric, DataType::Decimal128(..)) => array!(Decimal128Array, D128),
        (Codec::Numeric, DataType::Decimal256(..)) => array!(Decimal256Array, D256),
        (Codec::Date, DataType::Date32) => array!(Date32Array, Date),
        (Codec::Bool, DataType::Boolean) => array!(BooleanArray, Bool),
        (Codec::Numeric | Codec::Integer(_), DataType::Int8) => array!(Int8Array, I8),
        (Codec::Numeric | Codec::Integer(_), DataType::UInt8) => array!(UInt8Array, U8),
        (Codec::Numeric | Codec::Integer(_), DataType::UInt16) => array!(UInt16Array, U16),
        (Codec::Numeric | Codec::Integer(_), DataType::UInt32) => array!(UInt32Array, U32),
        (Codec::Numeric | Codec::Integer(_), DataType::UInt64) => array!(UInt64Array, U64),
        (Codec::Numeric | Codec::Integer(_), DataType::Int16) => array!(Int16Array, I16),
        (Codec::Numeric | Codec::Integer(_), DataType::Int32) => array!(Int32Array, I32),
        (Codec::Numeric | Codec::Integer(_), DataType::Int64) => array!(Int64Array, I64),
        (Codec::Float4 | Codec::Float8, DataType::Float32) => array!(Float32Array, F32),
        (Codec::Float8, DataType::Float64) => array!(Float64Array, F64),
        (codec, DataType::Utf8) if textual(codec) => {
            array!(StringArray, Text)
        },
        (codec, DataType::LargeUtf8) if textual(codec) => {
            array!(LargeStringArray, LongText)
        },
        (codec, DataType::Utf8View) if textual(codec) => {
            array!(StringViewArray, TextView)
        },
        (Codec::Bytea | Codec::Mac(_), DataType::Binary) => array!(BinaryArray, Bytes),
        (Codec::Bytea | Codec::Mac(_), DataType::LargeBinary) => {
            array!(LargeBinaryArray, LongBytes)
        },
        (Codec::Bytea | Codec::Mac(_), DataType::BinaryView) => {
            array!(BinaryViewArray, ByteView)
        },
        (Codec::Mac(kind), DataType::FixedSizeBinary(width))
            if usize::try_from(*width).is_ok_and(|n| kind.accepts(n)) =>
        {
            array!(FixedSizeBinaryArray, Fixed)
        },
        (Codec::Uuid, DataType::FixedSizeBinary(16))
        | (Codec::Bytea, DataType::FixedSizeBinary(_)) => array!(FixedSizeBinaryArray, Fixed),
        _ => {
            return Err(error(
                "incompatible Arrow storage for COPY destination type",
            ));
        },
    })
}

impl<'a> ColumnPlan<'a> {
    pub(super) fn admit(field: &Field, codec: Codec, family: Option<&'a str>) -> PyResult<Self> {
        annotations(field, codec, family)?;
        Ok(Self {
            codec,
            family,
            bind: storage(field, codec)?,
        })
    }
    pub(super) fn node(field: &Field, node: &'a Node) -> PyResult<Self> {
        let meta = field.metadata();
        if (meta.contains_key("gres.domain.schema") || meta.contains_key("gres.domain.name"))
            && !node.domain.as_ref().is_some_and(|(ns, name)| {
                meta.get("gres.domain.schema") == Some(ns)
                    && meta.get("gres.domain.name") == Some(name)
            })
        {
            return Err(error(
                "Arrow domain identity differs from the record attribute",
            ));
        }
        match &node.kind {
            Kind::Scalar(oid) => Self::admit(field, oid.codec().expect("catalog scalar"), None),
            Kind::Spatial(f) => Self::admit(field, Codec::Bytea, Some(f)),
            Kind::Opaque(_) => Err(error("no native binary input for opaque record attribute")),
            kind @ (Kind::Record(_) | Kind::Array(..) | Kind::Range(..) | Kind::Multirange(_)) => {
                if meta.keys().any(|key| key.starts_with("gres.postgres.")) {
                    return Err(error("opaque PostgreSQL text is not binary COPY input"));
                }
                if field.extension_type_name().is_some()
                    || meta.contains_key(geometric::TYPE)
                    || meta.contains_key("gres.postgis")
                    || meta.contains_key(dates::FORMAT)
                    || meta.contains_key(dates::TYPE)
                {
                    return Err(error(
                        "incompatible logical annotation on composite or array input",
                    ));
                }
                if let Kind::Multirange(child) = kind {
                    let DataType::LargeList(item) = field.data_type() else {
                        return Err(error("multirange requires large_list of ranges"));
                    };
                    return Ok(Self {
                        codec: Codec::Bytea,
                        family: None,
                        bind: Binding::Multi(Box::new(Self::node(item, child)?)),
                    });
                }
                if let Kind::Array(e, item) = kind {
                    return Ok(Self {
                        codec: Codec::Bytea,
                        family: None,
                        bind: Binding::Array(Box::new(arrays::ArrayPlan::admit(
                            field, e.wire, item,
                        )?)),
                    });
                }
                let DataType::Struct(fields) = field.data_type() else {
                    return Err(error(
                        "expected Arrow struct for PostgreSQL record or range",
                    ));
                };
                let bind = if let Kind::Record(attrs) = kind {
                    if attrs.len() != fields.len() {
                        return Err(error(
                            "Arrow struct must supply every record attribute exactly once",
                        ));
                    }
                    let indices: HashMap<_, _> = fields
                        .iter()
                        .enumerate()
                        .map(|(i, f)| (f.name(), i))
                        .collect();
                    let mut plan = Vec::with_capacity(attrs.len());
                    for a in attrs.iter() {
                        let i = *indices.get(&a.name).ok_or_else(|| {
                            error("Arrow struct missing a PostgreSQL record attribute")
                        })?;
                        plan.push((
                            i,
                            a.oid,
                            Self::node(fields.get(i).expect("schema index"), &a.node)?,
                        ));
                    }
                    Binding::Record(plan)
                } else if let Kind::Range(_, child) = kind {
                    Binding::Range(Box::new(ranges::RangePlan::admit(fields, child)?))
                } else {
                    unreachable!()
                };
                Ok(Self {
                    codec: Codec::Bytea,
                    family: None,
                    bind,
                })
            },
        }
    }
    pub(super) fn bind(self, array: &'a ArrayRef) -> PyResult<Column<'a>> {
        Ok(Column {
            array,
            input: match self.bind {
                Binding::Geometry(k) => Input::Geometry(
                    geometric::Reader::new(array, k)
                        .ok_or_else(|| error("invalid geometric column"))?,
                ),
                Binding::Network(kind) => Input::Network(
                    networks::Reader::new(array)
                        .ok_or_else(|| error("invalid network address struct"))?,
                    kind,
                ),
                Binding::Dense(precision) => Input::Dense(
                    embeddings::Reader::new(array).ok_or_else(|| error("invalid pgvector list"))?,
                    precision,
                ),
                Binding::Timestamp(kind) => Input::Timestamp(
                    array
                        .as_any()
                        .downcast_ref::<TimestampMicrosecondArray>()
                        .ok_or_else(|| error("Arrow array does not match its schema"))?,
                    kind,
                ),
                Binding::ExactStamp(kind) => Input::ExactStamp(
                    timestamps::Reader::new(array)
                        .ok_or_else(|| error("invalid exact timestamp struct"))?,
                    kind,
                ),
                Binding::Scalar(bind) => bind(array)?,
                Binding::Record(fields) => {
                    let st = array
                        .as_any()
                        .downcast_ref::<StructArray>()
                        .ok_or_else(|| error("expected Arrow record struct"))?;
                    Input::Record(
                        fields
                            .into_iter()
                            .map(|(i, oid, p)| Ok((oid, p.bind(st.column(i))?)))
                            .collect::<PyResult<_>>()?,
                    )
                },
                Binding::Range(plan) => Input::Range(Box::new(plan.bind(array)?)),
                Binding::Multi(plan) => {
                    Input::Multi(Box::new(ranges::MultiInput::bind(array, *plan)?))
                },
                Binding::Array(plan) => Input::Array(Box::new(plan.bind(array)?)),
            },
            codec: self.codec,
            family: self.family,
        })
    }
}
