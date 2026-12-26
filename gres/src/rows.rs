//! Built-in binary row codecs. A result descriptor is admitted before executing user SQL.
pub(crate) mod bbox;
pub(crate) mod bits;
pub(crate) mod catalog_vector;
pub(crate) mod field;
pub(crate) mod hstore;
use catalog_vector::{Kind as VectorKind, Vector};
use hstore::Hstore;
pub(crate) mod mac;
pub(crate) mod network;
mod output;
use bits::BitString;
use network::{Network, NetworkKind};
mod text;
pub(crate) mod tid;
use tid::Tid;
pub(crate) mod xml;
use pyo3::prelude::*;
use pyo3::pybacked::PyBackedBytes;

use crate::failure::Failure;
use crate::numeric::{self, DecimalText};
use crate::temporal::interval::Interval;
use crate::temporal::time::{Clock, PgTime};
use crate::temporal::timestamp::{StampKind, Timestamp};

/// A Python value detached from its caller. Bind by the server's declared type, never by integer magnitude.
#[derive(IntoPyObject)]
pub(crate) enum Value<B = Vec<u8>> {
    #[pyo3(transparent)]
    Bool(bool),
    #[pyo3(transparent)]
    Int(i64),
    #[pyo3(transparent)]
    UInt(u64),
    #[pyo3(transparent)]
    Float(f64),
    #[pyo3(transparent)]
    Text(String),
    #[pyo3(transparent)]
    Bytes(B),
    #[pyo3(transparent)]
    Uuid(uuid::Uuid),
    #[pyo3(transparent)]
    Tid(Tid),
    #[pyo3(transparent)]
    Geometry(crate::geometric::Geometry),
    #[pyo3(transparent)]
    Vector(Vector),
    #[pyo3(transparent)]
    Hstore(Hstore),
    #[pyo3(transparent)]
    BoundingBox(bbox::Bounds),
    #[pyo3(transparent)]
    Dense(crate::pgvector::Dense),
    #[pyo3(transparent)]
    Sparse(crate::pgvector::SparseVector),
    #[pyo3(transparent)]
    Date(crate::temporal::Date),
    #[pyo3(transparent)]
    Interval(Interval),
    #[pyo3(transparent)]
    Time(PgTime),
    #[pyo3(transparent)]
    Network(Network),
    #[pyo3(transparent)]
    Bits(BitString),
    #[pyo3(transparent)]
    Timestamp(Timestamp),
    #[pyo3(transparent)]
    Decimal(DecimalText),
}
impl Value {
    pub(crate) fn project(
        self,
        py: Python<'_>,
        temporal_exact: bool,
    ) -> PyResult<Bound<'_, PyAny>> {
        use pyo3::IntoPyObjectExt as _;
        if let Self::Date(d) = self {
            d.project(py, temporal_exact)
        } else if let Self::Timestamp(t) = self {
            t.project(py, temporal_exact)
        } else if let Self::Time(v) = self {
            v.project(py, temporal_exact)
        } else if let Self::Interval(v) = self {
            v.project(py, temporal_exact)
        } else {
            self.into_bound_py_any(py)
        }
    }
}
/// Distinguish an unrelated scalar from a UUID whose Python conversion failed.
/// Let PyO3 own the conversion; inspect the class only on the exceptional path.
pub(crate) fn extract_uuid(value: &Bound<'_, PyAny>) -> PyResult<Option<uuid::Uuid>> {
    match value.extract::<uuid::Uuid>() {
        Ok(id) => Ok(Some(id)),
        Err(err) => {
            let py = value.py();
            if err.is_instance_of::<pyo3::exceptions::PyTypeError>(py)
                && !value.is_instance(&py.import("uuid")?.getattr("UUID")?)?
            {
                Ok(None)
            } else {
                Err(err)
            }
        },
    }
}
/// A NumPy scalar's Python equivalent, such as `int` for `numpy.int64`.
fn numpy_item<'py>(value: &Bound<'py, PyAny>) -> Option<Bound<'py, PyAny>> {
    let py = value.py();
    let module = value.get_type().module().ok()?;
    if module.to_str().ok()? != "numpy"
        || value
            .getattr(pyo3::intern!(py, "ndim"))
            .ok()?
            .extract::<usize>()
            .ok()?
            != 0
    {
        return None;
    }
    value.call_method0(pyo3::intern!(py, "item")).ok()
}
impl Value<PyBackedBytes> {
    /// Detach a Python value for `codec`. A NumPy scalar binds as its Python equivalent; it
    /// is recognized only after the value fails as a built-in, so other values pay nothing.
    pub(crate) fn extract(value: &Bound<'_, PyAny>, codec: Option<Codec>) -> PyResult<Self> {
        Self::extract_native(value, codec).or_else(|err| {
            numpy_item(value).map_or_else(|| Err(err), |item| Self::extract_native(&item, codec))
        })
    }
    /// Extract only forms that don't invoke application code. Anything else goes through
    /// ordinary extraction after the preceding rows are acknowledged.
    pub(crate) fn extract_group(value: &Bound<'_, PyAny>, codec: Codec) -> PyResult<Option<Self>> {
        use pyo3::types::{PyBool, PyBytes, PyFloat, PyInt, PyString};
        if codec.json_document() {
            return crate::json::group_document(value).map(|text| text.map(Self::Text));
        }
        // Exact strings select PostgreSQL's native text input (or are rejected as
        // ambiguous for bytea). Other carriers depend on the codec's extraction path.
        let eligible = value.is_exact_instance_of::<PyString>()
            || match codec {
                Codec::Integer(_)
                | Codec::Text
                | Codec::Bool
                | Codec::Float4
                | Codec::Float8
                | Codec::Bytea
                | Codec::Numeric
                | Codec::Xml
                | Codec::Search(_)
                | Codec::Json(_) => {
                    value.is_exact_instance_of::<PyInt>()
                        || value.is_exact_instance_of::<PyBool>()
                        || value.is_exact_instance_of::<PyFloat>()
                        || value.is_exact_instance_of::<PyBytes>()
                },
                Codec::Mac(_) => value.is_exact_instance_of::<PyBytes>(),
                Codec::Uuid => value
                    .cast_exact::<PyBytes>()
                    .is_ok_and(|b| b.as_bytes().len() == 16),
                // These codecs can inspect Python attributes, call conversion methods, or
                // consume protocols. Keep non-text carriers on the ordinary path.
                Codec::Array(_)
                | Codec::Time(_)
                | Codec::Network(_)
                | Codec::Bits
                | Codec::Timestamp(_)
                | Codec::Date
                | Codec::Interval
                | Codec::Tid
                | Codec::Geometry(_)
                | Codec::Vector(_)
                | Codec::Hstore
                | Codec::Dense(_)
                | Codec::Sparse
                | Codec::BoundingBox(_) => false,
            };
        if eligible {
            Self::extract_native(value, Some(codec)).map(Some)
        } else {
            Ok(None)
        }
    }
    fn extract_native(value: &Bound<'_, PyAny>, codec: Option<Codec>) -> PyResult<Self> {
        use pyo3::types::{PyBool, PyBytes, PyFloat, PyInt, PyString};
        if codec.is_some_and(Codec::json_document) {
            return Ok(Self::Text(crate::json::document(value)?));
        }
        // A str is the PostgreSQL text form of any type except bytea, where it would be
        // ambiguous with binary data. Parameters send it for the server's input function;
        // binary-only destinations parse it with `Codec::encode_text_form`.
        if let Some(codec) = codec
            && !codec.text_payload()
            && let Ok(text) = value.cast::<PyString>()
        {
            if matches!(codec, Codec::Bytea) {
                return Err(Failure::Encoding(
                    "bytea parameter requires bytes, not str; encode text with str.encode()",
                )
                .python(false, false));
            }
            return text
                .to_str()
                .map(|s| Self::Text(s.to_owned()))
                .map_err(|_| {
                    Failure::Encoding("string contains an unpaired surrogate").python(false, false)
                });
        }
        if matches!(codec, Some(Codec::Bytea | Codec::Mac(_))) {
            let bytes = crate::bytea::snapshot(value)?;
            if let Some(Codec::Mac(kind)) = codec {
                kind.check_input(&bytes)
                    .map_err(|e| e.python(false, false))?;
            }
            return Ok(Self::Bytes(bytes));
        }
        if matches!(codec, Some(Codec::Sparse)) {
            return crate::pgvector::SparseVector::bind(value).map(Self::Sparse);
        }
        if let Some(Codec::Dense(k)) = codec {
            return k.bind(value).map(Self::Dense);
        }
        if matches!(codec, Some(Codec::Hstore)) {
            return Hstore::bind(value).map(Self::Hstore);
        }
        if let Some(Codec::BoundingBox(kind)) = codec {
            return kind.bind(value).map(Self::BoundingBox);
        }
        if let Some(Codec::Vector(k)) = codec {
            return k.bind(value).map(Self::Vector);
        }
        if let Some(Codec::Geometry(kind)) = codec {
            return kind.bind(value).map(Self::Geometry);
        }
        if matches!(codec, Some(Codec::Tid)) {
            return Tid::bind(value).map(Self::Tid);
        }
        if matches!(codec, Some(Codec::Numeric)) {
            return DecimalText::extract(value, true)?
                .map(Self::Decimal)
                .ok_or_else(|| {
                    Failure::Encoding("numeric parameter requires Decimal, int, float or str")
                        .python(false, false)
                });
        }
        if matches!(codec, Some(Codec::Interval)) {
            return Interval::extract(value, true)?
                .map(Self::Interval)
                .ok_or_else(|| {
                    Failure::Encoding(
                        "interval parameter requires Interval, timedelta, Infinity or str",
                    )
                    .python(false, false)
                });
        }
        if let Some(Codec::Timestamp(kind)) = codec {
            return kind.bind(value).map(Self::Timestamp);
        }
        if matches!(codec, Some(Codec::Bits)) {
            return BitString::bind(value).map(Self::Bits);
        }
        if let Some(Codec::Network(kind)) = codec {
            return kind.bind(value).map(Self::Network);
        }
        if let Some(Codec::Time(clock)) = codec {
            return clock.bind(value).map(Self::Time);
        }
        if matches!(codec, Some(Codec::Date)) {
            return crate::temporal::Date::extract(value, true)?
                .map(Self::Date)
                .ok_or_else(|| {
                    Failure::Encoding("date parameter requires date, PgDate, Infinity or str")
                        .python(false, false)
                });
        }
        if matches!(codec, Some(Codec::Uuid)) {
            // The 16 raw bytes of `uuid.UUID.bytes`.
            if let Ok(raw) = value.cast::<PyBytes>()
                && let Ok(id) = uuid::Uuid::from_slice(raw.as_bytes())
            {
                return Ok(Self::Uuid(id));
            }
            return extract_uuid(value)?.map(Self::Uuid).ok_or_else(|| {
                Failure::Encoding("uuid parameter requires uuid.UUID, str or 16 bytes")
                    .python(false, false)
            });
        }
        if value.is_instance_of::<PyBool>() {
            value.extract().map(Self::Bool)
        } else if value.is_instance_of::<PyInt>() {
            if matches!(codec, Some(Codec::Integer(Integer::U32 | Integer::U64))) {
                value.extract::<u64>().map(Self::UInt).map_err(|_| {
                    Failure::Encoding("integer exceeds unsigned range").python(false, false)
                })
            } else {
                value.extract().map(Self::Int).map_err(|_| {
                    Failure::Encoding("integer exceeds bigint range").python(false, false)
                })
            }
        } else if value.is_instance_of::<PyFloat>() {
            value.extract().map(Self::Float)
        } else if value.is_instance_of::<PyString>() {
            // Only an unpaired surrogate prevents a str from being viewed as UTF-8.
            value.extract().map(Self::Text).map_err(|_| {
                Failure::Encoding("string contains an unpaired surrogate").python(false, false)
            })
        } else if value.is_instance_of::<PyBytes>() {
            crate::bytea::snapshot(value).map(Self::Bytes)
        } else {
            Err(Failure::Encoding("unsupported parameter value").python(false, false))
        }
    }
}
/// PostgreSQL integer wire formats, including unsigned catalog identities and WAL positions.
#[derive(Clone, Copy)]
pub(crate) enum Integer {
    I16,
    I32,
    I64,
    U32,
    U64,
}
impl Integer {
    /// Write exactly the admitted destination width. The intermediate represents every Arrow integer.
    pub(crate) fn encode<T>(self, n: i128, write: impl FnOnce(&[u8]) -> T) -> Result<T, Failure> {
        macro_rules! put {
            ($t:ty,$msg:literal) => {
                write(
                    &<$t>::try_from(n)
                        .map_err(|_| Failure::Encoding($msg))?
                        .to_be_bytes(),
                )
            };
        }
        Ok(match self {
            Self::I16 => put!(i16, "integer exceeds smallint (int2) range"),
            Self::I32 => put!(i32, "integer exceeds integer (int4) range"),
            Self::I64 => put!(i64, "integer exceeds bigint range"),
            Self::U32 => put!(u32, "integer exceeds unsigned 32-bit range"),
            Self::U64 => put!(u64, "integer exceeds unsigned 64-bit range"),
        })
    }
}
#[derive(Clone, Copy)]
pub(crate) enum Codec {
    Array(crate::array::ElementType),
    Bool,
    Integer(Integer),
    Json(crate::json::Format),
    Numeric,
    Float4,
    Float8,
    Text,
    Xml,
    /// Server-rendered search syntax; its binary representation is not UTF-8 text.
    Search(&'static str),
    Bytea,
    Mac(mac::Mac),
    Time(Clock),
    Network(NetworkKind),
    Bits,
    Timestamp(StampKind),
    Date,
    Interval,
    Uuid,
    Tid,
    Geometry(crate::geometric::Kind),
    Vector(VectorKind),
    Hstore,
    Dense(crate::pgvector::Precision),
    Sparse,
    /// PostGIS `box2d` or `box3d`, which PostGIS exchanges only as text.
    BoundingBox(bbox::Kind),
}
/// Whether a type OID is a registered-object alias such as `regclass`; composite and array
/// codecs read these as numeric OIDs in binary and symbolic names in text.
#[pyfunction]
pub(crate) const fn registered_object(oid: u32) -> bool {
    Codec::registered_object(oid)
}

impl Codec {
    const PG_LSN: u32 = 3220;
    /// Whether a Python tuple is a scalar input to this codec. Classify every new codec
    /// alongside its scalar input contract, before array planning chooses its axes.
    pub(crate) const fn accepts_tuple(self) -> bool {
        match self {
            Self::Json(_) => self.json_document(),
            // Bounds and dense/catalog vectors accept their component sequences.
            Self::BoundingBox(_) | Self::Dense(_) | Self::Vector(_) | Self::Tid => true,
            Self::Array(_)
            | Self::Bool
            | Self::Integer(_)
            | Self::Numeric
            | Self::Float4
            | Self::Float8
            | Self::Text
            | Self::Xml
            | Self::Search(_)
            | Self::Bytea
            | Self::Mac(_)
            | Self::Time(_)
            | Self::Network(_)
            | Self::Bits
            | Self::Timestamp(_)
            | Self::Date
            | Self::Interval
            | Self::Uuid
            | Self::Geometry(_)
            | Self::Hstore
            | Self::Sparse => false,
        }
    }
    /// Whether a `str` is already this codec's wire payload. For every other type a `str` is
    /// the PostgreSQL text form: a parameter sends it in text format for the server's input
    /// function, and a binary-only destination parses it with `encode_text_form`.
    pub(crate) const fn text_payload(self) -> bool {
        matches!(
            self,
            Self::Text | Self::Xml | Self::Search(_) | Self::Json(_)
        )
    }
    /// Whether the type has no binary I/O, so parameters and results always travel as text.
    pub(crate) const fn text_only(self) -> bool {
        matches!(self, Self::BoundingBox(_))
    }
    /// Encode a value's PostgreSQL text form where only binary is possible: binary COPY and
    /// composite fields. Accepts the form PostgreSQL itself prints, plus ISO 8601 `T` and `Z`.
    fn encode_text_form(
        self,
        text: &str,
        buf: &mut bytes::BytesMut,
        limit: Option<u32>,
        scratch: &mut (String, Vec<u8>),
    ) -> Result<(), Failure> {
        let text = text.trim();
        let bad = || Failure::Encoding(self.text_form_error());
        let value: Value<PyBackedBytes> = match self {
            Self::Bool => Value::Bool(match text.to_ascii_lowercase().as_str() {
                "t" | "true" | "y" | "yes" | "on" | "1" => true,
                "f" | "false" | "n" | "no" | "off" | "0" => false,
                _ => return Err(bad()),
            }),
            Self::Integer(Integer::U32 | Integer::U64) => {
                Value::UInt(text.parse().map_err(|_| bad())?)
            },
            Self::Integer(_) => Value::Int(text.parse().map_err(|_| bad())?),
            Self::Float4 | Self::Float8 => Value::Float(text.parse().map_err(|_| bad())?),
            Self::Numeric => Value::Decimal(DecimalText(text.to_owned())),
            Self::Uuid => Value::Uuid(uuid::Uuid::parse_str(text).map_err(|_| bad())?),
            Self::Date => Value::Date(crate::temporal::Date::parse(text).map_err(|_| bad())?),
            Self::Timestamp(kind) => {
                let mut iso = text.replacen('T', " ", 1);
                if matches!(kind, StampKind::Utc) && iso.ends_with('Z') {
                    iso.pop();
                    iso.push_str("+00");
                }
                Value::Timestamp(kind.parse(&iso).map_err(|_| bad())?)
            },
            Self::Time(clock) => Value::Time(clock.parse(text).map_err(|_| bad())?),
            Self::Interval => Value::Interval(Interval::parse(text).map_err(|_| bad())?),
            Self::Network(kind) => Value::Network(kind.parse(text).map_err(|_| bad())?),
            Self::Bits => Value::Bits(BitString::parse(text).map_err(|_| bad())?),
            Self::Tid => Value::Tid(Tid::parse(text).map_err(|_| bad())?),
            Self::Vector(kind) => Value::Vector(kind.parse(text).map_err(|_| bad())?),
            Self::Geometry(kind) => {
                Value::Geometry(kind.parse(text.as_bytes()).map_err(|_| bad())?)
            },
            Self::Dense(kind) => Value::Dense(kind.parse(text.as_bytes()).map_err(|_| bad())?),
            Self::Sparse => Value::Sparse(
                crate::pgvector::SparseVector::parse(text.as_bytes()).map_err(|_| bad())?,
            ),
            Self::Hstore => Value::Hstore(Hstore::parse(text.as_bytes()).map_err(|_| bad())?),
            Self::Mac(kind) => {
                let bytes = kind.decode_text(text).map_err(|_| bad())?;
                return field::append_payload(buf, [&bytes], limit);
            },
            Self::Array(_)
            | Self::BoundingBox(_)
            | Self::Bytea
            | Self::Text
            | Self::Xml
            | Self::Search(_)
            | Self::Json(_) => return Err(bad()),
        };
        self.encode_binary(&value, buf, limit, scratch)
    }
    /// Say which text a binary-only destination could not parse.
    const fn text_form_error(self) -> &'static str {
        match self {
            Self::Bool => "str is not a boolean (true/false, t/f, yes/no, on/off or 1/0)",
            Self::Integer(_) => "str is not an integer",
            Self::Float4 | Self::Float8 => "str is not a floating-point number",
            Self::Numeric => "str is not a numeric value",
            Self::Uuid => "str is not a UUID",
            Self::Date => "str is not an ISO date such as 2026-01-31",
            Self::Timestamp(_) => "str is not an ISO timestamp such as 2026-01-31 12:00:00+00",
            Self::Time(_) => "str is not an ISO time of day such as 12:00:00",
            Self::Interval => {
                "str is not an interval in PostgreSQL output form such as 1 day 02:00:00"
            },
            Self::Network(_) => "str is not a network address such as 192.0.2.1/24",
            Self::Bits => "str is not a bit string of 0 and 1",
            Self::Mac(_) => "str is not a MAC address",
            Self::Array(_) => "binary COPY and composite fields need a list for an array, not str",
            Self::Bytea => "bytea needs bytes, not str",
            Self::BoundingBox(_) => "box2d and box3d have no binary input",
            Self::Tid
            | Self::Vector(_)
            | Self::Geometry(_)
            | Self::Dense(_)
            | Self::Sparse
            | Self::Hstore
            | Self::Text
            | Self::Xml
            | Self::Search(_)
            | Self::Json(_) => "str is not in this type's PostgreSQL text form",
        }
    }
    /// Built-ins carried as rendered strings in Arrow, not parsed application documents.
    pub(crate) const fn rendered_type(self) -> Option<&'static str> {
        match self {
            Self::Search(name) => Some(name),
            Self::Xml => Some("xml"),
            Self::Json(crate::json::Format::JsonPath) => Some("jsonpath"),
            Self::Array(_)
            | Self::Bool
            | Self::Integer(_)
            | Self::Json(_)
            | Self::Numeric
            | Self::Float4
            | Self::Float8
            | Self::Text
            | Self::Bytea
            | Self::Mac(_)
            | Self::Time(_)
            | Self::Network(_)
            | Self::Bits
            | Self::Timestamp(_)
            | Self::Date
            | Self::Interval
            | Self::Uuid
            | Self::Geometry(_)
            | Self::Tid
            | Self::Vector(_)
            | Self::Hstore
            | Self::Dense(_)
            | Self::Sparse
            | Self::BoundingBox(_) => None,
        }
    }

    /// Only json and jsonb carry documents; jsonpath carries an expression in UTF-8.
    pub(crate) const fn json_document(self) -> bool {
        matches!(
            self,
            Self::Json(crate::json::Format::Json | crate::json::Format::Jsonb)
        )
    }
    /// Registered-object types accept symbolic names in text format and numeric OIDs in binary.
    /// `regdatabase` (6490) arrived in PostgreSQL 19.
    pub(crate) const fn registered_object(oid: u32) -> bool {
        matches!(
            oid,
            24 | 2202..=2206 | 3734 | 3769 | 4089 | 4096 | 4191 | 6490
        )
    }
    pub(crate) const fn from_oid(oid: u32) -> Option<Self> {
        Some(match oid {
            16 => Self::Bool,
            17 => Self::Bytea,
            20 => Self::Integer(Integer::I64),
            21 => Self::Integer(Integer::I16),
            23 => Self::Integer(Integer::I32),
            // oid, xid, cid and the registered-object aliases share the unsigned OID wire format.
            26 | 28 | 29 => Self::Integer(Integer::U32),
            id if Self::registered_object(id) => Self::Integer(Integer::U32),
            // pg_lsn, xid8, oid8
            Self::PG_LSN | 5069 | 6437 => Self::Integer(Integer::U64),
            22 => Self::Vector(VectorKind::Int2),
            30 => Self::Vector(VectorKind::Oid),
            27 => Self::Tid,
            142 => Self::Xml,
            19 | 25 | 1042 | 1043 => Self::Text,
            700 => Self::Float4,
            701 => Self::Float8,
            numeric::OID => Self::Numeric,
            1560 | 1562 => Self::Bits,
            650 => Self::Network(NetworkKind::Cidr),
            869 => Self::Network(NetworkKind::Inet),
            1082 => Self::Date,
            1114 => Self::Timestamp(StampKind::Naive),
            1184 => Self::Timestamp(StampKind::Utc),
            1083 => Self::Time(Clock::Local),
            1266 => Self::Time(Clock::WithOffset),
            1186 => Self::Interval,
            774 => Self::Mac(mac::Mac::Eui64),
            829 => Self::Mac(mac::Mac::Eui48),
            2950 => Self::Uuid,
            114 => Self::Json(crate::json::Format::Json),
            3802 => Self::Json(crate::json::Format::Jsonb),
            3614 => Self::Search("tsvector"),
            3615 => Self::Search("tsquery"),
            4072 => Self::Json(crate::json::Format::JsonPath),
            _ => return crate::geometric::Kind::codec(oid),
        })
    }
    pub(crate) fn encode(
        self,
        v: &Value<PyBackedBytes>,
        buf: &mut bytes::BytesMut,
        limit: Option<u32>,
    ) -> Result<(), Failure> {
        use bytes::BufMut as _;
        match (self, v) {
            (Self::Text | Self::Xml | Self::Search(_) | Self::Json(_), Value::Text(text)) => {
                self.append_text(buf, text, limit)?;
            },
            (Self::Interval, Value::Interval(v)) => buf.extend_from_slice(&v.wire()),
            (Self::Timestamp(_), Value::Timestamp(t)) => buf.put_i64(t.count()),
            (Self::Bits, Value::Bits(bits)) => {
                let count = i32::try_from(bits.len())
                    .map_err(|_| Failure::Encoding("bit count exceeds int32 wire range"))?;
                field::append_payload(buf, [&count.to_be_bytes(), bits.bytes_ref()], limit)?;
            },
            (Self::Network(_), Value::Network(n)) => n.wire(|header, address| {
                buf.extend_from_slice(header);
                buf.extend_from_slice(address);
            }),
            (Self::Time(clock), Value::Time(t)) if clock == t.kind() => t.wire(|t, z| {
                buf.extend_from_slice(t);
                buf.extend_from_slice(z);
            }),
            (Self::Date, Value::Date(d)) => buf.put_i32(d.days()),
            (Self::Numeric, Value::Decimal(n)) => {
                field::append_payload(buf, [n.0.as_bytes()], limit)?;
            },
            (Self::Bool, Value::Bool(n)) => buf.put_u8(u8::from(*n)),
            (Self::Uuid, Value::Uuid(id)) => buf.extend_from_slice(id.as_bytes()),
            (Self::Bytea | Self::Array(_) | Self::Mac(_), Value::Bytes(b)) => {
                field::append_payload(buf, [b], limit)?;
            },
            (Self::Integer(kind), Value::Int(n)) => {
                kind.encode((*n).into(), |b| buf.extend_from_slice(b))?;
            },
            (Self::Integer(kind), Value::UInt(n)) => {
                kind.encode((*n).into(), |b| buf.extend_from_slice(b))?;
            },
            // A whole float, as pandas yields for an integer column holding NULLs, is exact.
            (Self::Integer(kind), Value::Float(n)) => {
                if n.fract() != 0.0 {
                    return Err(Failure::Encoding(
                        "integer parameter requires a whole number",
                    ));
                }
                kind.encode(*n as i128, |b| buf.extend_from_slice(b))?;
            },
            (Self::Float4, Value::Float(n)) => buf.put_f32(*n as f32),
            (Self::Float8, Value::Float(n)) => buf.put_f64(*n),
            // An int binds to a float parameter only when the conversion keeps its value.
            (Self::Float4, Value::Int(n)) => {
                let value = *n as f32;
                if value as i128 != i128::from(*n) {
                    return Err(Failure::Encoding(
                        "integer is not exactly representable as real (float4)",
                    ));
                }
                buf.put_f32(value);
            },
            (Self::Float8, Value::Int(n)) => {
                let value = *n as f64;
                if value as i128 != i128::from(*n) {
                    return Err(Failure::Encoding(
                        "integer is not exactly representable as double precision (float8)",
                    ));
                }
                buf.put_f64(value);
            },
            (Self::Sparse, Value::Sparse(v)) => v.wire(buf, limit)?,
            (Self::Dense(_), Value::Dense(v)) => v.write(buf, limit)?,
            (Self::Hstore, Value::Hstore(h)) => h.binary(buf, limit)?,
            // A text-only type: parameters bind in text format, so the payload is its input text.
            (Self::BoundingBox(_), Value::BoundingBox(b)) => {
                let mut text = String::new();
                b.text(&mut text);
                field::append_payload(buf, [text.as_bytes()], limit)?;
            },
            (Self::Vector(_), Value::Vector(v)) => v.write_text(buf, limit)?,
            (Self::Geometry(_), Value::Geometry(g)) => g.wire(buf, limit)?,
            (Self::Tid, Value::Tid(t)) => buf.extend_from_slice(&t.wire()),
            _ => return Err(Failure::Encoding(self.expected())),
        }
        Ok(())
    }
    /// Name the Python type a mismatched parameter needed, for the types whose input is
    /// not already checked with a specific message during extraction.
    const fn expected(self) -> &'static str {
        match self {
            Self::Bool => "boolean parameter requires bool or str",
            Self::Integer(_) => "integer parameter requires int or str",
            Self::Float4 | Self::Float8 => "floating-point parameter requires float, int or str",
            Self::Text | Self::Xml | Self::Search(_) => "text parameter requires str",
            Self::Bytea => "bytea parameter requires a bytes-like object",
            Self::BoundingBox(kind) => kind.expected(),
            Self::Array(_)
            | Self::Json(_)
            | Self::Numeric
            | Self::Mac(_)
            | Self::Time(_)
            | Self::Network(_)
            | Self::Bits
            | Self::Timestamp(_)
            | Self::Date
            | Self::Interval
            | Self::Uuid
            | Self::Tid
            | Self::Geometry(_)
            | Self::Vector(_)
            | Self::Hstore
            | Self::Dense(_)
            | Self::Sparse => "parameter does not match the PostgreSQL destination type",
        }
    }
    /// Encode a binary container field; unlike top-level numeric binds this uses base-10000 digits.
    fn encode_binary(
        self,
        v: &Value<PyBackedBytes>,
        buf: &mut bytes::BytesMut,
        limit: Option<u32>,
        scratch: &mut (String, Vec<u8>),
    ) -> Result<(), Failure> {
        if matches!(self, Self::Search(_)) {
            return Err(Failure::Encoding(
                "text-search syntax requires a text parameter or text COPY; binary COPY requires binary data",
            ));
        }
        if let Value::Text(text) = v
            && !self.text_payload()
        {
            return self.encode_text_form(text, buf, limit, scratch);
        }
        if let (Self::Vector(_), Value::Vector(v)) = (self, v) {
            return v.binary(buf, limit);
        }
        if let (Self::Numeric, Value::Decimal(decimal)) = (self, v) {
            numeric::pack_text(&decimal.0, &mut scratch.0, &mut scratch.1)?;
            field::append_payload(buf, [&scratch.1], limit)
        } else {
            self.encode(v, buf, limit)
        }
    }
    pub(crate) fn decode_binary(self, b: &[u8]) -> Result<Value, Failure> {
        if matches!(self, Self::Search(_)) {
            return Err(Failure::Protocol(
                "text-search output requires server text format",
            ));
        }
        if self.text_only() {
            return Err(Failure::Protocol("box2d and box3d have no binary output"));
        }
        if matches!(self, Self::Numeric) {
            let mut text = String::new();
            numeric::unpack(b, &mut text)?;
            Ok(Value::Decimal(DecimalText(text)))
        } else {
            self.decode(b)
        }
    }
    fn decode(self, b: &[u8]) -> Result<Value, Failure> {
        Ok(match self {
            Self::Interval => Value::Interval(Interval::unpack(b)?),
            Self::Timestamp(k) => Value::Timestamp(k.unpack(i64::parse(b)?)?),
            Self::Bits => Value::Bits(BitString::unpack(b)?),
            Self::Network(kind) => Value::Network(kind.unpack(b)?),
            Self::Time(clock) => Value::Time(clock.unpack(b)?),
            Self::Date => Value::Date(crate::temporal::Date::unpack(i32::parse(b)?)?),
            Self::Json(format) => Value::Text(format.text(b)?.into()),
            Self::Numeric => Value::Decimal(DecimalText(<&str>::parse(b)?.to_owned())),
            Self::Bool => Value::Bool(bool::parse(b)?),
            Self::Integer(Integer::I16) => Value::Int(i16::parse(b)?.into()),
            Self::Integer(Integer::I32) => Value::Int(i32::parse(b)?.into()),
            Self::Integer(Integer::I64) => Value::Int(i64::parse(b)?),
            Self::Integer(Integer::U32) => Value::UInt(u32::parse(b)?.into()),
            Self::Integer(Integer::U64) => Value::UInt(u64::parse(b)?),
            Self::Float4 => Value::Float(f32::parse(b)?.into()),
            Self::Float8 => Value::Float(f64::parse(b)?),
            Self::Sparse => Value::Sparse(crate::pgvector::SparseVector::unpack(b)?),
            Self::Dense(k) => Value::Dense(k.unpack(b)?),
            Self::Hstore => Value::Hstore(Hstore::unpack(b)?),
            // Results arrive in the format the Bind requested, which is text for a text-only type.
            Self::BoundingBox(k) => Value::BoundingBox(k.parse(b)?),
            Self::Vector(k) => Value::Vector(k.unpack(b)?),
            Self::Geometry(k) => Value::Geometry(k.unpack(b)?),
            Self::Tid => Value::Tid(Tid::unpack(b)?),
            Self::Text | Self::Xml | Self::Search(_) => Value::Text(<&str>::parse(b)?.into()),
            Self::Bytea | Self::Array(_) => Value::Bytes(b.to_vec()),
            Self::Mac(kind) => {
                if b.len() != usize::from(kind.width()) {
                    return Err(Failure::Protocol("invalid binary MAC address width"));
                }
                Value::Bytes(b.to_vec())
            },
            Self::Uuid => Value::Uuid(
                uuid::Uuid::from_slice(b)
                    .map_err(|_| Failure::Protocol("invalid binary UUID width"))?,
            ),
        })
    }
}
/// Borrow or decode one non-null binary field at its declared width. Row and Arrow sinks share wire semantics.
pub(crate) trait WireValue<'a>: Sized {
    fn parse(bytes: &'a [u8]) -> Result<Self, Failure>;
}
macro_rules! fixed {($($t:ty),+) => {$(impl WireValue<'_> for $t {fn parse(bytes:&[u8])->Result<Self,Failure>{Ok(Self::from_be_bytes(bytes.try_into().map_err(|_|Failure::Protocol("invalid binary numeric width"))?))}})+};}
fixed!(i16, i32, i64, u32, u64, f32, f64);
impl WireValue<'_> for bool {
    fn parse(bytes: &[u8]) -> Result<Self, Failure> {
        match bytes {
            [0] => Ok(false),
            [1] => Ok(true),
            _ => Err(Failure::Protocol("invalid binary boolean")),
        }
    }
}
impl<'a> WireValue<'a> for &'a str {
    #[inline]
    fn parse(bytes: &'a [u8]) -> Result<Self, Failure> {
        if bytes.is_ascii() {
            // SAFETY: ASCII bytes are always valid UTF-8.
            return Ok(unsafe { str::from_utf8_unchecked(bytes) });
        }
        str::from_utf8(bytes).map_err(|_| Failure::Protocol("invalid UTF-8 text field"))
    }
}
/// Bounded parser for a single already-framed backend payload.
pub(crate) struct Fields<'a>(pub(crate) &'a [u8]);
impl<'a> Fields<'a> {
    #[inline]
    const fn take<const N: usize>(&mut self) -> Result<[u8; N], Failure> {
        let Some((v, rest)) = self.0.split_first_chunk::<N>() else {
            return Err(Failure::Protocol("truncated backend field"));
        };
        self.0 = rest;
        Ok(*v)
    }
    #[inline]
    pub(crate) fn value(&mut self) -> Result<Option<&'a [u8]>, Failure> {
        let size = i32::from_be_bytes(self.take()?);
        if size == -1 {
            return Ok(None);
        }
        let Some((value, rest)) = usize::try_from(size)
            .ok()
            .and_then(|n| self.0.split_at_checked(n))
        else {
            return Err(Failure::Protocol("invalid field length"));
        };
        self.0 = rest;
        Ok(Some(value))
    }
    /// Classify a signed DataRow field length against remaining frame bytes and optional
    /// `max_value_bytes` limit. Shared by resident-frame and streaming DataRow readers.
    pub(crate) fn admit_field_len(
        size: i32,
        remaining: u64,
        limit: Option<u32>,
        malformed: &'static str,
    ) -> Result<FieldLen, Failure> {
        if size == -1 {
            return Ok(FieldLen::Null);
        }
        let bytes = u32::try_from(size).map_err(|_| Failure::Protocol(malformed))?;
        if u64::from(bytes) > remaining {
            return Err(Failure::Protocol(malformed));
        }
        if limit.is_some_and(|max| bytes > max) {
            return Ok(FieldLen::ExceedsLimit);
        }
        Ok(FieldLen::Bytes(bytes))
    }
    /// Enforce the same per-field budget as the incremental reader on a complete DataRow.
    pub(crate) fn check_value_sizes(mut self, limit: u32) -> Result<(), Failure> {
        for index in 0..self.count()? {
            let size = i32::from_be_bytes(self.take()?);
            match Self::admit_field_len(
                size,
                self.0.len() as u64,
                Some(limit),
                "invalid field length",
            )? {
                FieldLen::Null => {},
                FieldLen::Bytes(bytes) => {
                    let (_, rest) = self.0.split_at(bytes as usize);
                    self.0 = rest;
                },
                FieldLen::ExceedsLimit => {
                    return Err(
                        Failure::Decoding("result field exceeds max_value_bytes").at_column(index)
                    );
                },
            }
        }
        self.finish()
    }
    #[inline]
    pub(crate) fn count(&mut self) -> Result<usize, Failure> {
        Ok(usize::from(u16::from_be_bytes(self.take()?)))
    }
    #[inline]
    pub(crate) fn oid(&mut self) -> Result<u32, Failure> {
        Ok(u32::from_be_bytes(self.take()?))
    }
    #[inline]
    pub(crate) const fn finish(self) -> Result<(), Failure> {
        if self.0.is_empty() {
            Ok(())
        } else {
            Err(Failure::Protocol("trailing bytes in backend message"))
        }
    }
}
/// Outcome of admitting a single signed DataRow field length word.
pub(crate) enum FieldLen {
    Null,
    Bytes(u32),
    ExceedsLimit,
}

/// One result layout, in projection order. Name uniqueness is required only for named rows.
#[derive(Default)]
pub(crate) struct Layout {
    pub(crate) names: Vec<String>,
    pub(crate) oids: Vec<u32>,
    pub(crate) typmods: Vec<i32>,
}
impl Layout {
    pub(crate) fn parse(data: &[u8], named: bool) -> Result<Self, Failure> {
        let mut f = Fields(data);
        let n = f.count()?;
        let mut names = Vec::with_capacity(n);
        let mut oids = Vec::with_capacity(n);
        let mut typmods = Vec::with_capacity(n);
        for _ in 0..n {
            let (name, rest) =
                f.0.split_once(|&c| c == 0)
                    .ok_or_else(|| Failure::Protocol("unterminated column name"))?;
            f.0 = rest;
            let name =
                str::from_utf8(name).map_err(|_| Failure::Protocol("invalid column name"))?;
            names.push(name.to_owned());
            f.take::<6>()?;
            let oid = f.oid()?;
            oids.push(oid);
            f.take::<2>()?;
            typmods.push(i32::from_be_bytes(f.take()?));
            f.take::<2>()?;
        }
        f.finish()?;
        if named && n > 1 {
            let mut unique = std::collections::HashSet::with_capacity(n);
            if names.iter().any(|s| !unique.insert(s)) {
                return Err(Failure::Shape(
                    "duplicate result name; use row=tuple or SQL aliases",
                ));
            }
        }
        Ok(Self {
            names,
            oids,
            typmods,
        })
    }
    pub(crate) fn append_row(
        codecs: &[Codec],
        data: &[u8],
        row: &mut Vec<Option<Value>>,
    ) -> Result<(), Failure> {
        let mut f = Fields(data);
        if f.count()? != codecs.len() {
            return Err(Failure::Protocol(
                "row width does not match result descriptor",
            ));
        }
        row.reserve(codecs.len());
        for (index, &codec) in codecs.iter().enumerate() {
            row.push(
                f.value()?
                    .map(|b| codec.decode(b))
                    .transpose()
                    .map_err(|e| e.at_column(index))?,
            );
        }
        f.finish()
    }
}
