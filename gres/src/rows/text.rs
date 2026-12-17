//! Native scalar decoding for text-format container fields.
use super::{BitString, Codec, DecimalText, Failure, Hstore, Integer, Interval, Tid, Value};
use crate::bytea;
use crate::pgvector::SparseVector;
use crate::temporal::Date;

pub(super) fn scalar_text(bytes: &[u8]) -> Result<&str, Failure> {
    str::from_utf8(bytes).map_err(|_| Failure::Protocol("invalid UTF-8 in PostgreSQL text scalar"))
}

impl Codec {
    /// Decode PostgreSQL's rendered output, not SQL literal syntax. The storage OID is
    /// only needed when text forms differ despite sharing a binary representation.
    pub(crate) fn decode_text(self, oid: u32, bytes: &[u8]) -> Result<Value, Failure> {
        let invalid = || Failure::Decoding("invalid PostgreSQL text scalar");
        let text = || scalar_text(bytes);
        Ok(match self {
            Self::Geometry(kind) => Value::Geometry(kind.parse(bytes)?),
            Self::Sparse => Value::Sparse(SparseVector::parse(bytes)?),
            Self::Dense(kind) => Value::Dense(kind.parse(bytes)?),
            Self::BoundingBox(kind) => Value::BoundingBox(kind.parse(bytes)?),
            Self::Hstore => Value::Hstore(Hstore::parse(bytes)?),
            Self::Bytea => {
                text()?;
                Value::Bytes(bytea::parse_text(bytes)?)
            },
            Self::Bool => Value::Bool(match text()? {
                "t" => true,
                "f" => false,
                _ => return Err(invalid()),
            }),
            Self::Integer(Integer::I16 | Integer::I32 | Integer::I64) => {
                Value::Int(text()?.parse().map_err(|_| invalid())?)
            },
            Self::Integer(Integer::U64) if oid == Self::PG_LSN => {
                // pg_lsn is two hexadecimal halves of an unsigned integer.
                let (hi, lo) = text()?.split_once('/').ok_or_else(invalid)?;
                Value::UInt(
                    (u64::from(u32::from_str_radix(hi, 16).map_err(|_| invalid())?) << 32)
                        | u64::from(u32::from_str_radix(lo, 16).map_err(|_| invalid())?),
                )
            },
            // reg* types may print a symbolic name. Decode those only with a binary plan.
            Self::Integer(Integer::U32) if Self::registered_object(oid) => {
                text()?;
                return Err(Failure::Unsupported(oid));
            },
            Self::Integer(Integer::U32 | Integer::U64) => {
                Value::UInt(text()?.parse().map_err(|_| invalid())?)
            },
            Self::Tid => Value::Tid(Tid::parse(text()?)?),
            Self::Float4 => Value::Float(f64::from(text()?.parse::<f32>().map_err(|_| invalid())?)),
            Self::Float8 => Value::Float(text()?.parse().map_err(|_| invalid())?),
            Self::Timestamp(kind) => Value::Timestamp(kind.parse(text()?)?),
            Self::Bits => Value::Bits(BitString::parse(text()?)?),
            Self::Network(kind) => Value::Network(kind.parse(text()?)?),
            Self::Time(clock) => Value::Time(clock.parse(text()?)?),
            Self::Interval => Value::Interval(Interval::parse(text()?)?),
            Self::Date => Value::Date(Date::parse(text()?)?),
            Self::Numeric => Value::Decimal(DecimalText(text()?.to_owned())),
            Self::Uuid => Value::Uuid(uuid::Uuid::parse_str(text()?).map_err(|_| invalid())?),
            Self::Mac(kind) => Value::Bytes(kind.decode_text(text()?)?),
            Self::Vector(kind) => Value::Vector(kind.parse(text()?)?),
            Self::Text | Self::Xml | Self::Json(_) | Self::Search(_) => {
                Value::Text(text()?.to_owned())
            },
            Self::Array(_) => {
                text()?;
                return Err(Failure::Unsupported(oid));
            },
        })
    }
}
