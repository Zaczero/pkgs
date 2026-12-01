//! UTC and naive timestamp columns. The native Arrow epoch differs from the exact PostgreSQL epoch.
use std::collections::HashMap;
use std::sync::Arc;

use arrow_array::builder::{Int8Builder, Int64Builder, TimestampMicrosecondBuilder};
use arrow_array::{Array as _, ArrayRef, Int8Array, Int64Array, StructArray};
use arrow_buffer::NullBufferBuilder;
use arrow_schema::{DataType, Field, Fields, TimeUnit};

use super::dates::{FORMAT, TYPE};
use crate::failure::Failure;
use crate::temporal::timestamp::{StampKind, Timestamp};
fn fields() -> Fields {
    vec![
        Field::new("microseconds", DataType::Int64, true),
        Field::new("infinity", DataType::Int8, false),
    ]
    .into()
}
pub(crate) fn field(name: &str, kind: StampKind, exact: bool) -> Field {
    if exact {
        Field::new(name, DataType::Struct(fields()), true).with_metadata(HashMap::from([
            (FORMAT.into(), "exact-v1".into()),
            (TYPE.into(), format!("pg_catalog.{}", kind.sql_name())),
        ]))
    } else {
        Field::new(
            name,
            DataType::Timestamp(
                TimeUnit::Microsecond,
                (kind == StampKind::Utc).then(|| Arc::from("UTC")),
            ),
            true,
        )
    }
}
pub(super) enum Builder {
    Standard(TimestampMicrosecondBuilder),
    Exact(Int64Builder, Int8Builder, NullBufferBuilder),
}
impl Builder {
    pub(super) fn new(kind: StampKind, dtype: &DataType) -> Self {
        if matches!(dtype, DataType::Struct(_)) {
            Self::Exact(
                Int64Builder::new(),
                Int8Builder::new(),
                NullBufferBuilder::new(0),
            )
        } else {
            Self::Standard(
                TimestampMicrosecondBuilder::new()
                    .with_timezone_opt((kind == StampKind::Utc).then_some("UTC")),
            )
        }
    }
    pub(super) fn append(&mut self, value: Option<Timestamp>) -> Result<(), Failure> {
        match self {
            Self::Standard(b) => b.append_option(value.map(Timestamp::unix_micros).transpose()?),
            Self::Exact(count, sign, valid) => {
                valid.append(value.is_some());
                let (us, s) = match value {
                    Some(t @ Timestamp::Finite(_)) => (Some(t.count()), 0),
                    Some(Timestamp::Negative) => (None, -1),
                    Some(Timestamp::Positive) => (None, 1),
                    None => (None, 0),
                };
                count.append_option(us);
                sign.append_value(s);
            },
        }
        Ok(())
    }
    pub(super) fn finish(&mut self) -> ArrayRef {
        match self {
            Self::Standard(b) => Arc::new(b.finish()),
            Self::Exact(count, sign, valid) => Arc::new(StructArray::new(
                fields(),
                vec![Arc::new(count.finish()), Arc::new(sign.finish())],
                valid.finish(),
            )),
        }
    }
}
pub(crate) struct Reader<'a>(&'a Int64Array, &'a Int8Array);
impl<'a> Reader<'a> {
    pub(crate) fn new(a: &'a ArrayRef) -> Option<Self> {
        let a = a.as_any().downcast_ref::<StructArray>()?;
        Some(Self(
            a.column_by_name("microseconds")?.as_any().downcast_ref()?,
            a.column_by_name("infinity")?.as_any().downcast_ref()?,
        ))
    }
    pub(crate) fn read(&self, i: usize, kind: StampKind) -> Option<Timestamp> {
        if self.1.is_null(i) {
            return None;
        }
        match (self.1.value(i), self.0.is_valid(i)) {
            (0, true) => kind.finite(self.0.value(i)),
            (-1, false) => Some(Timestamp::Negative),
            (1, false) => Some(Timestamp::Positive),
            _ => None,
        }
    }
}
