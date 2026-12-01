//! Arrow clock storage: standard microsecond time, full-day exact counts, and fixed-offset local clocks.
use std::collections::HashMap;
use std::sync::Arc;

use arrow_array::builder::{Int32Builder, Int64Builder, Time64MicrosecondBuilder};
use arrow_array::{Array as _, ArrayRef, Int32Array, Int64Array, StructArray};
use arrow_buffer::NullBufferBuilder;
use arrow_schema::{DataType, Field, Fields, TimeUnit};

use super::dates::{FORMAT, TYPE};
use crate::failure::Failure;
use crate::temporal::time::{Clock, PgTime};

const STANDARD: DataType = DataType::Time64(TimeUnit::Microsecond);
fn zoned_fields() -> Fields {
    vec![
        Field::new("time_us", DataType::Int64, false),
        Field::new("offset_seconds", DataType::Int32, false),
    ]
    .into()
}
pub(super) fn field(name: &str, clock: Clock, exact: bool) -> Field {
    let dtype = match (clock, exact) {
        (Clock::Local, false) => STANDARD,
        (Clock::Local, true) => DataType::Int64,
        (Clock::WithOffset, _) => DataType::Struct(zoned_fields()),
    };
    let f = Field::new(name, dtype, true);
    if exact {
        f.with_metadata(HashMap::from([
            (FORMAT.into(), "exact-v1".into()),
            (TYPE.into(), format!("pg_catalog.{}", clock.sql_name())),
        ]))
    } else {
        f
    }
}
pub(crate) fn accepts(input: &Field, clock: Clock, exact: bool) -> bool {
    let expected = field(input.name(), clock, exact);
    input.data_type() == expected.data_type()
        && [TYPE, FORMAT]
            .iter()
            .all(|&k| input.metadata().get(k) == expected.metadata().get(k))
}
/// The enclosing column masks absent rows; neither SQL time type admits infinity.
pub(super) enum Builder {
    Standard(Time64MicrosecondBuilder),
    Exact(Int64Builder),
    Zoned(Int64Builder, Int32Builder, NullBufferBuilder),
}
impl Builder {
    pub(super) fn new(clock: Clock, dtype: &DataType) -> Self {
        match clock {
            Clock::WithOffset => Self::Zoned(
                Int64Builder::new(),
                Int32Builder::new(),
                NullBufferBuilder::new(0),
            ),
            Clock::Local if dtype == &STANDARD => Self::Standard(Time64MicrosecondBuilder::new()),
            Clock::Local => Self::Exact(Int64Builder::new()),
        }
    }
    pub(super) fn append(&mut self, v: Option<PgTime>) -> Result<(), Failure> {
        match self {
            Self::Standard(b) => b.append_option(v.map(PgTime::standard_micros).transpose()?),
            Self::Exact(b) => b.append_option(v.map(PgTime::micros)),
            Self::Zoned(t, z, valid) => {
                t.append_option(v.map(PgTime::micros));
                z.append_option(v.and_then(PgTime::offset));
                valid.append(v.is_some());
            },
        }
        Ok(())
    }
    pub(super) fn finish(&mut self) -> ArrayRef {
        match self {
            Self::Standard(b) => Arc::new(b.finish()),
            Self::Exact(b) => Arc::new(b.finish()),
            Self::Zoned(t, z, valid) => Arc::new(StructArray::new(
                zoned_fields(),
                vec![Arc::new(t.finish()), Arc::new(z.finish())],
                valid.finish(),
            )),
        }
    }
}
/// The admitted struct stores signed seconds east of UTC, not the wire format's west-positive displacement.
pub(crate) struct ZonedReader<'a>(&'a Int64Array, &'a Int32Array);
impl<'a> ZonedReader<'a> {
    pub(crate) fn new(a: &'a ArrayRef) -> Option<Self> {
        let a = a.as_any().downcast_ref::<StructArray>()?;
        Some(Self(
            a.column_by_name("time_us")?.as_any().downcast_ref()?,
            a.column_by_name("offset_seconds")?
                .as_any()
                .downcast_ref()?,
        ))
    }
    pub(crate) fn read(&self, i: usize) -> Option<PgTime> {
        if self.0.is_null(i) || self.1.is_null(i) {
            return None;
        }
        PgTime::from_counts(self.0.value(i), Some(self.1.value(i)))
    }
}
