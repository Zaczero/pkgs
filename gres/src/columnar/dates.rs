//! Exact SQL dates in Arrow: validity is SQL NULL; the discriminator is independent of finite days.
use std::collections::HashMap;
use std::sync::Arc;

use arrow_array::builder::{Int8Builder, Int32Builder};
use arrow_array::{Array as _, ArrayRef, Int8Array, Int32Array, StructArray};
use arrow_buffer::NullBufferBuilder;
use arrow_schema::{DataType, Field, Fields};

use crate::failure::Failure;
use crate::temporal::Date;
use crate::temporal::date::PgDate;

pub(crate) const FORMAT: &str = "gres.temporal";
pub(crate) const TYPE: &str = "gres.temporal.type";
fn fields() -> Fields {
    Fields::from(vec![
        Field::new("days", DataType::Int32, true),
        Field::new("infinity", DataType::Int8, false),
    ])
}
pub(super) fn field(name: &str) -> Field {
    Field::new(name, DataType::Struct(fields()), true).with_metadata(HashMap::from([
        (FORMAT.to_owned(), "exact-v1".to_owned()),
        (TYPE.to_owned(), "pg_catalog.date".to_owned()),
    ]))
}
pub(crate) fn matches(field: &Field) -> bool {
    field
        .metadata()
        .get(FORMAT)
        .is_some_and(|s| s == "exact-v1")
        && field
            .metadata()
            .get(TYPE)
            .is_some_and(|s| s == "pg_catalog.date")
        && field.data_type() == &DataType::Struct(fields())
}

pub(super) struct Builder {
    days: Int32Builder,
    sign: Int8Builder,
    valid: NullBufferBuilder,
}
impl Builder {
    pub(super) fn new() -> Self {
        Self {
            days: Int32Builder::new(),
            sign: Int8Builder::new(),
            valid: NullBufferBuilder::new(0),
        }
    }
    pub(super) fn append(&mut self, date: Option<Date>) {
        self.valid.append(date.is_some());
        let (days, sign) = match date {
            Some(Date::Finite(d)) => (Some(d.days()), 0),
            Some(Date::Negative) => (None, -1),
            Some(Date::Positive) => (None, 1),
            None => (None, 0),
        };
        self.days.append_option(days);
        self.sign.append_value(sign);
    }
    pub(super) fn finish(&mut self) -> ArrayRef {
        Arc::new(StructArray::new(
            fields(),
            vec![Arc::new(self.days.finish()), Arc::new(self.sign.finish())],
            self.valid.finish(),
        ))
    }
}
/// An admitted date column. The enclosing COPY writer skips missing parent rows before reading children.
pub(crate) struct Reader<'a> {
    days: &'a Int32Array,
    sign: &'a Int8Array,
}
impl<'a> Reader<'a> {
    pub(crate) fn new(array: &'a ArrayRef) -> Option<Self> {
        let array = array.as_any().downcast_ref::<StructArray>()?;
        Some(Self {
            days: array.column_by_name("days")?.as_any().downcast_ref()?,
            sign: array.column_by_name("infinity")?.as_any().downcast_ref()?,
        })
    }
    pub(crate) fn read(&self, i: usize) -> Result<Date, Failure> {
        if !self.sign.is_null(i) {
            match (self.sign.value(i), self.days.is_valid(i)) {
                (-1, false) => return Ok(Date::Negative),
                (1, false) => return Ok(Date::Positive),
                (0, true) => {
                    if let Some(d) = PgDate::from_days(self.days.value(i)) {
                        return Ok(Date::Finite(d));
                    }
                },
                _ => {},
            }
        }
        Err(Failure::Encoding(
            "invalid finite date or inconsistent exact Arrow date discriminator",
        ))
    }
}
