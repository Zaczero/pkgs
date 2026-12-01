//! PostgreSQL interval component columns. A NULL parent masks all its children.
use std::collections::HashMap;
use std::sync::Arc;

use arrow_array::builder::{Int8Builder, Int32Builder, Int64Builder};
use arrow_array::{Array as _, ArrayRef, Int8Array, Int32Array, Int64Array, StructArray};
use arrow_buffer::{IntervalMonthDayNano, NullBufferBuilder};
use arrow_schema::{DataType, Field, Fields};

use super::dates::{FORMAT, TYPE};
use crate::failure::Failure;
use crate::temporal::interval::Interval;
pub(crate) const NANO: DataType = DataType::Interval(arrow_schema::IntervalUnit::MonthDayNano);
/// Arrow and PostgreSQL both retain months and days. Convert only the elapsed field, exactly.
pub(crate) fn nanos(v: Interval) -> Result<IntervalMonthDayNano, Failure> {
    let ns = v
        .microseconds
        .checked_mul(1000)
        .ok_or(Failure::Decoding("interval exceeds Arrow nanosecond range"))?;
    Ok(IntervalMonthDayNano::new(v.months, v.days, ns))
}
pub(crate) const fn from_nanos(v: IntervalMonthDayNano) -> Result<Interval, Failure> {
    if v.nanoseconds % 1000 != 0 {
        return Err(Failure::Encoding(
            "interval nanoseconds must be a whole number of microseconds",
        ));
    }
    Ok(Interval::parts(v.months, v.days, v.nanoseconds / 1000))
}
fn fields(exact: bool) -> Fields {
    let mut f = vec![
        Field::new("months", DataType::Int32, exact),
        Field::new("days", DataType::Int32, exact),
        Field::new("microseconds", DataType::Int64, exact),
    ];
    if exact {
        f.push(Field::new("infinity", DataType::Int8, false));
    }
    f.into()
}
pub(super) fn field(name: &str, exact: bool) -> Field {
    let field = Field::new(name, DataType::Struct(fields(exact)), true);
    if exact {
        field.with_metadata(HashMap::from([
            (FORMAT.to_owned(), "exact-v1".into()),
            (TYPE.to_owned(), "pg_catalog.interval".into()),
        ]))
    } else {
        field
    }
}
pub(crate) fn accepts(field: &Field, exact: bool) -> bool {
    field.data_type() == &DataType::Struct(fields(exact))
        && (!exact
            || (field
                .metadata()
                .get(FORMAT)
                .is_some_and(|s| s == "exact-v1")
                && field
                    .metadata()
                    .get(TYPE)
                    .is_some_and(|s| s == "pg_catalog.interval")))
}
pub(super) struct Builder {
    months: Int32Builder,
    days: Int32Builder,
    us: Int64Builder,
    sign: Option<Int8Builder>,
    valid: NullBufferBuilder,
}
impl Builder {
    pub(super) fn new(dtype: &DataType) -> Self {
        let exact = matches!(dtype,DataType::Struct(f) if f.len()==4);
        Self {
            months: Int32Builder::new(),
            days: Int32Builder::new(),
            us: Int64Builder::new(),
            sign: exact.then(Int8Builder::new),
            valid: NullBufferBuilder::new(0),
        }
    }
    pub(super) fn append(&mut self, v: Option<Interval>) -> Result<(), Failure> {
        let s = v.map_or(0, Interval::sign);
        if let Some(sign) = &mut self.sign {
            sign.append_value(s);
        } else if s != 0 {
            return Err(Failure::Decoding(
                "infinite interval requires exact Arrow temporal storage",
            ));
        }
        self.valid.append(v.is_some());
        let v = v.filter(|_| s == 0);
        self.months.append_option(v.map(|v| v.months));
        self.days.append_option(v.map(|v| v.days));
        self.us.append_option(v.map(|v| v.microseconds));
        Ok(())
    }
    pub(super) fn finish(&mut self) -> ArrayRef {
        let mut values: Vec<ArrayRef> = vec![
            Arc::new(self.months.finish()),
            Arc::new(self.days.finish()),
            Arc::new(self.us.finish()),
        ];
        if let Some(sign) = &mut self.sign {
            values.push(Arc::new(sign.finish()));
        }
        Arc::new(StructArray::new(
            fields(self.sign.is_some()),
            values,
            self.valid.finish(),
        ))
    }
}
pub(crate) struct Reader<'a> {
    months: &'a Int32Array,
    days: &'a Int32Array,
    us: &'a Int64Array,
    sign: Option<&'a Int8Array>,
}
impl<'a> Reader<'a> {
    pub(crate) fn new(a: &'a ArrayRef) -> Option<Self> {
        let a = a.as_any().downcast_ref::<StructArray>()?;
        Some(Self {
            months: a.column_by_name("months")?.as_any().downcast_ref()?,
            days: a.column_by_name("days")?.as_any().downcast_ref()?,
            us: a.column_by_name("microseconds")?.as_any().downcast_ref()?,
            sign: a
                .column_by_name("infinity")
                .and_then(|a| a.as_any().downcast_ref()),
        })
    }
    pub(crate) fn read(&self, i: usize) -> Result<Interval, Failure> {
        let bad =
            Failure::Encoding("invalid finite interval or inconsistent infinity discriminator");
        let s = match self.sign {
            None => 0,
            Some(a) if a.is_valid(i) => a.value(i),
            Some(_) => return Err(bad),
        };
        match (
            s,
            self.months.is_valid(i),
            self.days.is_valid(i),
            self.us.is_valid(i),
        ) {
            (0, true, true, true) => {
                let v = Interval::parts(self.months.value(i), self.days.value(i), self.us.value(i));
                if v.sign() == 0 { Ok(v) } else { Err(bad) }
            },
            (-1, false, false, false) => Ok(Interval::NEGATIVE),
            (1, false, false, false) => Ok(Interval::POSITIVE),
            _ => Err(bad),
        }
    }
}
