//! Columnar bit strings store their packed bytes and exact length separately; neither an empty value nor padding implies NULL.
use std::sync::Arc;

use arrow_array::builder::{Int64Builder, LargeBinaryBuilder};
use arrow_array::{Array as _, ArrayRef, Int64Array, LargeBinaryArray, StructArray};
use arrow_buffer::NullBufferBuilder;
use arrow_schema::{DataType, Field, Fields};

use crate::rows::bits::BitString;
fn fields() -> Fields {
    vec![
        Field::new("data", DataType::LargeBinary, false),
        Field::new("bit_length", DataType::Int64, false),
    ]
    .into()
}
pub(super) fn field(name: &str) -> Field {
    Field::new(name, DataType::Struct(fields()), true)
}
pub(crate) fn accepts(field: &Field) -> bool {
    super::matches_struct(field, &fields())
}
pub(super) struct Builder {
    data: LargeBinaryBuilder,
    length: Int64Builder,
    valid: NullBufferBuilder,
}
impl Builder {
    pub(super) fn new() -> Self {
        Self {
            data: LargeBinaryBuilder::new(),
            length: Int64Builder::new(),
            valid: NullBufferBuilder::new(0),
        }
    }
    pub(super) fn append(&mut self, v: Option<(usize, &[u8])>) {
        self.valid.append(v.is_some());
        if let Some((n, b)) = v {
            self.data.append_value(b);
            self.length.append_value(n as i64);
        } else {
            self.data.append_null();
            self.length.append_null();
        }
    }
    pub(super) fn finish(&mut self) -> ArrayRef {
        Arc::new(StructArray::new(
            fields(),
            vec![Arc::new(self.data.finish()), Arc::new(self.length.finish())],
            self.valid.finish(),
        ))
    }
}
pub(crate) struct Reader<'a>(&'a LargeBinaryArray, &'a Int64Array);
impl<'a> Reader<'a> {
    pub(crate) fn new(a: &'a ArrayRef) -> Option<Self> {
        let a = a.as_any().downcast_ref::<StructArray>()?;
        Some(Self(
            a.column_by_name("data")?.as_any().downcast_ref()?,
            a.column_by_name("bit_length")?.as_any().downcast_ref()?,
        ))
    }
    pub(crate) fn read(&self, i: usize) -> Option<(i32, &[u8])> {
        if self.0.is_null(i) || self.1.is_null(i) {
            return None;
        }
        let n = i32::try_from(self.1.value(i)).ok()?;
        let data = self.0.value(i);
        BitString::canonical(data, usize::try_from(n).ok()?).then_some((n, data))
    }
}
