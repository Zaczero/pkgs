//! Physical row locations use two unsigned columns, with validity on the parent for SQL NULL.
use std::sync::Arc;

use arrow_array::builder::{UInt16Builder, UInt32Builder};
use arrow_array::{Array as _, ArrayRef, StructArray, UInt16Array, UInt32Array};
use arrow_buffer::NullBufferBuilder;
use arrow_schema::{DataType, Field, Fields};

use crate::rows::tid::Tid;
fn fields() -> Fields {
    vec![
        Field::new("block", DataType::UInt32, false),
        Field::new("offset", DataType::UInt16, false),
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
    block: UInt32Builder,
    offset: UInt16Builder,
    valid: NullBufferBuilder,
}
impl Builder {
    pub(super) fn new() -> Self {
        Self {
            block: UInt32Builder::new(),
            offset: UInt16Builder::new(),
            valid: NullBufferBuilder::new(0),
        }
    }
    pub(super) fn append(&mut self, v: Option<Tid>) {
        self.valid.append(v.is_some());
        if let Some(Tid(block, offset)) = v {
            self.block.append_value(block);
            self.offset.append_value(offset);
        } else {
            self.block.append_null();
            self.offset.append_null();
        }
    }
    pub(super) fn finish(&mut self) -> ArrayRef {
        Arc::new(StructArray::new(
            fields(),
            vec![
                Arc::new(self.block.finish()),
                Arc::new(self.offset.finish()),
            ],
            self.valid.finish(),
        ))
    }
}
pub(crate) struct Reader<'a>(&'a UInt32Array, &'a UInt16Array);
impl<'a> Reader<'a> {
    pub(crate) fn new(a: &'a ArrayRef) -> Option<Self> {
        let a = a.as_any().downcast_ref::<StructArray>()?;
        Some(Self(
            a.column_by_name("block")?.as_any().downcast_ref()?,
            a.column_by_name("offset")?.as_any().downcast_ref()?,
        ))
    }
    pub(crate) fn read(&self, i: usize) -> Option<Tid> {
        if self.0.is_null(i) || self.1.is_null(i) {
            return None;
        }
        Some(Tid(self.0.value(i), self.1.value(i)))
    }
}
