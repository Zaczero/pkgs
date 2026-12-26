//! Columnar range bounds use the declared subtype's own column builder. Parent validity alone indicates SQL NULL.
use std::sync::Arc;

use arrow_array::builder::BooleanBuilder;
use arrow_array::{ArrayRef, LargeListArray, StructArray};
use arrow_buffer::{NullBufferBuilder, OffsetBufferBuilder};
use arrow_schema::{DataType, Field, FieldRef, Fields};

use super::Column;
use super::records::Node;
use crate::failure::Failure;
use crate::range::{Bounds, RangeFlags, text};
use crate::rows::Fields as WireFields;

pub(super) fn fields(child: &Node, modifier: i32, exact: bool) -> Fields {
    vec![
        Field::new("empty", DataType::Boolean, false),
        child.field("lower", modifier, exact),
        child.field("upper", modifier, exact),
        Field::new("lower_inclusive", DataType::Boolean, false),
        Field::new("upper_inclusive", DataType::Boolean, false),
    ]
    .into()
}
pub(super) struct RangeColumn {
    fields: Fields,
    empty: BooleanBuilder,
    lower: Column,
    upper: Column,
    li: BooleanBuilder,
    ui: BooleanBuilder,
    valid: NullBufferBuilder,
    binary: bool,
}
impl RangeColumn {
    pub(super) fn new(dtype: &DataType, child: &Node, binary: bool) -> Self {
        let DataType::Struct(fields) = dtype else {
            unreachable!("admitted range schema")
        };
        let [_, lower, upper, _, _] = fields.as_ref() else {
            unreachable!("admitted range fields")
        };
        Self {
            fields: fields.clone(),
            empty: BooleanBuilder::new(),
            lower: child.column(lower.data_type(), binary),
            upper: child.column(upper.data_type(), binary),
            li: BooleanBuilder::new(),
            ui: BooleanBuilder::new(),
            valid: NullBufferBuilder::new(0),
            binary,
        }
    }
    pub(super) fn append(&mut self, value: Option<&[u8]>) -> Result<(), Failure> {
        let flags = match value {
            None => {
                self.lower.append(None)?;
                self.upper.append(None)?;
                RangeFlags::default()
            },
            Some(data) if self.binary => {
                let b = Bounds::read(data)?;
                self.lower.append(b.lower)?;
                self.upper.append(b.upper)?;
                b.flags
            },
            Some(data) => {
                let (flags, mut reader) = text::bounds(data)?;
                if flags.is_empty() {
                    self.lower.append(None)?;
                    self.upper.append(None)?;
                } else {
                    self.lower.append(reader.next(false)?)?;
                    self.upper.append(reader.next(true)?)?;
                }
                reader.finish()?;
                flags
            },
        };
        self.valid.append(value.is_some());
        self.empty.append_value(flags.is_empty());
        self.li.append_value(flags.lower_inclusive());
        self.ui.append_value(flags.upper_inclusive());
        Ok(())
    }
    pub(super) fn finish(&mut self) -> ArrayRef {
        Arc::new(StructArray::new(
            self.fields.clone(),
            vec![
                Arc::new(self.empty.finish()),
                self.lower.finish(),
                self.upper.finish(),
                Arc::new(self.li.finish()),
                Arc::new(self.ui.finish()),
            ],
            self.valid.finish(),
        ))
    }
}
pub(super) struct MultiColumn {
    item: FieldRef,
    child: Column,
    offsets: OffsetBufferBuilder<i64>,
    valid: NullBufferBuilder,
    binary: bool,
}
impl MultiColumn {
    pub(super) fn new(dtype: &DataType, child: &Node, binary: bool) -> Self {
        let DataType::LargeList(item) = dtype else {
            unreachable!("admitted multirange schema")
        };
        Self {
            item: Arc::clone(item),
            child: child.column(item.data_type(), binary),
            offsets: OffsetBufferBuilder::new(0),
            valid: NullBufferBuilder::new(0),
            binary,
        }
    }
    pub(super) fn append(&mut self, value: Option<&[u8]>) -> Result<(), Failure> {
        let mut n = 0;
        if let Some(data) = value
            && !self.binary
        {
            n = text::members(data, |r| self.child.append(Some(r)), std::convert::identity)?;
        } else if let Some(data) = value {
            let mut f = WireFields(data);
            n = f.oid()? as usize;
            if n > f.0.len() / 5 {
                return Err(Failure::Decoding("invalid multirange count"));
            }
            for _ in 0..n {
                self.child.append(Some(
                    f.value()?
                        .ok_or(Failure::Decoding("NULL multirange member"))?,
                ))?;
            }
            f.finish()?;
        }
        self.offsets.push_length(n);
        self.valid.append(value.is_some());
        Ok(())
    }
    pub(super) fn finish(&mut self) -> ArrayRef {
        Arc::new(LargeListArray::new(
            Arc::clone(&self.item),
            std::mem::replace(&mut self.offsets, OffsetBufferBuilder::new(0)).finish(),
            self.child.finish(),
            self.valid.finish(),
        ))
    }
}
