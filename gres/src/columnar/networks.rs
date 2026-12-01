//! Binary IP address and prefix columns; parent validity distinguishes SQL NULL from an all-zero address.
use std::collections::HashMap;
use std::sync::Arc;

use arrow_array::builder::{BinaryBuilder, UInt8Builder};
use arrow_array::{Array as _, ArrayRef, BinaryArray, StructArray, UInt8Array};
use arrow_buffer::NullBufferBuilder;
use arrow_schema::{DataType, Field, Fields};

use crate::rows::network::{Network, NetworkKind};
pub(crate) const TYPE: &str = "gres.network.type";
fn fields() -> Fields {
    vec![
        Field::new("address", DataType::Binary, false),
        Field::new("prefix", DataType::UInt8, false),
    ]
    .into()
}
pub(super) fn field(name: &str, kind: NetworkKind) -> Field {
    Field::new(name, DataType::Struct(fields()), true)
        .with_metadata(HashMap::from([(TYPE.into(), kind.name().into())]))
}
/// Independent producers may allow nullable children. Each present row still requires both values.
pub(crate) fn accepts(field: &Field, kind: NetworkKind) -> bool {
    field.metadata().get(TYPE).is_none_or(|v| v == kind.name())
        && super::matches_struct(field, &fields())
}
pub(super) struct Builder {
    address: BinaryBuilder,
    prefix: UInt8Builder,
    valid: NullBufferBuilder,
}
impl Builder {
    pub(super) fn new() -> Self {
        Self {
            address: BinaryBuilder::new(),
            prefix: UInt8Builder::new(),
            valid: NullBufferBuilder::new(0),
        }
    }
    pub(super) fn append(&mut self, n: Option<Network>) {
        self.valid.append(n.is_some());
        if let Some(n) = n {
            n.octets(|a| self.address.append_value(a));
            self.prefix.append_value(n.prefix);
        } else {
            self.address.append_null();
            self.prefix.append_null();
        }
    }
    pub(super) fn finish(&mut self) -> ArrayRef {
        Arc::new(StructArray::new(
            fields(),
            vec![
                Arc::new(self.address.finish()),
                Arc::new(self.prefix.finish()),
            ],
            self.valid.finish(),
        ))
    }
}
pub(crate) struct Reader<'a>(&'a BinaryArray, &'a UInt8Array);
impl<'a> Reader<'a> {
    pub(crate) fn new(a: &'a ArrayRef) -> Option<Self> {
        let a = a.as_any().downcast_ref::<StructArray>()?;
        Some(Self(
            a.column_by_name("address")?.as_any().downcast_ref()?,
            a.column_by_name("prefix")?.as_any().downcast_ref()?,
        ))
    }
    pub(crate) fn read(&self, i: usize, kind: NetworkKind) -> Option<Network> {
        if self.0.is_null(i) || self.1.is_null(i) {
            return None;
        }
        kind.packed(self.0.value(i), self.1.value(i))
    }
}
