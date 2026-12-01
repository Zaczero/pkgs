//! PostgreSQL vector dimensions select fixed-size vs variable lists. Only the parent list can be SQL NULL.
use std::collections::HashMap;
use std::sync::Arc;

use arrow_array::builder::{Float16Builder, Float32Builder};
use arrow_array::{
    Array as _, ArrayRef, FixedSizeListArray, Float16Array, Float32Array, LargeListArray,
};
use arrow_buffer::{NullBufferBuilder, OffsetBufferBuilder};
use arrow_schema::{DataType, Field, FieldRef};
use half::f16;

use crate::failure::Failure;
use crate::pgvector::Precision;
pub(crate) const TYPE: &str = "gres.pgvector.type";
/// Accept only lossless half-to-single widening with the same dimension contract.
pub(super) fn can_widen(source: &Field, target: &Field) -> bool {
    let items = match (source.data_type(), target.data_type()) {
        (DataType::LargeList(a), DataType::LargeList(b)) => (a, b),
        (DataType::FixedSizeList(a, n), DataType::FixedSizeList(b, m)) if n == m => (a, b),
        _ => return false,
    };
    source.metadata() == target.metadata()
        && items.0.metadata() == items.1.metadata()
        && items.0.data_type() == &DataType::Float16
        && items.1.data_type() == &DataType::Float32
}
pub(super) fn field(name: &str, kind: Precision, dim: i32) -> Field {
    let item = Arc::new(Field::new(
        "item",
        match kind {
            Precision::Single => DataType::Float32,
            Precision::Half => DataType::Float16,
        },
        false,
    ));
    Field::new(
        name,
        if dim > 0 {
            DataType::FixedSizeList(item, dim)
        } else {
            DataType::LargeList(item)
        },
        true,
    )
    .with_metadata(HashMap::from([(TYPE.into(), kind.name().into())]))
}
enum Shape {
    Fixed(i32),
    Variable(OffsetBufferBuilder<i64>),
}
enum Values {
    Single(Float32Builder),
    Half(Float16Builder),
}
pub(super) struct Builder {
    shape: Shape,
    values: Values,
    item: FieldRef,
    valid: NullBufferBuilder,
    kind: Precision,
    binary: bool,
}
impl Builder {
    pub(super) fn new(dtype: &DataType, kind: Precision, binary: bool) -> Self {
        #[expect(
            clippy::wildcard_enum_match_arm,
            reason = "only admitted vector list layouts reach this builder"
        )]
        let (item, shape) = match dtype {
            DataType::FixedSizeList(f, d) => (f, Shape::Fixed(*d)),
            DataType::LargeList(f) => (f, Shape::Variable(OffsetBufferBuilder::new(0))),
            _ => unreachable!("admitted pgvector list"),
        };
        let values = if item.data_type() == &DataType::Float32 {
            Values::Single(Float32Builder::new())
        } else {
            Values::Half(Float16Builder::new())
        };
        Self {
            shape,
            values,
            item: Arc::clone(item),
            valid: NullBufferBuilder::new(0),
            kind,
            binary,
        }
    }
    pub(super) fn append(&mut self, b: Option<&[u8]>) -> Result<(), Failure> {
        let mut n = 0_usize;
        let mut add = |x| {
            match &mut self.values {
                Values::Single(v) => v.append_value(x),
                Values::Half(v) => v.append_value(f16::from_f32(x)),
            }
            n = n.wrapping_add(1);
        };
        if let Some(b) = b {
            if self.binary {
                for x in self.kind.components(b)? {
                    add(x?);
                }
            } else {
                self.kind.parse(b)?.visit(add);
            }
        } else if let Shape::Fixed(d) = self.shape {
            for _ in 0..d {
                add(0.0);
            }
        }
        match &mut self.shape {
            Shape::Fixed(d) if n != *d as usize => {
                return Err(Failure::Decoding(
                    "pgvector width differs from fixed-size Arrow field",
                ));
            },
            Shape::Variable(o) => o.push_length(n),
            Shape::Fixed(_) => {},
        }
        self.valid.append(b.is_some());
        Ok(())
    }
    pub(super) fn finish(&mut self) -> ArrayRef {
        let values: ArrayRef = match &mut self.values {
            Values::Single(v) => Arc::new(v.finish()),
            Values::Half(v) => Arc::new(v.finish()),
        };
        let valid = self.valid.finish();
        match &mut self.shape {
            Shape::Fixed(d) => Arc::new(FixedSizeListArray::new(
                Arc::clone(&self.item),
                *d,
                values,
                valid,
            )),
            Shape::Variable(o) => Arc::new(LargeListArray::new(
                Arc::clone(&self.item),
                std::mem::replace(o, OffsetBufferBuilder::new(0)).finish(),
                values,
                valid,
            )),
        }
    }
}

enum Components<'a> {
    Single(&'a Float32Array),
    Half(&'a Float16Array),
}
/// A borrowed Arrow list column. Offsets are read from the sliced parent; SQL NULL is handled before writing a field.
pub(crate) struct Reader<'a> {
    offsets: super::lists::ListSpan<'a>,
    values: Components<'a>,
}
pub(crate) fn accepts(field: &Field) -> bool {
    matches!(field.data_type(),DataType::FixedSizeList(f,_)|DataType::List(f)|DataType::LargeList(f) if matches!(f.data_type(),DataType::Float16|DataType::Float32)&&f.metadata().is_empty())
}
impl<'a> Reader<'a> {
    pub(crate) fn new(arr: &'a ArrayRef) -> Option<Self> {
        let (offsets, values) = super::lists::ListSpan::borrow(arr)?;
        let values = values
            .as_any()
            .downcast_ref::<Float16Array>()
            .map(Components::Half)
            .or_else(|| {
                values
                    .as_any()
                    .downcast_ref::<Float32Array>()
                    .map(Components::Single)
            })?;
        Some(Self { offsets, values })
    }
    pub(crate) fn write(
        &self,
        i: usize,
        precision: Precision,
        mut put: impl FnMut(&[u8]),
    ) -> Result<(), Failure> {
        let range = self.offsets.range(i);
        put(&crate::pgvector::header(range.len())?);
        for j in range {
            let x = match self.values {
                Components::Half(a) if !a.is_null(j) => a.value(j).to_f32(),
                Components::Single(a) if !a.is_null(j) => a.value(j),
                Components::Half(_) | Components::Single(_) => {
                    return Err(Failure::Encoding("pgvector components cannot be NULL"));
                },
            };
            if !x.is_finite() {
                return Err(Failure::Encoding("pgvector components must be finite"));
            }
            match precision {
                Precision::Single => put(&x.to_be_bytes()),
                Precision::Half => {
                    let h = f16::from_f32(x);
                    if !h.is_finite() {
                        return Err(Failure::Encoding("component exceeds halfvec range"));
                    }
                    put(&h.to_be_bytes());
                },
            }
        }
        Ok(())
    }
}
