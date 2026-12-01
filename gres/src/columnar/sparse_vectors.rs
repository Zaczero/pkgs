//! Sparse embeddings in Arrow retain their dimension and two parallel, zero-based lists. Null parents hide all children.
use std::sync::Arc;

use arrow_array::builder::{Float32Builder, Int32Builder, LargeListBuilder};
use arrow_array::{Array, ArrayRef, Float32Array, Int32Array, StructArray};
use arrow_buffer::NullBufferBuilder;
use arrow_schema::{DataType, Field, Fields};

use super::lists::ListSpan;
use crate::failure::Failure;
use crate::pgvector::SparseVector;
use crate::pgvector::sparse::{emit, wire_items};
fn fields() -> Fields {
    vec![
        Field::new("dimensions", DataType::Int32, false),
        Field::new(
            "indices",
            DataType::new_large_list(DataType::Int32, true),
            false,
        ),
        Field::new(
            "values",
            DataType::new_large_list(DataType::Float32, true),
            false,
        ),
    ]
    .into()
}
pub(super) fn field(name: &str) -> Field {
    Field::new(name, DataType::Struct(fields()), true)
}
pub(crate) fn accepts(f: &Field) -> bool {
    let DataType::Struct(children) = f.data_type() else {
        return false;
    };
    let [d, i, v] = children.as_ref() else {
        return false;
    };
    let list = |f: &Field, t: &DataType| matches!(f.data_type(),DataType::List(item)|DataType::LargeList(item)|DataType::FixedSizeList(item,_) if item.data_type()==t&&item.metadata().is_empty());
    d.name() == "dimensions"
        && d.data_type() == &DataType::Int32
        && i.name() == "indices"
        && list(i, &DataType::Int32)
        && v.name() == "values"
        && list(v, &DataType::Float32)
        && children.iter().all(|c| c.metadata().is_empty())
}
pub(super) struct Builder {
    d: Int32Builder,
    i: LargeListBuilder<Int32Builder>,
    v: LargeListBuilder<Float32Builder>,
    valid: NullBufferBuilder,
    binary: bool,
}
impl Builder {
    pub(super) fn new(binary: bool) -> Self {
        Self {
            d: Int32Builder::new(),
            i: LargeListBuilder::new(Int32Builder::new()),
            v: LargeListBuilder::new(Float32Builder::new()),
            valid: NullBufferBuilder::new(0),
            binary,
        }
    }
    pub(super) fn append(&mut self, b: Option<&[u8]>) -> Result<(), Failure> {
        let d = if let Some(b) = b {
            if self.binary {
                let (d, items) = wire_items(b)?;
                for pair in items {
                    let (i, x) = pair?;
                    self.i.values().append_value(i);
                    self.v.values().append_value(x);
                }
                Some(d)
            } else {
                let s = SparseVector::parse(b)?;
                self.i.values().append_slice(&s.indices);
                self.v.values().append_slice(&s.values);
                Some(s.dimensions)
            }
        } else {
            None
        };
        self.d.append_option(d);
        self.i.append(d.is_some());
        self.v.append(d.is_some());
        self.valid.append(d.is_some());
        Ok(())
    }
    pub(super) fn finish(&mut self) -> ArrayRef {
        Arc::new(StructArray::new(
            fields(),
            vec![
                Arc::new(self.d.finish()),
                Arc::new(self.i.finish()),
                Arc::new(self.v.finish()),
            ],
            self.valid.finish(),
        ))
    }
}
/// Child list offsets are independent: sliced index and value arrays need not have a common origin.
pub(crate) struct Reader<'a> {
    d: &'a Int32Array,
    indices: ListValues<'a, Int32Array>,
    values: ListValues<'a, Float32Array>,
}
struct ListValues<'a, A> {
    parent: &'a ArrayRef,
    offsets: ListSpan<'a>,
    items: &'a A,
}
impl<'a, A: Array + 'static> ListValues<'a, A> {
    fn new(parent: &'a ArrayRef) -> Option<Self> {
        let (offsets, items) = ListSpan::borrow(parent)?;
        Some(Self {
            parent,
            offsets,
            items: items.as_any().downcast_ref()?,
        })
    }
    fn range(&self, row: usize) -> Result<std::ops::Range<usize>, Failure> {
        if self.parent.is_null(row) {
            return Err(Failure::Encoding(
                "present sparse vector requires indices and values",
            ));
        }
        let range = self.offsets.range(row);
        if self.items.null_count() != 0 && range.clone().any(|i| self.items.is_null(i)) {
            return Err(Failure::Encoding("sparse vector components cannot be NULL"));
        }
        Ok(range)
    }
}
impl<'a> Reader<'a> {
    pub(crate) fn new(arr: &'a ArrayRef) -> Option<Self> {
        let a = arr.as_any().downcast_ref::<StructArray>()?;
        Some(Self {
            d: a.column_by_name("dimensions")?.as_any().downcast_ref()?,
            indices: ListValues::new(a.column_by_name("indices")?)?,
            values: ListValues::new(a.column_by_name("values")?)?,
        })
    }
    pub(crate) fn write(&self, row: usize, put: impl FnMut(&[u8])) -> Result<(), Failure> {
        if self.d.is_null(row) {
            return Err(Failure::Encoding(
                "present sparse vector requires dimensions",
            ));
        }
        let indices = self
            .indices
            .items
            .values()
            .get(self.indices.range(row)?)
            .expect("admitted index offsets");
        let values = self
            .values
            .items
            .values()
            .get(self.values.range(row)?)
            .expect("admitted value offsets");
        if indices.len() != values.len() {
            return Err(Failure::Encoding(
                "sparse vector index/value length mismatch",
            ));
        }
        let d = self.d.value(row);
        if d > 0
            && indices.first().is_none_or(|&i| i >= 0)
            && indices.last().is_none_or(|&i| i < d)
            && indices.array_windows().all(|[left, right]| left < right)
            && values.iter().all(|&x| x.is_finite() && x != 0.)
        {
            emit(d, indices, values, put);
        } else {
            let sparse = SparseVector::normalize(
                d,
                indices
                    .iter()
                    .copied()
                    .zip(values.iter().copied())
                    .collect(),
            )
            .map_err(Failure::Encoding)?;
            sparse.emit(put);
        }
        Ok(())
    }
}
