//! Arrow list storage for PostgreSQL catalog vectors. A NULL row has no members; a present row may be empty.
use std::sync::Arc;

use arrow_array::builder::{Int16Builder, LargeListBuilder, UInt32Builder};
use arrow_array::{Array as _, ArrayRef, Int16Array, LargeListArray, UInt32Array};
use arrow_schema::{DataType, Field};

use crate::failure::Failure;
use crate::rows::catalog_vector::{Kind, Vector};
const fn element(kind: Kind) -> DataType {
    match kind {
        Kind::Int2 => DataType::Int16,
        Kind::Oid => DataType::UInt32,
    }
}
fn item(kind: Kind) -> Arc<Field> {
    Arc::new(Field::new("item", element(kind), false))
}
pub(super) fn field(name: &str, kind: Kind) -> Field {
    Field::new(name, DataType::LargeList(item(kind)), true)
}
pub(crate) fn accepts(f: &Field, kind: Kind) -> bool {
    matches!(f.data_type(),DataType::LargeList(v) if v.data_type()==&element(kind)&&v.metadata().is_empty())
}
pub(super) enum Builder {
    Int2(LargeListBuilder<Int16Builder>),
    Oid(LargeListBuilder<UInt32Builder>),
}
impl Builder {
    pub(super) fn new(kind: Kind) -> Self {
        match kind {
            Kind::Int2 => {
                Self::Int2(LargeListBuilder::new(Int16Builder::new()).with_field(item(kind)))
            },
            Kind::Oid => {
                Self::Oid(LargeListBuilder::new(UInt32Builder::new()).with_field(item(kind)))
            },
        }
    }
    pub(super) fn wire(&mut self, b: Option<&[u8]>) -> Result<(), Failure> {
        macro_rules! read {
            ($builder:expr,$kind:expr,$ty:ty) => {{
                let output = $builder;
                if let Some(data) = b {
                    $kind.members::<$ty>(data, |v| output.values().append_value(v))?;
                }
                output.append(b.is_some());
            }};
        }
        match self {
            Self::Int2(b) => read!(b, Kind::Int2, i16),
            Self::Oid(b) => read!(b, Kind::Oid, u32),
        }
        Ok(())
    }
    pub(super) fn parsed(&mut self, v: Vector) -> Result<(), Failure> {
        match (self, v) {
            (Self::Int2(b), Vector::Int2(v)) => {
                b.values().append_slice(&v);
                b.append(true);
            },
            (Self::Oid(b), Vector::Oid(v)) => {
                b.values().append_slice(&v);
                b.append(true);
            },
            _ => return Err(Failure::Protocol("catalog vector element type mismatch")),
        }
        Ok(())
    }
    pub(super) fn finish(&mut self) -> ArrayRef {
        match self {
            Self::Int2(b) => Arc::new(b.finish()),
            Self::Oid(b) => Arc::new(b.finish()),
        }
    }
}
pub(crate) enum Values<'a> {
    Int2(&'a Int16Array),
    Oid(&'a UInt32Array),
}
pub(crate) struct Reader<'a> {
    offsets: &'a [i64],
    values: Values<'a>,
}
impl<'a> Reader<'a> {
    pub(crate) fn new(arr: &'a ArrayRef) -> Option<Self> {
        let list = arr.as_any().downcast_ref::<LargeListArray>()?;
        let child = list.values().as_any();
        let values = if let Some(v) = child.downcast_ref() {
            Values::Int2(v)
        } else {
            Values::Oid(child.downcast_ref()?)
        };
        Some(Self {
            offsets: list.value_offsets(),
            values,
        })
    }
    /// Emit the rank-one header and each length-prefixed scalar without constructing a row vector.
    pub(crate) fn write(&self, i: usize, mut put: impl FnMut(&[u8])) -> Result<(), Failure> {
        let &[lo, hi] = self
            .offsets
            .get(i..)
            .and_then(|v| v.first_chunk::<2>())
            .expect("admitted list row");
        let range = lo as usize..hi as usize;
        macro_rules! emit {
            ($v:expr,$kind:expr,$ty:ty) => {{
                put($kind.header(range.len())?.as_flattened());
                for j in range {
                    if $v.is_null(j) {
                        return Err(Failure::Encoding("NULL catalog vector member"));
                    }
                    put(&(size_of::<$ty>() as i32).to_be_bytes());
                    put(&$v.value(j).to_be_bytes());
                }
            }};
        }
        match self.values {
            Values::Int2(v) => emit!(v, Kind::Int2, i16),
            Values::Oid(v) => emit!(v, Kind::Oid, u32),
        }
        Ok(())
    }
}
