//! Build rectangular array projections and resolve sliced Arrow list offsets when importing components.
use std::sync::Arc;

use arrow_array::{ArrayRef, FixedSizeListArray, LargeListArray, ListArray};
use arrow_buffer::{NullBuffer, OffsetBuffer};
use arrow_schema::{DataType, Field, FieldRef};

use crate::failure::Failure;

enum Offsets {
    Short(Vec<i32>),
    Long(Vec<i64>),
}
struct Axis {
    item: FieldRef,
    offsets: Offsets,
}
impl Axis {
    /// PostgreSQL's rectangular shape gives one length shared by all sibling lists at this level.
    fn extend(&mut self, parents: usize, length: usize) -> Result<(), Failure> {
        macro_rules! append {
            ($v:expr,$ty:ty) => {{
                let offsets = $v;
                let last = *offsets.last().expect("initial zero offset");
                let step = <$ty>::try_from(length)
                    .map_err(|_| Failure::Decoding("array length exceeds Arrow offset range"))?;
                let total = parents
                    .checked_mul(length)
                    .and_then(|n| <$ty>::try_from(n).ok());
                if total.and_then(|n| last.checked_add(n)).is_none() {
                    return Err(Failure::Decoding(
                        "array exceeds requested Arrow offset range",
                    ));
                }
                offsets.reserve(parents);
                let mut n = last;
                for _ in 0..parents {
                    n = n.wrapping_add(step);
                    offsets.push(n);
                }
            }};
        }
        match &mut self.offsets {
            Offsets::Short(v) => append!(v, i32),
            Offsets::Long(v) => append!(v, i64),
        }
        Ok(())
    }
    fn finish(&mut self, values: ArrayRef, nulls: Option<NullBuffer>) -> ArrayRef {
        match &mut self.offsets {
            Offsets::Short(v) => Arc::new(ListArray::new(
                Arc::clone(&self.item),
                OffsetBuffer::new(std::mem::replace(v, vec![0]).into()),
                values,
                nulls,
            )),
            Offsets::Long(v) => Arc::new(LargeListArray::new(
                Arc::clone(&self.item),
                OffsetBuffer::new(std::mem::replace(v, vec![0]).into()),
                values,
                nulls,
            )),
        }
    }
}
pub(super) struct Lists {
    axes: Vec<Axis>,
}
impl Lists {
    pub(super) fn new(mut ty: &DataType) -> (Self, &Field) {
        let mut leaf = None;
        let mut axes = Vec::new();
        while let DataType::List(item) | DataType::LargeList(item) = ty {
            let offsets = if matches!(ty, DataType::List(_)) {
                Offsets::Short(vec![0])
            } else {
                Offsets::Long(vec![0])
            };
            leaf = Some(item.as_ref());
            axes.push(Axis {
                item: Arc::clone(item),
                offsets,
            });
            ty = item.data_type();
        }
        debug_assert!(!axes.is_empty());
        (Self { axes }, leaf.expect("list item"))
    }
    pub(super) fn shape(&mut self, dims: &[i32], bounds: &[i32]) -> Result<(), Failure> {
        if dims.is_empty() {
            return self.axes.first_mut().expect("list rank").extend(1, 0);
        }
        if dims.len() != self.axes.len() {
            return Err(Failure::Decoding(
                "PostgreSQL array rank differs from requested Arrow list rank",
            ));
        }
        if bounds.iter().any(|&b| b != 1) {
            return Err(Failure::Decoding(
                "Arrow lists cannot preserve nonstandard array lower bounds",
            ));
        }
        let mut parents = 1_usize;
        for (axis, &n) in self.axes.iter_mut().zip(dims) {
            let length = usize::try_from(n).expect("admitted length");
            axis.extend(parents, length)?;
            parents = parents.wrapping_mul(length);
        }
        Ok(())
    }
    pub(super) fn finish(
        &mut self,
        mut values: ArrayRef,
        mut validity: Option<NullBuffer>,
    ) -> ArrayRef {
        for (i, axis) in self.axes.iter_mut().enumerate().rev() {
            values = axis.finish(values, if i == 0 { validity.take() } else { None });
        }
        values
    }
}

/// Borrow list offsets once per column; ranges address the child array returned by `borrow`.
pub(crate) enum ListSpan<'a> {
    Fixed(usize),
    Short(&'a [i32]),
    Long(&'a [i64]),
}
impl<'a> ListSpan<'a> {
    pub(crate) fn borrow(arr: &'a ArrayRef) -> Option<(Self, &'a ArrayRef)> {
        Some(
            if let Some(l) = arr.as_any().downcast_ref::<FixedSizeListArray>() {
                (Self::Fixed(l.value_length() as usize), l.values())
            } else if let Some(l) = arr.as_any().downcast_ref::<ListArray>() {
                (Self::Short(l.value_offsets()), l.values())
            } else {
                let l = arr.as_any().downcast_ref::<LargeListArray>()?;
                (Self::Long(l.value_offsets()), l.values())
            },
        )
    }
    pub(crate) fn range(&self, i: usize) -> std::ops::Range<usize> {
        macro_rules! bounds {
            ($o:expr) => {{
                let &[lo, hi] = $o
                    .get(i..)
                    .and_then(|o| o.first_chunk::<2>())
                    .expect("admitted list row");
                lo as usize..hi as usize
            }};
        }
        match *self {
            Self::Fixed(n) => {
                let start = i.wrapping_mul(n);
                start..start.wrapping_add(n)
            },
            Self::Short(o) => bounds!(o),
            Self::Long(o) => bounds!(o),
        }
    }
}
