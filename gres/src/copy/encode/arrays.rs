//! Encode exact array structs and rectangular Arrow lists into the same PostgreSQL array payload.
use arrow_array::{Array as _, ArrayRef, Int32Array, LargeListArray, ListArray, StructArray};
use arrow_schema::{DataType, Field};
use pyo3::prelude::*;

use super::{Column, ColumnPlan, NumericScratch, WireChunks, error};
use crate::array::MAX_DIMENSIONS;
use crate::columnar::lists::ListSpan;
use crate::columnar::records::Node;

pub(super) struct ArrayPlan<'a> {
    element: u32,
    list_rank: Option<usize>,
    values: ColumnPlan<'a>,
}
impl<'a> ArrayPlan<'a> {
    pub(super) fn admit(
        field: &Field,
        element: crate::array::ElementType,
        item: &'a Node,
    ) -> PyResult<Self> {
        let DataType::Struct(fields) = field.data_type() else {
            let mut axis = field;
            for rank in 1..=MAX_DIMENSIONS {
                let (DataType::List(child) | DataType::LargeList(child)) = axis.data_type() else {
                    return Err(error("expected an array struct or rectangular Arrow lists"));
                };
                // A list can itself encode a SQL value (for example a vector). Give the
                // destination element first choice before treating it as another dimension.
                match ColumnPlan::node(child, item) {
                    Ok(values) => {
                        return Ok(Self {
                            element: element.declared,
                            list_rank: Some(rank),
                            values,
                        });
                    },
                    Err(_)
                        if matches!(
                            child.data_type(),
                            DataType::List(_) | DataType::LargeList(_)
                        ) && child.extension_type_name().is_none()
                            && !child.metadata().keys().any(|k| k.starts_with("gres.")) =>
                    {
                        axis = child;
                    },
                    Err(e) => return Err(e),
                }
            }
            return Err(error("Arrow list rank exceeds PostgreSQL array rank limit"));
        };
        let [values, dims, bounds] = fields.as_ref() else {
            return Err(error(
                "array struct requires values, dimensions and lower_bounds",
            ));
        };
        let axis = |f: &arrow_schema::Field| matches!(f.data_type(),DataType::List(item) if *item.data_type()==DataType::Int32);
        if values.name() != "values"
            || dims.name() != "dimensions"
            || bounds.name() != "lower_bounds"
            || !axis(dims)
            || !axis(bounds)
        {
            return Err(error("incompatible array dimensions or lower_bounds field"));
        }
        let DataType::LargeList(items) = values.data_type() else {
            return Err(error("array values field requires large_list"));
        };
        Ok(Self {
            element: element.declared,
            list_rank: None,
            values: ColumnPlan::node(items, item)?,
        })
    }
    pub(super) fn bind(self, data: &'a ArrayRef) -> PyResult<ArrayInput<'a>> {
        if let Some(rank) = self.list_rank {
            let mut values = data;
            let mut axes = Vec::with_capacity(rank);
            for _ in 0..rank {
                let (span, child) =
                    ListSpan::borrow(values).ok_or_else(|| error("expected Arrow list array"))?;
                axes.push((values, span));
                values = child;
            }
            return Ok(ArrayInput {
                element: self.element,
                items: self.values.bind(values)?,
                shape: Shape::Lists(axes),
            });
        }
        let st = data
            .as_any()
            .downcast_ref::<StructArray>()
            .ok_or_else(|| error("expected array struct"))?;
        let [values, dims, bounds] = st.columns() else {
            return Err(error("invalid array struct"));
        };
        let values = values
            .as_any()
            .downcast_ref::<LargeListArray>()
            .ok_or_else(|| error("expected array values list"))?;
        Ok(ArrayInput {
            element: self.element,
            items: self.values.bind(values.values())?,
            shape: Shape::Exact {
                values,
                dims: Axis::new(dims)?,
                bounds: Axis::new(bounds)?,
            },
        })
    }
}
struct Axis<'a> {
    list: &'a ListArray,
    items: &'a Int32Array,
}
impl<'a> Axis<'a> {
    fn new(column: &'a ArrayRef) -> PyResult<Self> {
        let list = column
            .as_any()
            .downcast_ref::<ListArray>()
            .ok_or_else(|| error("invalid array axis list"))?;
        let items = list
            .values()
            .as_any()
            .downcast_ref::<Int32Array>()
            .ok_or_else(|| error("array axes require int32"))?;
        Ok(Self { list, items })
    }
    fn get(&self, i: usize) -> PyResult<&[i32]> {
        if self.list.is_null(i) {
            return Err(error("non-NULL array requires dimensions and lower bounds"));
        }
        let offsets = self
            .list
            .value_offsets()
            .get(i..)
            .and_then(|s| s.first_chunk::<2>())
            .expect("admitted Arrow row");
        let range = offsets[0] as usize..offsets[1] as usize;
        if self.items.null_count() != 0 && range.clone().any(|j| self.items.is_null(j)) {
            return Err(error(
                "array dimensions and lower bounds cannot contain NULL",
            ));
        }
        Ok(self
            .items
            .values()
            .get(range)
            .expect("admitted list offsets"))
    }
}
pub(super) struct ArrayInput<'a> {
    element: u32,
    items: Column<'a>,
    shape: Shape<'a>,
}
enum Shape<'a> {
    Exact {
        values: &'a LargeListArray,
        dims: Axis<'a>,
        bounds: Axis<'a>,
    },
    Lists(Vec<(&'a ArrayRef, ListSpan<'a>)>),
}
impl ArrayInput<'_> {
    pub(super) fn write(
        &self,
        i: usize,
        out: &mut WireChunks,
        scratch: &mut NumericScratch,
    ) -> PyResult<()> {
        let mut lengths = [0; MAX_DIMENSIONS];
        let (dims, bounds, range) = match &self.shape {
            Shape::Exact {
                values,
                dims,
                bounds,
            } => {
                if values.is_null(i) {
                    return Err(error("non-NULL array requires a values list"));
                }
                let &[lo, hi] = values
                    .value_offsets()
                    .get(i..)
                    .and_then(|s| s.first_chunk::<2>())
                    .expect("admitted row");
                (dims.get(i)?, bounds.get(i)?, lo as usize..hi as usize)
            },
            Shape::Lists(axes) => {
                let mut parents = i..i.wrapping_add(1);
                for ((array, span), length) in axes.iter().zip(&mut lengths) {
                    if parents.is_empty() {
                        break;
                    }
                    let first = span.range(parents.start);
                    *length = i32::try_from(first.len())
                        .map_err(|_| error("array dimension exceeds PostgreSQL length"))?;
                    let mut end = first.end;
                    if array.is_null(parents.start) {
                        return Err(error(
                            "NULL sublist cannot represent a PostgreSQL array dimension",
                        ));
                    }
                    for row in parents.skip(1) {
                        let r = span.range(row);
                        if array.is_null(row) || r.len() != first.len() {
                            return Err(error(
                                "PostgreSQL array requires rectangular non-NULL sublists",
                            ));
                        }
                        end = r.end;
                    }
                    parents = first.start..end;
                }
                let rank = if parents.is_empty() { 0 } else { axes.len() };
                (
                    lengths.get(..rank).expect("admitted array rank"),
                    [1; MAX_DIMENSIONS]
                        .get(..rank)
                        .expect("admitted array rank"),
                    parents,
                )
            },
        };
        crate::array::check_shape(dims, bounds, range.len()).map_err(error)?;
        out.nested_field(|out| {
            out.append(
                &i32::try_from(dims.len())
                    .expect("validated rank")
                    .to_be_bytes(),
            );
            // The flag permits nulls. No scan of the selected elements is necessary.
            out.append(&i32::from(self.items.array.null_count() != 0).to_be_bytes());
            out.append(&self.element.to_be_bytes());
            for (&len, &lo) in dims.iter().zip(bounds) {
                out.append(&len.to_be_bytes());
                out.append(&lo.to_be_bytes());
            }
            for j in range {
                self.items.write(j, out, scratch)?;
            }
            Ok(())
        })
    }
}
