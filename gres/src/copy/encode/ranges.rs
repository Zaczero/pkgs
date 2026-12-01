//! Read admitted Arrow bounds and frame only present endpoints. Each endpoint retains its own child codec.
use arrow_array::{Array as _, ArrayRef, BooleanArray, LargeListArray, StructArray};
use arrow_schema::{DataType, Fields};
use pyo3::prelude::*;

use super::{Column, ColumnPlan, NumericScratch, WireChunks, error};
use crate::columnar::records::Node;
use crate::range::{EMPTY, LOWER_INC, NO_LOWER, NO_UPPER, UPPER_INC};

pub(super) struct RangePlan<'a>(ColumnPlan<'a>, ColumnPlan<'a>);
impl<'a> RangePlan<'a> {
    pub(super) fn admit(fields: &Fields, item: &'a Node) -> PyResult<Self> {
        let [empty, lo, hi, li, ui] = fields.as_ref() else {
            return Err(error("expected five PostgreSQL range fields"));
        };
        if lo.name() != "lower"
            || hi.name() != "upper"
            || ![
                (empty, "empty"),
                (li, "lower_inclusive"),
                (ui, "upper_inclusive"),
            ]
            .into_iter()
            .all(|(f, name)| {
                f.name() == name && *f.data_type() == DataType::Boolean && f.metadata().is_empty()
            })
        {
            return Err(error("invalid PostgreSQL range fields"));
        }
        Ok(Self(
            ColumnPlan::node(lo, item)?,
            ColumnPlan::node(hi, item)?,
        ))
    }
    pub(super) fn bind(self, a: &'a ArrayRef) -> PyResult<RangeInput<'a>> {
        let st = a
            .as_any()
            .downcast_ref::<StructArray>()
            .ok_or_else(|| error("expected range struct"))?;
        let [empty, lo, hi, li, ui] = st.columns() else {
            return Err(error("expected five range fields"));
        };
        Ok(RangeInput {
            empty: boolean(empty)?,
            lower: self.0.bind(lo)?,
            upper: self.1.bind(hi)?,
            li: boolean(li)?,
            ui: boolean(ui)?,
        })
    }
}
fn boolean(a: &ArrayRef) -> PyResult<&BooleanArray> {
    a.as_any()
        .downcast_ref()
        .ok_or_else(|| error("invalid range discriminator"))
}
pub(super) struct RangeInput<'a> {
    empty: &'a BooleanArray,
    lower: Column<'a>,
    upper: Column<'a>,
    li: &'a BooleanArray,
    ui: &'a BooleanArray,
}
impl RangeInput<'_> {
    pub(super) fn write(
        &self,
        i: usize,
        out: &mut WireChunks,
        scratch: &mut NumericScratch,
    ) -> PyResult<()> {
        if self.empty.is_null(i) || self.li.is_null(i) || self.ui.is_null(i) {
            return Err(error(
                "present range requires non-NULL discriminator and inclusion flags",
            ));
        }
        let empty = self.empty.value(i);
        let li = self.li.value(i);
        let ui = self.ui.value(i);
        let lo = self.lower.array.is_valid(i);
        let hi = self.upper.array.is_valid(i);
        if (empty && (lo || hi)) || (!lo && li) || (!hi && ui) {
            return Err(error(
                "inconsistent empty range or inclusive unbounded endpoint",
            ));
        }
        let flags = if empty {
            EMPTY
        } else {
            (if !lo {
                NO_LOWER
            } else if li {
                LOWER_INC
            } else {
                0
            }) | (if !hi {
                NO_UPPER
            } else if ui {
                UPPER_INC
            } else {
                0
            })
        };
        out.nested_field(|out| {
            out.append(&[flags]);
            if lo {
                self.lower.write(i, out, scratch)?;
            }
            if hi {
                self.upper.write(i, out, scratch)?;
            }
            Ok(())
        })
    }
}
pub(super) struct MultiInput<'a> {
    list: &'a LargeListArray,
    child: Column<'a>,
}
impl<'a> MultiInput<'a> {
    pub(super) fn bind(a: &'a ArrayRef, plan: ColumnPlan<'a>) -> PyResult<Self> {
        let list = a
            .as_any()
            .downcast_ref::<LargeListArray>()
            .ok_or_else(|| error("expected multirange large_list"))?;
        Ok(Self {
            list,
            child: plan.bind(list.values())?,
        })
    }
    pub(super) fn write(
        &self,
        i: usize,
        out: &mut WireChunks,
        scratch: &mut NumericScratch,
    ) -> PyResult<()> {
        let [start, end] = *self
            .list
            .value_offsets()
            .get(i..)
            .and_then(|s| s.first_chunk::<2>())
            .expect("admitted list row");
        let n = i32::try_from(end.wrapping_sub(start))
            .map_err(|_| error("too many multirange members"))?;
        out.nested_field(|out| {
            out.append(&n.to_be_bytes());
            for j in start as usize..end as usize {
                if self.child.array.is_null(j) {
                    return Err(error("NULL is not a multirange member"));
                }
                self.child.write(j, out, scratch)?;
            }
            Ok(())
        })
    }
}
