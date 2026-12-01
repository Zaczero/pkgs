//! Columnar PostgreSQL arrays: a validity bit per SQL value and separate shape and element buffers.
use std::sync::Arc;

use arrow_array::builder::{Int32Builder, ListBuilder};
use arrow_array::{ArrayRef, LargeListArray, StructArray};
use arrow_buffer::{NullBufferBuilder, OffsetBufferBuilder};
use arrow_schema::{DataType, Field, FieldRef, Fields};
use pyo3::prelude::*;

use super::Column;
use super::lists::Lists;
use crate::array::{WireArray, text};
use crate::failure::Failure;
use crate::rows::Codec;

pub(super) fn fields(element: Field) -> Fields {
    let axis = DataType::new_list(DataType::Int32, true);
    Fields::from(vec![
        Field::new("values", DataType::LargeList(Arc::new(element)), false),
        Field::new("dimensions", axis.clone(), false),
        Field::new("lower_bounds", axis, false),
    ])
}

pub(super) fn field(
    name: &str,
    element: &crate::array::ArrayElement,
    typmod: i32,
    temporal_exact: bool,
) -> Field {
    let modifier = if element.modifier >= 0 {
        element.modifier
    } else {
        typmod
    };
    let mut item = element.wire.codec().map_or_else(
        || super::rendered_field("item", &element.name.0, &element.name.1),
        |codec| codec.field("item", modifier, temporal_exact),
    );
    if let Some(f) = element.wire.spatial {
        let mut m = item.metadata().clone();
        m.insert("gres.postgis", f.name());
        item = item.with_metadata(m);
    }
    if element.kind == "d" {
        let domain = &element.name;
        let mut metadata = item.metadata().clone();
        metadata.insert("gres.domain.schema", domain.0.clone());
        metadata.insert("gres.domain.name", domain.1.clone());
        item = item.with_metadata(metadata);
    }
    Field::new(name, DataType::Struct(fields(item)), true)
}
/// Check the leaf type and its logical annotations before Execute, including for an empty result.
pub(super) fn validate_list(old: &Field, new: &Field) -> PyResult<()> {
    let DataType::Struct(fields) = old.data_type() else {
        unreachable!("array source")
    };
    let Some(DataType::LargeList(source)) = fields.first().map(|f| f.data_type()) else {
        return Err(Failure::Shape("expected a general array field").python(false, false));
    };
    let mut ty = new.data_type();
    let mut rank = 0_usize;
    while let DataType::List(child) | DataType::LargeList(child) = ty {
        rank = rank.wrapping_add(1);
        ty = child.data_type();
        if !matches!(ty, DataType::List(_) | DataType::LargeList(_))
            && (ty != source.data_type() || child.metadata() != source.metadata())
        {
            return Err(Failure::Shape(
                "requested Arrow list changes array element type or metadata",
            )
            .python(false, false));
        }
    }
    if rank > crate::array::MAX_DIMENSIONS {
        return Err(
            Failure::Shape("Arrow list rank exceeds PostgreSQL array rank limit")
                .python(false, false),
        );
    }
    Ok(())
}
struct General {
    fields: Fields,
    child: FieldRef,
    offsets: OffsetBufferBuilder<i64>,
    dims: ListBuilder<Int32Builder>,
    bounds: ListBuilder<Int32Builder>,
}
enum Layout {
    General(Box<General>),
    Lists(Lists),
}
impl Layout {
    fn shape(&mut self, dims: &[i32], bounds: &[i32], count: usize) -> Result<(), Failure> {
        match self {
            Self::Lists(l) => l.shape(dims, bounds),
            Self::General(g) => {
                g.dims.values().append_slice(dims);
                g.bounds.values().append_slice(bounds);
                g.dims.append(true);
                g.bounds.append(true);
                g.offsets.push_length(count);
                Ok(())
            },
        }
    }
}
pub(super) struct Arrays {
    element: crate::array::ElementType,
    layout: Layout,
    values: Column,
    binary: bool,
    required_elements: bool,
    valid: NullBufferBuilder,
}
impl Arrays {
    pub(super) fn new(element: crate::array::ElementType, dtype: &DataType) -> Self {
        Self::with_child(element, dtype, element.binary_codec().is_some(), |dtype| {
            Column::nested_scalar(
                element.base,
                element.codec().unwrap_or(Codec::Text),
                dtype,
                element.binary_codec().is_some(),
            )
        })
    }
    pub(super) fn with_child(
        element: crate::array::ElementType,
        dtype: &DataType,
        binary: bool,
        child_column: impl FnOnce(&DataType) -> Column,
    ) -> Self {
        let (layout, child) = if let DataType::Struct(fields) = dtype {
            let DataType::LargeList(child) =
                fields.first().expect("array values field").data_type()
            else {
                unreachable!("array values layout")
            };
            (
                Layout::General(Box::new(General {
                    fields: fields.clone(),
                    child: Arc::clone(child),
                    offsets: OffsetBufferBuilder::new(0),
                    dims: ListBuilder::new(Int32Builder::new()),
                    bounds: ListBuilder::new(Int32Builder::new()),
                })),
                child.as_ref(),
            )
        } else {
            let (lists, child) = Lists::new(dtype);
            (Layout::Lists(lists), child)
        };
        Self {
            element,
            layout,
            values: child_column(child.data_type()),
            binary,
            required_elements: !child.is_nullable(),
            valid: NullBufferBuilder::new(0),
        }
    }
    pub(super) fn append(&mut self, value: Option<&[u8]>) -> Result<(), Failure> {
        if let Some(bytes) = value {
            let mut append = |v: Option<&[u8]>| {
                if self.required_elements && v.is_none() {
                    Err(Failure::Decoding("NULL in nonnullable Arrow list element"))
                } else {
                    self.values.append(v)
                }
            };
            if self.binary {
                let view = WireArray::read(bytes, self.element.declared)?;
                view.elements(&mut append, std::convert::identity)?;
                self.layout
                    .shape(view.dimensions(), view.lower_bounds(), view.count)?;
            } else {
                let shape = text::read(
                    bytes,
                    self.element.delimiter as u8,
                    &mut append,
                    std::convert::identity,
                )?;
                self.layout
                    .shape(&shape.dimensions, &shape.bounds, shape.count)?;
            }
            self.valid.append_non_null();
        } else {
            self.layout.shape(&[], &[], 0)?;
            self.valid.append_null();
        }
        Ok(())
    }
    pub(super) fn finish(&mut self) -> ArrayRef {
        let values = self.values.finish();
        let valid = self.valid.finish();
        match &mut self.layout {
            Layout::Lists(l) => l.finish(values, valid),
            Layout::General(g) => {
                let offsets =
                    std::mem::replace(&mut g.offsets, OffsetBufferBuilder::new(0)).finish();
                let values = LargeListArray::new(Arc::clone(&g.child), offsets, values, None);
                Arc::new(StructArray::new(
                    g.fields.clone(),
                    vec![
                        Arc::new(values),
                        Arc::new(g.dims.finish()),
                        Arc::new(g.bounds.finish()),
                    ],
                    valid,
                ))
            },
        }
    }
}
