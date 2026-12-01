//! PostGIS `box2d` and `box3d` as GeoArrow `geoarrow.box`: a struct of float64 bounds in the
//! row tuple's order. PostGIS boxes carry no SRID, so the extension metadata names no CRS.
use std::collections::HashMap;
use std::sync::Arc;

use arrow_array::builder::Float64Builder;
use arrow_array::{ArrayRef, StructArray};
use arrow_buffer::NullBufferBuilder;
use arrow_schema::extension::{EXTENSION_TYPE_METADATA_KEY, EXTENSION_TYPE_NAME_KEY};
use arrow_schema::{DataType, Field, Fields};

use crate::failure::Failure;
use crate::rows::bbox::Kind;

fn fields(k: Kind) -> Fields {
    k.fields()
        .iter()
        .map(|name| Field::new(*name, DataType::Float64, false))
        .collect()
}
pub(super) fn field(name: &str, k: Kind) -> Field {
    Field::new(name, DataType::Struct(fields(k)), true).with_metadata(HashMap::from([
        (EXTENSION_TYPE_NAME_KEY.into(), "geoarrow.box".into()),
        (EXTENSION_TYPE_METADATA_KEY.into(), "{}".into()),
    ]))
}
pub(super) struct Builder {
    k: Kind,
    bounds: Vec<Float64Builder>,
    valid: NullBufferBuilder,
}
impl Builder {
    pub(super) fn new(k: Kind) -> Self {
        Self {
            k,
            bounds: std::iter::repeat_with(Float64Builder::new)
                .take(k.width())
                .collect(),
            valid: NullBufferBuilder::new(0),
        }
    }
    /// Append one text-format value. A missing box keeps non-null children, as GeoArrow requires.
    pub(super) fn append(&mut self, value: Option<&[u8]>) -> Result<(), Failure> {
        match value {
            Some(text) => {
                let b = self.k.parse(text)?;
                for (column, v) in self.bounds.iter_mut().zip(b.values()) {
                    column.append_value(*v);
                }
            },
            None => {
                for column in &mut self.bounds {
                    column.append_value(f64::NAN);
                }
            },
        }
        self.valid.append(value.is_some());
        Ok(())
    }
    pub(super) fn finish(&mut self) -> ArrayRef {
        Arc::new(StructArray::new(
            fields(self.k),
            self.bounds
                .iter_mut()
                .map(|b| Arc::new(b.finish()) as ArrayRef)
                .collect(),
            self.valid.finish(),
        ))
    }
}
