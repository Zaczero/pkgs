//! Shared vector-tile spatial preparation; binary formats own their encoders and decoders.
mod index;
mod prepare;
mod source;
pub(crate) use prepare::prepare_xy_grid;
pub(crate) use source::source_row_offset;
mod values;
use pyo3::prelude::*;
pub(crate) use values::feature_id;
pub(crate) fn register(module: &Bound<'_, PyModule>) -> PyResult<()> {
    prepare::register(module)
}
