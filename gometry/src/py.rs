mod methods;

pub(crate) mod arrow;
pub(crate) mod arrow_c;
pub(crate) mod cells;
pub(crate) mod circles;
pub(crate) mod classes;
pub(crate) mod crs;
pub(crate) mod errors;
pub(crate) mod feature_selection;
pub(crate) mod feature_values;
pub(crate) mod feature_views;
pub(crate) mod functions;
pub(crate) mod geoarrow;
pub(crate) mod index;
pub(crate) mod list_array;
pub(crate) mod metric;
pub(crate) mod numpy;
pub(crate) mod replace;
pub(crate) mod row;
pub(crate) mod sizeof;
pub(crate) mod space;
pub(crate) mod support;
/// Test-owned PEP-3118 producers (private `_indirect_*` surface).
pub(crate) mod test_buffers;
/// Internal compatibility re-export for non-py crate modules referencing `Groups`.
pub(crate) mod vectors {
    pub(crate) use crate::py::list_array::ListArray as Groups;
}
pub(crate) mod viz;
pub(crate) mod wire_crs;
