//! XYZ tiles: the Tile class and the top-level `tile_*` functions.

use pyo3::prelude::*;

mod cell;
mod coverage;
mod functions;

use cell::_unpickle_tile_v1;
pub(crate) use cell::{PyTile, parse_tile_zoom, tile_arg};
use coverage::tile_cover;
use functions::{tile_bounding_cell, tile_cells};

pub(super) fn register(m: &Bound<'_, PyModule>) -> PyResult<()> {
    crate::add_functions!(m;
        tile_cells, tile_cover,
        tile_bounding_cell,
        _unpickle_tile_v1,
    );
    crate::add_classes!(m; PyTile);
    Ok(())
}
