use crate::py::cells::h3::{
    CellIndex, PyH3Cell, h3_cell_array, parse_h3_resolution, validate_h3_index_id,
};
use crate::py::cells::{Bound, PyAny, PyCellArray, PyResult, pyfunction};

#[expect(
    clippy::used_underscore_items,
    reason = "the leading underscore is the Python convention for a module-private helper, and pickle stores these names in its stream, so the name is a wire contract rather than a Rust style choice"
)]
/// Rebuild a pickled H3Cell from its 64-bit index (internal; see
/// ``H3Cell.__reduce__``).
#[pyfunction]
pub(super) fn _unpickle_h3_cell_v1(
    #[pyo3(from_py_with = crate::strict_u64)] id: u64,
) -> PyResult<PyH3Cell> {
    Ok(PyH3Cell {
        cell: validate_h3_index_id::<CellIndex>(id)?,
    })
}

/// All pentagon cells at an H3 resolution (twelve per resolution).
///
/// Parameters
/// ----------
/// resolution : int
///     H3 resolution (``0``-``15``).
///
/// Returns
/// -------
/// CellArray of H3Cell
///
/// Raises
/// ------
/// GeometryError
///     If ``resolution`` is out of range.
///
/// Examples
/// --------
/// >>> import gometry as gm
/// >>> len(gm.h3_pentagons(7))
/// 12
#[pyfunction]
pub(super) fn h3_pentagons(resolution: &Bound<'_, PyAny>) -> PyResult<PyCellArray> {
    let resolution = parse_h3_resolution(resolution)?;
    Ok(h3_cell_array(resolution.pentagons()))
}

/// Return the 122 resolution-0 H3 base cells.
///
/// Returns
/// -------
/// CellArray of H3Cell
///
/// Examples
/// --------
/// >>> import gometry as gm
/// >>> len(gm.h3_base_cells())
/// 122
#[pyfunction]
pub(super) fn h3_base_cells() -> PyCellArray {
    h3_cell_array(CellIndex::base_cells())
}
