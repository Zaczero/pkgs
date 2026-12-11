//! S2 scalar construction and the shared hierarchical-cell interface.

use crate::py::cells::{
    Bound, GridKind, Py, PyAny, PyAnyMethods as _, PyCellArray, PyResult, Python, construct_s2_cell,
};
use crate::py::errors::{ParseFormat, parse_error};

#[pymethods]
impl PyS2Cell {
    /// One S2 cell from an id, token, lon/lat pair, or point geometry.
    ///
    /// Parameters
    /// ----------
    /// value : S2Cell, int, str, float, or Point
    ///     An existing cell, id, token, longitude of a ``lon, lat`` pair, or
    ///     a point geometry.
    ///
    /// lat : float, optional
    ///     Latitude when ``value`` is a scalar longitude.
    ///
    /// level : int, optional
    ///     S2 level (``0``-``30``); required for coordinate construction.
    ///
    /// Returns
    /// -------
    /// S2Cell
    ///
    /// Raises
    /// ------
    /// ParseError
    ///     If ``value`` is not a valid S2 cell id or token.
    /// GeometryError
    ///     If ``level`` is out of range.
    /// InvalidGeometryError
    ///     If a scalar coordinate is non-finite or out of range.
    #[new]
    #[pyo3(
        signature = (value, /, lat = None, *, level = None),
        text_signature = "(value, /, lat=None, *, level=None)"
    )]
    fn new(
        value: &Bound<'_, PyAny>,
        lat: Option<&Bound<'_, PyAny>>,
        level: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<Self> {
        construct_s2_cell(value, lat, level)
    }

    /// S2 level of this cell (``0``-``30``).
    ///
    /// Returns
    /// -------
    /// int
    #[getter]
    #[expect(
        clippy::trivially_copy_pass_by_ref,
        reason = "PyO3 exposes this immutable S2 cell property through a borrowed receiver"
    )]
    fn level(&self) -> u8 {
        self.cell.depth()
    }

    /// The 64-bit S2 cell id.
    ///
    /// Returns
    /// -------
    /// int
    #[getter]
    #[expect(
        clippy::trivially_copy_pass_by_ref,
        reason = "PyO3 exposes this immutable S2 cell property through a borrowed receiver"
    )]
    const fn id(&self) -> u64 {
        self.cell.raw()
    }

    /// Compact lowercase hexadecimal S2 cell token.
    ///
    /// Returns
    /// -------
    /// str
    #[getter]
    #[expect(
        clippy::trivially_copy_pass_by_ref,
        reason = "PyO3 exposes this immutable S2 cell property through a borrowed receiver"
    )]
    fn token(&self) -> String {
        self.cell.token()
    }
}

grid_cell_common_pymethods! {
    impl PyS2Cell {
        kind: GridKind::S2Cell,
        class_name: "S2Cell",
        depth: level,
        depth_name: "level",
        parse_depth: parse_s2_level,
        parse_cell: s2_cell_id,
        unpickle: "_unpickle_s2_cell_v1",
        nbytes: std::mem::size_of::<u64>(),
        parent_text_signature: "($self, level=None)",
        children_text_signature: "($self, level=None)",
        neighbors_doc: "The four edge-adjacent cells at this cell's level.",
        candidate_doc: "other : S2Cell, int, or str",
        descendant_count_doc: "The exact descendant count.",
        parse_error_doc: "If an id or token is not a valid cell.",
        example_parent: r">>> import gometry as gm
>>> cell = gm.S2Cell(-122.4194, 37.7749, level=12)
>>> cell.parent(10).token
'808581'
",
        example_children: r">>> import gometry as gm
>>> cell = gm.S2Cell(-122.4194, 37.7749, level=12)
>>> len(cell.children(13))
4
",
        example_children_count: r">>> import gometry as gm
>>> cell = gm.S2Cell(-122.4194, 37.7749, level=12)
>>> cell.children_count(13)
4
",
        example_contains: r">>> import gometry as gm
>>> cell = gm.S2Cell(-122.4194, 37.7749, level=12)
>>> child = cell.children(13)[0]
>>> assert child is not None
>>> cell.contains(child)
True
",
        example_intersects: r">>> import gometry as gm
>>> cell = gm.S2Cell(-122.4194, 37.7749, level=12)
>>> cell.intersects(cell.parent(10))
True
",
        repr: s2,
        cell_int: |cell| cell.cell.raw(),
    }
}

#[expect(
    clippy::unnecessary_wraps,
    reason = "matches shared scalar cell-constructor callback signature returning PyResult"
)]
pub(crate) fn s2_cell_from_xy(lon: f64, lat: f64, level: S2Level) -> PyResult<PyS2Cell> {
    Ok(PyS2Cell {
        cell: CellId::from_lonlat(lon, lat).leaf_parent(level),
    })
}

pub(crate) fn s2_cell_id(cell: &Bound<'_, PyAny>) -> PyResult<CellId> {
    if let Ok(cell) = cell.cast_exact::<PyS2Cell>() {
        let cell = cell.get();
        return Ok(cell.cell);
    }
    if pyo3_extra::protocol::has_non_bool_index(cell) {
        let integer = crate::py_index_object("S2 cell id", cell)?;
        let id = integer.extract::<u64>().map_err(|_| {
            parse_error(
                "S2 cell id must be a non-negative 64-bit integer",
                ParseFormat::S2,
            )
        })?;
        return CellId::from_raw(id)
            .ok_or_else(|| parse_error(format!("invalid S2 cell id {id}"), ParseFormat::S2));
    }
    let text = crate::py_text_borrow(
        cell,
        "S2 cell must be an S2Cell, integer id, or string token",
    )?;
    CellId::from_token(text.as_ref())
        .ok_or_else(|| parse_error(format!("invalid S2 cell token {text:?}"), ParseFormat::S2))
}

use pyo3::pymethods;

use crate::Typed;
use crate::grid::cell::HierarchicalCell as _;
use crate::grid::s2::cellid::{CellId, S2Level};
use crate::py::cells::cell_ops::{
    cell_boundary, cell_center, cell_contains, cell_descendant_count, cell_hash, cell_intersects,
    cell_neighbors_array, cell_parent, cell_reduce, cell_richcmp,
};
use crate::py::cells::s2::{PyS2Cell, parse_s2_level};
