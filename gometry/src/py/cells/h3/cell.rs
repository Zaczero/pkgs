use h3o::CoordIJ;
use pyo3::prelude::*;

use crate::grid::cell::{GridCell, HierarchicalCell as _};
use crate::py::cells::cell_ops::{
    cell_boundary, cell_center, cell_contains, cell_descendant_count, cell_hash, cell_intersects,
    cell_neighbors_array, cell_parent, cell_reduce, cell_richcmp,
};
use crate::py::cells::h3::{
    CellIndex, LocalIJ, PyH3Cell, PyH3Edge, PyH3EdgeArray, PyH3VertexArray, h3_cell_index,
    parse_h3_grid_k, parse_h3_resolution,
};
use crate::py::cells::{GridKind, PyCellArray, construct_h3_cell};
use crate::py::errors::GeometryError;
use crate::{Typed, py_i64_required};

#[pymethods]
impl PyH3Cell {
    /// One H3 cell from an id, token, lon/lat pair, or point geometry.
    ///
    /// Parameters
    /// ----------
    /// value : H3Cell, int, str, float, or Point
    ///     An existing cell, id, token, longitude of a ``lon, lat`` pair, or
    ///     a point geometry.
    ///
    /// lat : float, optional
    ///     Latitude when ``value`` is a scalar longitude.
    ///
    /// resolution : int, optional
    ///     H3 resolution (``0``-``15``); required for coordinate construction.
    ///
    /// Returns
    /// -------
    /// H3Cell
    ///
    /// Raises
    /// ------
    /// ParseError
    ///     If ``value`` is not a valid H3 cell id or token.
    /// GeometryError
    ///     If ``resolution`` is out of range.
    /// InvalidGeometryError
    ///     If a scalar coordinate is non-finite or out of range.
    ///
    /// Examples
    /// --------
    /// >>> import gometry as gm
    /// >>> gm.H3Cell(13.4, 52.5, resolution=7).resolution
    /// 7
    #[new]
    #[pyo3(
        signature = (value, /, lat = None, *, resolution = None),
        text_signature = "(value, /, lat=None, *, resolution=None)"
    )]
    fn new(
        value: &Bound<'_, PyAny>,
        lat: Option<&Bound<'_, PyAny>>,
        resolution: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<Self> {
        construct_h3_cell(value, lat, resolution)
    }

    /// H3 resolution of this cell (``0``-``15``).
    ///
    /// Returns
    /// -------
    /// int
    #[getter]
    #[expect(
        clippy::trivially_copy_pass_by_ref,
        reason = "PyO3 requires borrowed receivers for these immutable H3 cell methods"
    )]
    fn resolution(&self) -> u8 {
        self.cell.depth()
    }

    /// The 64-bit H3 cell id.
    ///
    /// Returns
    /// -------
    /// int
    #[getter]
    #[expect(
        clippy::trivially_copy_pass_by_ref,
        reason = "PyO3 requires borrowed receivers for these immutable H3 cell methods"
    )]
    fn id(&self) -> u64 {
        u64::from(self.cell)
    }

    /// The 15-character lowercase hex token of the cell id.
    ///
    /// Returns
    /// -------
    /// str
    #[getter]
    #[expect(
        clippy::trivially_copy_pass_by_ref,
        reason = "PyO3 requires borrowed receivers for these immutable H3 cell methods"
    )]
    fn token(&self) -> String {
        self.cell.token()
    }

    /// Whether this cell is one of the 12 pentagons at its resolution.
    ///
    /// Returns
    /// -------
    /// bool
    #[getter]
    #[expect(
        clippy::trivially_copy_pass_by_ref,
        reason = "PyO3 requires borrowed receivers for these immutable H3 cell methods"
    )]
    fn is_pentagon(&self) -> bool {
        self.cell.is_pentagon()
    }

    /// Return the child whose center coincides with this cell's center.
    ///
    /// Parameters
    /// ----------
    /// resolution : int
    ///     Target resolution (``0``-``15``); must not be coarser than this
    ///     cell's.
    ///
    /// Returns
    /// -------
    /// H3Cell
    ///     The center child at ``resolution``.
    ///
    /// Raises
    /// ------
    /// GeometryError
    ///     If ``resolution`` is out of range or coarser than the cell's.
    ///
    /// Examples
    /// --------
    /// >>> import gometry as gm
    /// >>> cell = gm.h3_cover(gm.Point(-122.4194, 37.7749, crs=4326), resolution=7)[0]
    /// >>> assert cell is not None
    /// >>> cell.center_child(resolution=8).token
    /// '8828308281fffff'
    #[expect(
        clippy::trivially_copy_pass_by_ref,
        reason = "PyO3 requires borrowed receivers for these immutable H3 cell methods"
    )]
    fn center_child(&self, resolution: &Bound<'_, PyAny>) -> PyResult<Self> {
        let resolution = parse_h3_resolution(resolution)?;
        self.cell
            .center_child(resolution)
            .map(|cell| Self { cell })
            .ok_or_else(|| GeometryError::new_err("children resolution must be >= cell resolution"))
    }

    /// Return the child at ``position`` in this cell's ordered descendants.
    ///
    /// The inverse of ``child_position``:
    /// ``cell.child_at(position, resolution)`` recovers the cell that
    /// reported ``position`` at this cell's resolution.
    ///
    /// Parameters
    /// ----------
    /// position : int
    ///     Zero-based position among this cell's descendants at
    ///     ``resolution`` (``0`` to ``children_count(resolution) - 1``).
    /// resolution : int
    ///     Target resolution (``0``-``15``); must not be coarser than this
    ///     cell's.
    ///
    /// Returns
    /// -------
    /// H3Cell
    ///     The descendant cell at ``position``.
    ///
    /// Raises
    /// ------
    /// GeometryError
    ///     If ``resolution`` is out of range or coarser than the cell's.
    ///
    /// Examples
    /// --------
    /// >>> import gometry as gm
    /// >>> cell = gm.h3_cover(gm.Point(-122.4194, 37.7749, crs=4326), resolution=7)[0]
    /// >>> assert cell is not None
    /// >>> cell.child_at(0, 8).token
    /// '8828308281fffff'
    #[expect(
        clippy::trivially_copy_pass_by_ref,
        reason = "PyO3 requires borrowed receivers for these immutable H3 cell methods"
    )]
    fn child_at(
        &self,
        position: &Bound<'_, PyAny>,
        resolution: &Bound<'_, PyAny>,
    ) -> PyResult<Self> {
        let position = py_i64_required("child position", position)?;
        let resolution = parse_h3_resolution(resolution)?;
        if resolution < self.cell.resolution() {
            return Err(GeometryError::new_err(
                "children resolution must be >= cell resolution",
            ));
        }
        u64::try_from(position)
            .ok()
            .and_then(|position| self.cell.child_at(position, resolution))
            .map(|cell| Self { cell })
            .ok_or_else(|| {
                GeometryError::new_err(format!(
                    "child position must be between 0 and children_count - 1, got {position}"
                ))
            })
    }

    /// The cell's topological vertices, with canonical shared identity.
    ///
    /// Adjacent cells return the *same* vertex objects for their shared
    /// corners (equal ids), so vertices deduplicate across a coverage —
    /// unlike `polygon`, which yields per-cell coordinate copies.
    ///
    /// Returns
    /// -------
    /// H3VertexArray
    ///     Five vertices for a pentagon, six for a hexagon.
    #[getter]
    #[expect(
        clippy::trivially_copy_pass_by_ref,
        reason = "PyO3 requires borrowed receivers for these immutable H3 cell methods"
    )]
    fn vertices(&self) -> PyH3VertexArray {
        let ids: Vec<u64> = self.cell.vertexes().map(u64::from).collect();
        PyH3VertexArray::from_ids(ids)
    }

    /// Return the directed edge from this cell to a neighboring cell.
    ///
    /// Parameters
    /// ----------
    /// destination : H3Cell, int, or str
    ///     The neighboring cell the edge points into.
    ///
    /// Returns
    /// -------
    /// H3Edge
    ///
    /// Raises
    /// ------
    /// GeometryError
    ///     If ``destination`` is not a neighbor of this cell.
    /// ParseError
    ///     If ``destination`` is not a valid H3 cell.
    ///
    /// Examples
    /// --------
    /// >>> import gometry as gm
    /// >>> cell = gm.H3Cell(13.4, 52.5, resolution=7)
    /// >>> neighbor = cell.neighbors[0]
    /// >>> assert neighbor is not None
    /// >>> edge = cell.edge(neighbor)
    /// >>> (edge.origin == cell, edge.destination == neighbor)
    /// (True, True)
    #[expect(
        clippy::trivially_copy_pass_by_ref,
        reason = "PyO3 requires borrowed receivers for these immutable H3 cell methods"
    )]
    fn edge(&self, destination: &Bound<'_, PyAny>) -> PyResult<PyH3Edge> {
        let destination = h3_cell_index(destination)?;
        self.cell
            .edge(destination)
            .map(|edge| PyH3Edge { edge })
            .ok_or_else(|| {
                GeometryError::new_err(format!(
                    "destination {destination} is not a neighbor of cell {}",
                    self.cell
                ))
            })
    }

    /// The directed edges leaving this cell (6, or 5 on a pentagon).
    ///
    /// Returns
    /// -------
    /// H3EdgeArray
    #[getter]
    #[expect(
        clippy::trivially_copy_pass_by_ref,
        reason = "PyO3 requires borrowed receivers for these immutable H3 cell methods"
    )]
    fn edges(&self) -> PyH3EdgeArray {
        let ids: Vec<u64> = self.cell.edges().map(u64::from).collect();
        PyH3EdgeArray::from_ids(ids)
    }

    /// Return cells within k grid steps (filled disk).
    ///
    /// Parameters
    /// ----------
    /// k : int
    ///     Grid radius in steps (``>= 0``); ``k=0`` is this cell alone.
    /// max_cells : int or None, default 1000000
    ///     Hard cap on returned cells. Pass ``None`` for unlimited traversal.
    ///
    /// Returns
    /// -------
    /// CellArray of H3Cell
    ///
    /// Raises
    /// ------
    /// GeometryError
    ///     If ``k`` or ``max_cells`` is negative or out of range.
    /// ResourceLimitError
    ///     If the result exceeds ``max_cells``.
    ///
    /// Examples
    /// --------
    /// >>> import gometry as gm
    /// >>> cell = gm.h3_cover(gm.Point(-122.4194, 37.7749, crs=4326), resolution=7)[0]
    /// >>> assert cell is not None
    /// >>> len(cell.grid_disk(1))
    /// 7
    #[pyo3(signature = (k, *, max_cells = Some(1_000_000)), text_signature = "($self, k, *, max_cells=1000000)")]
    #[expect(
        clippy::trivially_copy_pass_by_ref,
        reason = "PyO3 requires borrowed receivers for these immutable H3 cell methods"
    )]
    fn grid_disk(
        &self,
        k: &Bound<'_, PyAny>,
        #[pyo3(from_py_with = crate::strict_optional_i64)] max_cells: Option<i64>,
    ) -> PyResult<PyCellArray> {
        let k = parse_h3_grid_k(k)?;
        let max_cells = super::super::coverage_ops::parse_max_cells(max_cells)?;
        let ids: Vec<u64> = try_h3_grid_disk_cells_with_budget(self.cell, k, max_cells)
            .map_err(super::super::coverage_ops::cover_budget_err)?
            .into_iter()
            .map(u64::from)
            .collect();
        Ok(PyCellArray::from_ids(GridKind::H3Cell, ids))
    }

    /// Return cells exactly ``k`` grid steps away (hollow ring).
    ///
    /// Parameters
    /// ----------
    /// k : int
    ///     Grid radius in steps (``>= 0``); ``k=0`` is this cell alone.
    /// max_cells : int or None, default 1000000
    ///     Hard cap on returned cells. Pass ``None`` for unlimited traversal.
    ///
    /// Returns
    /// -------
    /// CellArray of H3Cell
    ///
    /// Raises
    /// ------
    /// GeometryError
    ///     If ``k`` or ``max_cells`` is negative or out of range.
    /// ResourceLimitError
    ///     If the result exceeds ``max_cells``.
    ///
    /// Examples
    /// --------
    /// >>> import gometry as gm
    /// >>> cell = gm.h3_cover(gm.Point(-122.4194, 37.7749, crs=4326), resolution=7)[0]
    /// >>> assert cell is not None
    /// >>> len(cell.grid_ring(1))
    /// 6
    #[pyo3(signature = (k, *, max_cells = Some(1_000_000)), text_signature = "($self, k, *, max_cells=1000000)")]
    #[expect(
        clippy::trivially_copy_pass_by_ref,
        reason = "PyO3 requires borrowed receivers for these immutable H3 cell methods"
    )]
    fn grid_ring(
        &self,
        k: &Bound<'_, PyAny>,
        #[pyo3(from_py_with = crate::strict_optional_i64)] max_cells: Option<i64>,
    ) -> PyResult<PyCellArray> {
        let k = parse_h3_grid_k(k)?;
        let max_cells = super::super::coverage_ops::parse_max_cells(max_cells)?;
        let ids: Vec<u64> = try_h3_grid_ring_cells_with_budget(self.cell, k, max_cells)
            .map_err(super::super::coverage_ops::cover_budget_err)?
            .into_iter()
            .map(u64::from)
            .collect();
        Ok(PyCellArray::from_ids(GridKind::H3Cell, ids))
    }

    /// Test whether ``other`` is an edge-adjacent neighbor of this cell.
    ///
    /// Parameters
    /// ----------
    /// other : H3Cell, int, or str
    ///     The candidate neighbor; must share this cell's resolution.
    ///
    /// Returns
    /// -------
    /// bool
    ///
    /// Raises
    /// ------
    /// GeometryError
    ///     If the cells cannot be compared (different resolutions).
    /// ParseError
    ///     If ``other`` is not a valid H3 cell.
    ///
    /// Examples
    /// --------
    /// >>> import gometry as gm
    /// >>> cell = gm.h3_cover(gm.Point(-122.4194, 37.7749, crs=4326), resolution=7)[0]
    /// >>> assert cell is not None
    /// >>> neighbor = list(cell.neighbors)[0]
    /// >>> assert neighbor is not None
    /// >>> cell.is_neighbor(neighbor)
    /// True
    #[expect(
        clippy::trivially_copy_pass_by_ref,
        reason = "PyO3 requires borrowed receivers for these immutable H3 cell methods"
    )]
    fn is_neighbor(&self, other: &Bound<'_, PyAny>) -> PyResult<bool> {
        let other = h3_cell_index(other)?;
        self.cell
            .is_neighbor_with(other)
            .map_err(|error| GeometryError::new_err(error.to_string()))
    }

    /// Local ``(i, j)`` coordinates of this cell relative to ``origin``
    /// (the H3 local-IJ indexing space, for grid algebra around an anchor).
    ///
    /// Parameters
    /// ----------
    /// origin : H3Cell, int, or str
    ///     Anchor cell; must share this cell's resolution and be near it.
    ///
    /// Returns
    /// -------
    /// tuple of int
    ///     The ``(i, j)`` coordinates.
    ///
    /// Raises
    /// ------
    /// GeometryError
    ///     If the cells are too far apart for local IJ.
    /// ParseError
    ///     If ``origin`` is not a valid H3 cell.
    ///
    /// Examples
    /// --------
    /// >>> import gometry as gm
    /// >>> cell = gm.h3_cover(gm.Point(-122.4194, 37.7749, crs=4326), resolution=7)[0]
    /// >>> assert cell is not None
    /// >>> cell.local_ij(cell)
    /// (160, 88)
    #[expect(
        clippy::trivially_copy_pass_by_ref,
        reason = "PyO3 requires borrowed receivers for these immutable H3 cell methods"
    )]
    fn local_ij(&self, origin: &Bound<'_, PyAny>) -> PyResult<(i32, i32)> {
        let origin = h3_cell_index(origin)?;
        let local = self
            .cell
            .to_local_ij(origin)
            .map_err(|error| GeometryError::new_err(error.to_string()))?;
        Ok((local.coord.i, local.coord.j))
    }

    /// Return the cell at local ``(i, j)`` coordinates relative to this origin —
    /// the inverse of `local_ij`.
    ///
    /// Parameters
    /// ----------
    /// i, j : int
    ///     Local IJ coordinates.
    ///
    /// Returns
    /// -------
    /// H3Cell
    ///
    /// Raises
    /// ------
    /// GeometryError
    ///     If ``(i, j)`` cannot be mapped back to a valid H3 cell from this
    ///     origin.
    /// TypeError
    ///     If ``i`` or ``j`` is not an integer.
    ///
    /// Examples
    /// --------
    /// >>> import gometry as gm
    /// >>> cell = gm.h3_cover(gm.Point(-122.4194, 37.7749, crs=4326), resolution=7)[0]
    /// >>> assert cell is not None
    /// >>> cell.cell_from_local_ij(160, 88).token
    /// '872830828ffffff'
    #[expect(
        clippy::trivially_copy_pass_by_ref,
        reason = "PyO3 requires borrowed receivers for these immutable H3 cell methods"
    )]
    fn cell_from_local_ij(
        &self,
        #[pyo3(from_py_with = crate::strict_i32)] i: i32,
        #[pyo3(from_py_with = crate::strict_i32)] j: i32,
    ) -> PyResult<Self> {
        let cell = CellIndex::try_from(LocalIJ::new(self.cell, CoordIJ::new(i, j)))
            .map_err(|error| GeometryError::new_err(error.to_string()))?;
        Ok(Self { cell })
    }

    /// The base (resolution-0) cell number this cell descends from
    /// (0-121).
    ///
    /// Returns
    /// -------
    /// int
    #[getter]
    #[expect(
        clippy::trivially_copy_pass_by_ref,
        reason = "PyO3 requires borrowed receivers for these immutable H3 cell methods"
    )]
    fn base_cell(&self) -> u8 {
        self.cell.base_cell().into()
    }

    /// This cell's position among `parent(resolution)`'s descendants at
    /// this cell's resolution, or None when resolution is finer than
    /// the cell's own.
    ///
    /// Parameters
    /// ----------
    /// resolution : int
    ///     The ancestor resolution to count from.
    ///
    /// Returns
    /// -------
    /// int or None
    ///
    /// Raises
    /// ------
    /// GeometryError
    ///     If ``resolution`` is out of range (``0``-``15``).
    /// TypeError
    ///     If ``resolution`` is not an integer.
    ///
    /// Examples
    /// --------
    /// >>> import gometry as gm
    /// >>> cell = gm.h3_cover(gm.Point(-122.4194, 37.7749, crs=4326), resolution=7)[0]
    /// >>> assert cell is not None
    /// >>> child = cell.children(resolution=8)[0]
    /// >>> assert child is not None
    /// >>> child.child_position(7)
    /// 0
    #[expect(
        clippy::trivially_copy_pass_by_ref,
        reason = "PyO3 requires borrowed receivers for these immutable H3 cell methods"
    )]
    fn child_position(&self, resolution: &Bound<'_, PyAny>) -> PyResult<Option<u64>> {
        let resolution = parse_h3_resolution(resolution)?;
        Ok(self.cell.child_position(resolution))
    }

    /// Grid-step distance to another cell.
    ///
    /// Parameters
    /// ----------
    /// other : H3Cell, int, or str
    ///     The target cell; must share this cell's resolution.
    ///
    /// Returns
    /// -------
    /// int
    ///
    /// Raises
    /// ------
    /// GeometryError
    ///     If the cells cannot be connected (different resolutions or too far apart).
    /// ParseError
    ///     If ``other`` is not a valid H3 cell.
    ///
    /// Examples
    /// --------
    /// >>> import gometry as gm
    /// >>> cell = gm.h3_cover(gm.Point(-122.4194, 37.7749, crs=4326), resolution=7)[0]
    /// >>> assert cell is not None
    /// >>> neighbor = list(cell.neighbors)[0]
    /// >>> assert neighbor is not None
    /// >>> cell.grid_distance(neighbor)
    /// 1
    #[expect(
        clippy::trivially_copy_pass_by_ref,
        reason = "PyO3 requires borrowed receivers for these immutable H3 cell methods"
    )]
    fn grid_distance(&self, other: &Bound<'_, PyAny>) -> PyResult<i32> {
        self.cell
            .grid_distance(h3_cell_index(other)?)
            .map_err(|error| GeometryError::new_err(error.to_string()))
    }

    /// Grid path of cells to another cell.
    ///
    /// Parameters
    /// ----------
    /// other : H3Cell, int, or str
    ///     The target cell; must share this cell's resolution.
    /// max_cells : int or None, default 1000000
    ///     Hard cap on returned cells. Pass ``None`` for unlimited traversal.
    ///
    /// Returns
    /// -------
    /// CellArray of H3Cell
    ///
    /// Raises
    /// ------
    /// GeometryError
    ///     If the cells cannot be connected or ``max_cells`` is invalid.
    /// ResourceLimitError
    ///     If the path exceeds ``max_cells``.
    /// ParseError
    ///     If ``other`` is not a valid H3 cell.
    ///
    /// Examples
    /// --------
    /// >>> import gometry as gm
    /// >>> cell = gm.h3_cover(gm.Point(-122.4194, 37.7749, crs=4326), resolution=7)[0]
    /// >>> assert cell is not None
    /// >>> nbr = list(cell.neighbors)[0]
    /// >>> assert nbr is not None
    /// >>> len(cell.grid_path(nbr))
    /// 2
    #[pyo3(signature = (other, *, max_cells = Some(1_000_000)), text_signature = "($self, other, *, max_cells=1000000)")]
    #[expect(
        clippy::trivially_copy_pass_by_ref,
        reason = "PyO3 requires borrowed receivers for these immutable H3 cell methods"
    )]
    fn grid_path(
        &self,
        other: &Bound<'_, PyAny>,
        #[pyo3(from_py_with = crate::strict_optional_i64)] max_cells: Option<i64>,
    ) -> PyResult<PyCellArray> {
        let max_cells = super::super::coverage_ops::parse_max_cells(max_cells)?;
        let other = h3_cell_index(other)?;
        if let Some(limit) = max_cells {
            let distance = self
                .cell
                .grid_distance(other)
                .map_err(|error| GeometryError::new_err(error.to_string()))?;
            let path_len = usize::try_from(distance)
                .ok()
                .and_then(|distance| distance.checked_add(1))
                .unwrap_or(usize::MAX);
            crate::grid::ensure_cover_budget(path_len, Some(limit))
                .map_err(super::super::coverage_ops::cover_budget_err)?;
        }
        let cells = self
            .cell
            .grid_path_cells(other)
            .map_err(|error| GeometryError::new_err(error.to_string()))?;
        let mut ids = Vec::new();
        for cell in cells {
            let cell = cell.map_err(|error| GeometryError::new_err(error.to_string()))?;
            crate::grid::ensure_cover_budget(ids.len().saturating_add(1), max_cells)
                .map_err(super::super::coverage_ops::cover_budget_err)?;
            ids.push(u64::from(cell));
        }
        Ok(PyCellArray::from_ids(GridKind::H3Cell, ids))
    }
}

fn parse_h3_depth(value: &Bound<'_, PyAny>) -> PyResult<u8> {
    parse_h3_resolution(value).map(Into::into)
}

grid_cell_common_pymethods! {
    impl PyH3Cell {
        kind: GridKind::H3Cell,
        class_name: "H3Cell",
        depth: resolution,
        depth_name: "resolution",
        parse_depth: parse_h3_depth,
        parse_cell: h3_cell_index,
        unpickle: "_unpickle_h3_cell_v1",
        nbytes: std::mem::size_of::<u64>(),
        parent_text_signature: "($self, resolution=None)",
        children_text_signature: "($self, resolution=None)",
        neighbors_doc: "The edge-adjacent neighbor cells (six for a hexagon, five around a pentagon).",
        candidate_doc: "other : H3Cell, int, or str",
        descendant_count_doc: "The exact descendant count (H3 pentagons have slightly fewer than hexagons).",
        parse_error_doc: "If an id or token is not a valid cell.",
        example_parent: r">>> import gometry as gm
>>> cell = gm.h3_cover(gm.Point(-122.4194, 37.7749, crs=4326), resolution=7)[0]
>>> assert cell is not None
>>> cell.parent(resolution=6).token
'86283082fffffff'
",
        example_children: r">>> import gometry as gm
>>> cell = gm.h3_cover(gm.Point(-122.4194, 37.7749, crs=4326), resolution=7)[0]
>>> assert cell is not None
>>> len(cell.children(resolution=8))
7
",
        example_children_count: r">>> import gometry as gm
>>> cell = gm.h3_cover(gm.Point(-122.4194, 37.7749, crs=4326), resolution=7)[0]
>>> assert cell is not None
>>> cell.children_count(resolution=8)
7
",
        example_contains: r">>> import gometry as gm
>>> cell = gm.h3_cover(gm.Point(-122.4194, 37.7749, crs=4326), resolution=7)[0]
>>> assert cell is not None
>>> child = cell.children(resolution=8)[0]
>>> assert child is not None
>>> cell.contains(child)
True
",
        example_intersects: r">>> import gometry as gm
>>> cell = gm.h3_cover(gm.Point(-122.4194, 37.7749, crs=4326), resolution=7)[0]
>>> assert cell is not None
>>> parent = cell.parent(resolution=6)
>>> assert parent is not None
>>> cell.intersects(parent)
True
",
        repr: h3,
        cell_int: |cell| u64::from(cell.cell),
    }
}

fn try_h3_grid_disk_cells_with_budget(
    cell: CellIndex,
    k: u32,
    max_cells: Option<usize>,
) -> Result<Vec<CellIndex>, crate::grid::CoverBudgetExceeded> {
    let mut cells = Vec::new();
    for value in cell.grid_disk_fast(k) {
        let Some(value) = value else {
            cells.clear();
            for value in cell.grid_disk_safe(k) {
                crate::grid::ensure_cover_budget(cells.len().saturating_add(1), max_cells)?;
                cells.push(value);
            }
            return Ok(cells);
        };
        crate::grid::ensure_cover_budget(cells.len().saturating_add(1), max_cells)?;
        cells.push(value);
    }
    Ok(cells)
}

/// The six (five at a pentagon) immediate neighbors: the `k = 1` ring, which
/// fits any budget and so needs none of the ring machinery's limits.
pub(super) fn h3_immediate_neighbors(cell: CellIndex) -> Vec<CellIndex> {
    let mut cells = Vec::with_capacity(6);
    for value in cell.grid_ring_fast(1) {
        let Some(value) = value else {
            cells.clear();
            let mut neighbors = [None; 6];
            for edge in cell.edges() {
                let index = usize::from(u8::from(edge.edge()))
                    .checked_sub(1)
                    .expect("H3 edge directions use one-based codes");
                let slot = neighbors
                    .get_mut(index)
                    .expect("H3 edge direction fits the six neighbor slots");
                *slot = Some(edge.destination());
            }
            // Match the safe disk's J, JK, K, IK, I, IJ traversal order.
            for index in [1, 2, 0, 4, 3, 5] {
                if let Some(neighbor) = neighbors.get(index).copied().flatten() {
                    cells.push(neighbor);
                }
            }
            return cells;
        };
        cells.push(value);
    }
    cells
}

fn try_h3_grid_ring_cells_with_budget(
    cell: CellIndex,
    k: u32,
    max_cells: Option<usize>,
) -> Result<Vec<CellIndex>, crate::grid::CoverBudgetExceeded> {
    let mut cells = Vec::new();
    for value in cell.grid_ring_fast(k) {
        let Some(value) = value else {
            cells.clear();
            for (value, distance) in cell.grid_disk_distances_safe(k) {
                if distance == k {
                    crate::grid::ensure_cover_budget(cells.len().saturating_add(1), max_cells)?;
                    cells.push(value);
                }
            }
            return Ok(cells);
        };
        crate::grid::ensure_cover_budget(cells.len().saturating_add(1), max_cells)?;
        cells.push(value);
    }
    Ok(cells)
}

#[cfg(test)]
mod immediate_neighbor_tests {
    use super::*;

    #[rstest::rstest]
    #[case::h3o_resolution_zero(h3o::Resolution::Zero)]
    #[case::h3o_resolution_seven(h3o::Resolution::Seven)]
    fn immediate_neighbors_preserve_safe_pentagon_order(#[case] resolution: h3o::Resolution) {
        for cell in resolution.pentagons() {
            let expected: Vec<_> = cell
                .grid_disk_distances_safe(1)
                .filter_map(|(neighbor, distance)| (distance == 1).then_some(neighbor))
                .collect();
            assert_eq!(h3_immediate_neighbors(cell), expected);
        }
    }
}
