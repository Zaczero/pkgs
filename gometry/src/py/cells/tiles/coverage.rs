//! Internal tile coverer adapter. Cell arrays are returned directly.

use crate::grid::tile::{self as kernel, Tile, ensure_cover_shape_in_tile_domain};
use crate::py::cells::coverage_ops::{
    GridCoverError, RectCoverSpec, build_rect_coverage_ids, coverage_factory_shapes,
    parse_max_cells,
};
use crate::py::cells::tiles::cell::parse_tile_zoom;
use crate::py::cells::{
    Bound, CellRule, GridKind, Py, PyAny, PyResult, Python, grid_cover_dispatch, pyfunction,
};

struct TileCoverSpec;
impl RectCoverSpec for TileCoverSpec {
    type Cell = Tile;
    fn roots() -> Vec<Tile> {
        vec![kernel::root()]
    }
    fn id(cell: &Tile) -> u64 {
        cell.id()
    }
}

/// Cover a geometry with Web Mercator tiles at a fixed zoom.
///
/// The result is a ``CellArray`` for scalar input or ``ListArray[CellArray]`` for
/// array input, with tiles selected by ``cell_rule``. Keep the source geometry
/// separately and use the free ``gm.*`` predicates for exact geometry
/// questions.
///
/// Parameters
/// ----------
/// geom : Geometry, GeometryArray, or iterable of Geometry or None
///     Geometry to cover (WGS84 lon/lat or projected). A scalar returns a
///     flat cell array; an array or iterable returns one group per input row.
///     ``None`` produces a missing group; a present empty geometry produces
///     an empty group.
///
/// zoom : int
///     Tile zoom (``0``-``29``; finer at higher values).
///     Tile rectangles use their emitted binary64 boundaries; this is a
///     representational contract rather than exact ideal-transcendental
///     Web Mercator arithmetic.
///
/// cell_rule : {'within', 'center', 'overlap', 'bbox'}, default 'overlap'
///     Which cells to materialize. ``'within'`` selects cells entirely inside;
///     ``'center'`` selects cells whose center is inside; ``'overlap'``
///     selects every cell touching the geometry; and ``'bbox'`` selects every
///     cell meeting the geometry's envelope (one window per part, split at the
///     antimeridian). The rule never affects exact predicates.
///
/// max_cells : int or None, default 1000000
///     Hard cap on returned cells and retained result allocation. Discarded
///     candidates do not consume it; array calls apply it cumulatively across
///     groups. Pass ``None`` for unlimited output (bounded only by memory).
///
/// Returns
/// -------
/// CellArray or ListArray[CellArray]
///     A scalar returns a ``CellArray``; an array returns one ``CellArray``
///     group per input geometry.
///
/// Raises
/// ------
/// GeometryError
///     If the geometry, zoom, ``cell_rule``, or ``max_cells`` is invalid.
/// InvalidGeometryError
///     If the geometry is empty or any non-polar latitude is outside the square
///     Web Mercator tile grid (±85.05112878 degrees).
/// ResourceLimitError
///     If the returned coverage would exceed ``max_cells``.
///
/// Examples
/// --------
/// >>> import gometry as gm
/// >>> point = gm.Point(1, 1)
/// >>> cells = gm.tile_cover(point, zoom=0)
/// >>> len(cells)
/// 1
///
#[pyfunction]
#[pyo3(
    signature = (geom, zoom, *, cell_rule = CellRule::Overlap, max_cells = Some(crate::grid::GRID_MAX_CELLS)),
    text_signature = "(geom, zoom, *, cell_rule='overlap', max_cells=1000000)"
)]
pub(super) fn tile_cover(
    py: Python<'_>,
    geom: &Bound<'_, PyAny>,
    zoom: &Bound<'_, PyAny>,
    cell_rule: CellRule,
    #[pyo3(from_py_with = parse_max_cells)] max_cells: Option<usize>,
) -> PyResult<Py<PyAny>> {
    let zoom = parse_tile_zoom(zoom)?;
    grid_cover_dispatch(
        py,
        geom,
        GridKind::Tile,
        max_cells,
        |geometry, effective_max_cells| {
            if geometry.shape.is_empty() {
                return Err(GridCoverError::Empty("Tile"));
            }
            if let Err(lat) = ensure_cover_shape_in_tile_domain(&geometry.shape) {
                return Err(GridCoverError::TileLatitude(lat));
            }
            let bbox_shape = (cell_rule == CellRule::Bbox)
                .then(|| coverage_factory_shapes(geometry, "Tile"))
                .transpose()?;
            let cover_shape = bbox_shape
                .as_ref()
                .unwrap_or_else(|| geometry.shape.as_ref());
            build_rect_coverage_ids::<TileCoverSpec>(
                geometry,
                cover_shape,
                zoom,
                cell_rule,
                effective_max_cells,
            )
        },
    )
}
