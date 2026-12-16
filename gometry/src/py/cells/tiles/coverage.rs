//! Internal tile coverer adapter. Cell arrays are returned directly.

use crate::grid::tile::{self as kernel, Tile, ensure_cover_latitudes};
use crate::py::cells::coverage_ops::{
    GridCoverError, LatitudeCheck, RectCoverSpec, build_rect_coverage_ids, parse_max_cells,
};
use crate::py::cells::tiles::cell::parse_tile_zoom;
use crate::py::cells::{
    Bound, CellRule, GridKind, Py, PyAny, PyResult, Python, grid_cover_dispatch, pyfunction,
};

struct TileCoverSpec;
impl RectCoverSpec for TileCoverSpec {
    const LATITUDE_CHECK: Option<LatitudeCheck> = Some(|bounds, poles| {
        ensure_cover_latitudes(bounds.miny(), bounds.maxy(), poles)
            .map_err(GridCoverError::TileLatitude)
    });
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
/// array input, with tiles selected by ``cell_rule``.
///
/// Coverage tests the geometry after WGS 84 normalization. It is not a
/// complete filter for independently assigned point IDs. Use `SpatialIndex`
/// in the source Space to find matching rows.
///
/// Each point, line or polygon (including its holes) must fit the square
/// tile grid in latitude, counting spherical arc extrema between vertices.
/// A part that covers a physical pole may extend past the corresponding
/// edge. Only tiles in the grid can match; a pole alone returns no tiles.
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
///     Coverage uses the tile boundaries returned as binary64 coordinates.
///     Independently calculated Web Mercator bounds can round differently.
///
/// cell_rule : {'within', 'center', 'overlap', 'bbox'}, default 'overlap'
///     Select cells wholly inside, cells whose center is covered, all cells
///     touching the geometry (including the boundary), or cells meeting a
///     part's envelope (split at the antimeridian), respectively.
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
///     If a scalar geometry is empty or a part extends outside the square Web
///     Mercator tile grid (±85.0511287798066°) without reaching that pole.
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
            build_rect_coverage_ids::<TileCoverSpec>(geometry, zoom, cell_rule, effective_max_cells)
        },
    )
}
