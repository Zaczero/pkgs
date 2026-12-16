//! Top-level `tile_*` free functions.

use pyo3::types::PyAny;

use crate::grid::tile::{TILE_MAX_LATITUDE, TILE_MAX_ZOOM, Tile, root as tile_root};
use crate::py::cells::tiles::cell::PyTile;
use crate::py::cells::{
    Bound, CellArrayError, GridKind, PyCellArray, PyResult, Python, bounding_query_region,
    dispatch_grid_cell_array, pyfunction,
};
use crate::py::errors::InvalidGeometryError;

/// Build tiles from points, coordinate rows, or parallel lon/lat columns.
///
/// Parameters
/// ----------
/// values : GeometryArray or Features of Point, iterable of Point or None, coordinate matrix, or float
///     Point geometries (``None`` makes a missing cell; empty points are rejected),
///     a coordinate matrix
///     with at least two columns, or WGS84 longitudes. Iterable points must
///     share one CRS and epoch; projected point inputs are reprojected to
///     WGS84. Coordinate matrices use only X and Y, ignoring extra ordinates.
///
/// lat : float or sequence of float, optional
///     WGS84 latitude per row when ``values`` supplies longitudes. Coordinate
///     columns broadcast numpy-style; at least one must be a sequence.
///     Latitudes outside the square Web Mercator tile grid (±85.051129°) raise
///     ``InvalidGeometryError`` (no silent clamp).
///
/// zoom : int or sequence of int
///     Zoom level (0-29; finer at higher values). A scalar broadcasts to
///     every row; an array supplies one zoom per row.
///     Geographic point ownership follows the emitted binary64 tile edges,
///     with west-inclusive/east-exclusive longitude and
///     north-inclusive/south-exclusive latitude ties.
///
/// Returns
/// -------
/// CellArray of Tile
///     One tile per input coordinate.
///
/// Raises
/// ------
/// GeometryError
///     If the input is scalar, zoom is invalid, or coordinate columns have
///     different lengths.
/// InvalidGeometryError
///     If coordinates are non-finite or leave the lon/lat domain, or a
///     latitude is outside the square Web Mercator tile grid (±85.051129°).
///
/// See Also
/// --------
/// Tile : Build a single tile.
///
/// Examples
/// --------
/// >>> import gometry as gm
/// >>> tiles = gm.tile_cells([-105.939, -122.419], [35.687, 37.775], zoom=9)
/// >>> (len(tiles), tiles.token[0])
/// (2, '023103003')
#[pyfunction]
#[pyo3(
    signature = (values, lat = None, *, zoom),
    text_signature = "(values, lat=None, *, zoom)"
)]
pub(super) fn tile_cells(
    py: Python<'_>,
    values: &Bound<'_, PyAny>,
    lat: Option<&Bound<'_, PyAny>>,
    zoom: &Bound<'_, PyAny>,
) -> PyResult<PyCellArray> {
    dispatch_grid_cell_array(
        py,
        values,
        lat,
        zoom,
        GridKind::Tile,
        "Tile",
        "zoom",
        |value| CellArrayError::depth(value, "tile zoom", "zoom", 0, i64::from(TILE_MAX_ZOOM)),
        |lon, lat, zoom| {
            let cell = Tile::from_lonlat(lon, lat, zoom).ok_or_else(|| {
                CellArrayError::InvalidGeometry(format!(
                    "latitude {lat} is outside the square Web Mercator tile grid ±{TILE_MAX_LATITUDE} degrees"
                ))
            })?;
            Ok(PyTile { cell })
        },
    )
}

/// Return the deepest single tile containing a geometry or lon/lat bounds.
///
/// Ascends from the northwest corner until the tile's closed rectangle
/// contains the complete query. Touching a tile edge does not force a parent.
/// An antimeridian-spanning region is contained by the wrapped z0 world tile;
/// narrower tiles cannot represent both sides of the seam.
///
/// Parameters
/// ----------
/// value : Geometry, GeometryArray, or sequence of float
///     A geometry/array (non-WGS84 frames reproject), or a bare lon/lat
///     ``(minx, miny, maxx, maxy)`` bounds.
///
/// Returns
/// -------
/// Tile
///     The deepest tile whose rectangle contains the whole bounds.
///
/// Raises
/// ------
/// InvalidGeometryError
///     If the geometry is empty, coordinates leave the lon/lat domain or the
///     bounds extend beyond the square Web Mercator grid (±85.0511287798066°).
///     Unlike ``tile_cover``, a single containing tile cannot omit a pole.
/// GeometryError
///     If bare bounds are not ordered min <= max.
///
/// Examples
/// --------
/// >>> import gometry as gm
/// >>> berlin = gm.box(13.3, 52.4, 13.5, 52.6, space=gm.Space(crs=4326))
/// >>> tile = gm.tile_bounding_cell(berlin)
/// >>> (tile.zoom, tile.x, tile.y)
/// (5, 17, 10)
#[pyfunction]
pub(super) fn tile_bounding_cell(value: &Bound<'_, PyAny>) -> PyResult<PyTile> {
    let query = bounding_query_region(value)?.rectangular();
    let bounds = query.bounds;
    if !(-TILE_MAX_LATITUDE..=TILE_MAX_LATITUDE).contains(&bounds.miny()) {
        return Err(InvalidGeometryError::new_err(format!(
            "latitude {} is outside the square Web Mercator tile grid ±{TILE_MAX_LATITUDE} degrees",
            bounds.miny()
        )));
    }
    if !(-TILE_MAX_LATITUDE..=TILE_MAX_LATITUDE).contains(&bounds.maxy()) {
        return Err(InvalidGeometryError::new_err(format!(
            "latitude {} is outside the square Web Mercator tile grid ±{TILE_MAX_LATITUDE} degrees",
            bounds.maxy()
        )));
    }
    if query.crosses_antimeridian {
        return Ok(PyTile { cell: tile_root() });
    }

    // Columns own their west edge; rows increase southward and own their
    // north edge. Seeding at the south edge could start in the next row.
    let mut cell =
        Tile::from_lonlat(bounds.minx(), bounds.maxy(), TILE_MAX_ZOOM).ok_or_else(|| {
            InvalidGeometryError::new_err(format!(
                "latitude {} is outside the square Web Mercator tile grid ±{TILE_MAX_LATITUDE} degrees",
                bounds.maxy()
            ))
        })?;
    loop {
        let cell_bounds = cell.bounds();
        if cell_bounds.minx() <= bounds.minx()
            && bounds.maxx() <= cell_bounds.maxx()
            && cell_bounds.miny() <= bounds.miny()
            && bounds.maxy() <= cell_bounds.maxy()
        {
            return Ok(PyTile { cell });
        }
        if cell.z == 0 {
            return Ok(PyTile { cell: tile_root() });
        }
        cell = cell.parent_at(cell.z.wrapping_sub(1));
    }
}
