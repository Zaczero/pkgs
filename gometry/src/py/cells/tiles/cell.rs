//! The Tile cell class and parsing helpers.
use pyo3::pymethods;
use pyo3::types::{PyAny, PyAnyMethods as _};

use crate::Typed;
use crate::curves::morton_interleave;
use crate::grid::cell::{GridCell, HierarchicalCell as _};
use crate::grid::tile::{TILE_MAX_ZOOM, Tile};
use crate::py::cells::cell_ops::{
    cell_boundary, cell_center, cell_contains, cell_descendant_count, cell_hash, cell_intersects,
    cell_neighbors_array, cell_parent, cell_reduce, cell_richcmp,
};
use crate::py::cells::{
    Bound, GridKind, Py, PyCellArray, PyResult, Python, construct_tile, pyclass, pyfunction,
};
use crate::py::errors::{ParseError, parse_error, tag_parse_format};

/// One XYZ web-mercator tile: the slippy-map ``z/x/y`` address.
///
/// Wraps the tile with typed accessors (``tile.zoom``/``x``/``y``,
/// ``tile.token``, ``tile.polygon``, ``tile.center``) and hierarchy
/// moves (``parent``/``children``/``neighbors``). The token is the Bing
/// quadkey (empty at ``z0``); the 64-bit id packs ``(zoom, Morton x/y)``
/// so sorted ids group spatial neighbors. Convert via ``Tile(value)``,
/// ``Tile(Point(...), zoom=...)``, ``Tile(lon, lat, zoom=...)``, or
/// ``Tile(x=..., y=..., zoom=...)``. Explicit tile coordinates are keyword-only.
/// Geographic point ownership follows the emitted binary64 tile boundaries,
/// with longitude west-inclusive/east-exclusive and latitude
/// north-inclusive/south-exclusive ties. This is a representational boundary
/// contract, not a claim of exact ideal-transcendental Web Mercator rounding.
#[pyclass(
    name = "Tile",
    module = "gometry",
    frozen,
    immutable_type,
    freelist = 8
)]
#[derive(Clone, Copy, Debug)]
pub(crate) struct PyTile {
    pub(crate) cell: Tile,
}

crate::heapless!(PyTile);
#[expect(
    clippy::used_underscore_items,
    reason = "the leading underscore is the Python convention for a module-private helper, and pickle stores these names in its stream, so the name is a wire contract rather than a Rust style choice"
)]
/// Rebuild a pickled Tile from its packed id (internal; see
/// ``Tile.__reduce__``).
#[pyfunction]
pub(super) fn _unpickle_tile_v1(
    #[pyo3(from_py_with = crate::strict_u64)] id: u64,
) -> PyResult<PyTile> {
    Tile::from_id(id)
        .map(|cell| PyTile { cell })
        .ok_or_else(|| {
            parse_error(
                format!("invalid tile id {id}"),
                crate::error::ParseFormat::Tile,
            )
        })
}

/// Parse a tile from an existing Tile, a packed 64-bit id, or a quadkey.
pub(crate) fn tile_arg(cell: &Bound<'_, PyAny>) -> PyResult<Tile> {
    if let Ok(cell) = cell.cast_exact::<PyTile>() {
        return Ok(cell.get().cell);
    }
    if pyo3_extra::protocol::has_non_bool_index(cell) {
        let integer = crate::py_index_object("tile id", cell)?;
        let id = integer.extract::<u64>().map_err(|_| {
            parse_error(
                "tile id must be a non-negative 64-bit integer",
                crate::error::ParseFormat::Tile,
            )
        })?;
        return Tile::from_id(id).ok_or_else(|| {
            parse_error(
                format!("invalid tile id {id}"),
                crate::error::ParseFormat::Tile,
            )
        });
    }
    let text = crate::py_text_borrow(cell, "tile must be a Tile, integer id, or string quadkey")?;
    Tile::from_quadkey(text.as_ref()).map_err(|message| {
        tag_parse_format(
            ParseError::new_err(message),
            crate::error::ParseFormat::Quadkey,
        )
    })
}

/// Shared i64 → zoom conversion (`0..=29`).
pub(crate) fn parse_tile_zoom_value(value: i64) -> PyResult<u8> {
    super::super::checked_depth(value, "tile zoom", "zoom", 0, i64::from(TILE_MAX_ZOOM))
}

/// Boundary parser for tile zoom: `0..=29` (the packed-id limit).
pub(crate) fn parse_tile_zoom(value: &Bound<'_, PyAny>) -> PyResult<u8> {
    parse_tile_zoom_value(crate::py_i64_required("zoom", value)?)
}

#[pymethods]
impl PyTile {
    /// One XYZ tile from a packed id, quadkey, lon/lat pair, point geometry,
    /// or explicit ``x=``/``y=`` tile coordinates.
    ///
    /// Parameters
    /// ----------
    /// value : Tile, int, str, float, or Point, optional
    ///     An existing tile, id, quadkey, longitude of a ``lon, lat`` pair, or
    ///     a point geometry when paired with ``zoom``.
    ///
    /// lat : float, optional
    ///     Latitude when ``value`` is a scalar longitude.
    ///
    /// zoom : int, optional
    ///     Zoom level (``0``-``29``); keyword-only, required for every
    ///     coordinate form.
    ///
    /// x, y : int, optional
    ///     Explicit tile column/row (keyword-only, with ``zoom``) — never
    ///     inferred from a positional pair, so lon/lat can't be misread as
    ///     tile coordinates.
    ///
    /// Returns
    /// -------
    /// Tile
    ///
    /// Raises
    /// ------
    /// ParseError
    ///     If ``value`` is not a valid tile id or quadkey.
    /// GeometryError
    ///     If ``zoom`` is out of range, or ``x``/``y`` is outside
    ///     ``[0, 2**zoom)``.
    /// OverflowError
    ///     If ``x`` or ``y`` does not fit in a 64-bit signed integer.
    /// InvalidGeometryError
    ///     If a scalar coordinate is non-finite or out of range.
    ///
    /// Examples
    /// --------
    /// >>> import gometry as gm
    /// >>> gm.Tile(13.4, 52.5, zoom=10).zoom
    /// 10
    #[new]
    #[pyo3(
        signature = (value = None, /, lat = None, *, zoom = None, x = None, y = None),
        text_signature = "(value=None, /, lat=None, *, zoom=None, x=None, y=None)"
    )]
    fn new(
        value: Option<&Bound<'_, PyAny>>,
        lat: Option<&Bound<'_, PyAny>>,
        zoom: Option<&Bound<'_, PyAny>>,
        x: Option<&Bound<'_, PyAny>>,
        y: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<Self> {
        construct_tile(value, lat, zoom, x, y)
    }

    /// Zoom level of this tile (``0``-``29``).
    ///
    /// Returns
    /// -------
    /// int
    #[getter]
    #[expect(
        clippy::trivially_copy_pass_by_ref,
        reason = "PyO3 exposes this immutable tile cell property through a borrowed receiver"
    )]
    fn zoom(&self) -> u8 {
        self.cell.depth()
    }

    /// The packed 64-bit tile id: zoom in the top bits, Morton-interleaved
    /// ``x``/``y`` below — sorted ids group spatial neighbors.
    ///
    /// Returns
    /// -------
    /// int
    #[getter]
    #[expect(
        clippy::trivially_copy_pass_by_ref,
        reason = "PyO3 exposes this immutable tile cell property through a borrowed receiver"
    )]
    fn id(&self) -> u64 {
        self.cell.id()
    }

    /// The Bing quadkey (one base-4 digit per zoom; empty at ``z0``).
    ///
    /// Returns
    /// -------
    /// str
    #[getter]
    #[expect(
        clippy::trivially_copy_pass_by_ref,
        reason = "PyO3 exposes this immutable tile cell property through a borrowed receiver"
    )]
    fn token(&self) -> String {
        self.cell.token()
    }

    /// Tile column (west to east).
    ///
    /// Returns
    /// -------
    /// int
    #[getter]
    #[expect(
        clippy::trivially_copy_pass_by_ref,
        reason = "PyO3 exposes this immutable tile cell property through a borrowed receiver"
    )]
    const fn x(&self) -> u32 {
        self.cell.x
    }

    /// Tile row (north to south).
    ///
    /// Returns
    /// -------
    /// int
    #[getter]
    #[expect(
        clippy::trivially_copy_pass_by_ref,
        reason = "PyO3 exposes this immutable tile cell property through a borrowed receiver"
    )]
    const fn y(&self) -> u32 {
        self.cell.y
    }

    /// The Morton (Z-order) index of ``x``/``y`` within this zoom.
    ///
    /// Returns
    /// -------
    /// int
    #[getter]
    #[expect(
        clippy::trivially_copy_pass_by_ref,
        reason = "PyO3 exposes this immutable tile cell property through a borrowed receiver"
    )]
    fn morton(&self) -> u64 {
        morton_interleave(self.cell.x, self.cell.y)
    }
}

grid_cell_common_pymethods! {
    impl PyTile {
        kind: GridKind::Tile,
        class_name: "Tile",
        depth: zoom,
        depth_name: "zoom",
        parse_depth: parse_tile_zoom,
        parse_cell: tile_arg,
        unpickle: "_unpickle_tile_v1",
        nbytes: std::mem::size_of::<u64>(),
        parent_text_signature: "($self, zoom=None)",
        children_text_signature: "($self, zoom=None)",
        neighbors_doc: "The surrounding tiles at this zoom (8, fewer at the edges), row-major from the north-west; east-west wraps the antimeridian.",
        candidate_doc: "other : Tile, int, or str",
        descendant_count_doc: "The exact descendant count.",
        parse_error_doc: "If an id or token is not a valid cell.",
        example_parent: r">>> import gometry as gm
>>> cell = gm.tile_cover(gm.Point(-122.4194, 37.7749, crs=4326), zoom=10)[0]
>>> assert cell is not None
>>> parent = cell.parent()
>>> assert parent is not None
>>> str(parent)
'023010203'
",
        example_children: r">>> import gometry as gm
>>> cell = gm.tile_cover(gm.Point(-122.4194, 37.7749, crs=4326), zoom=10)[0]
>>> assert cell is not None
>>> len(cell.children())
4
",
        example_children_count: r">>> import gometry as gm
>>> cell = gm.tile_cover(gm.Point(-122.4194, 37.7749, crs=4326), zoom=10)[0]
>>> assert cell is not None
>>> cell.children_count()
4
",
        example_contains: r">>> import gometry as gm
>>> cell = gm.tile_cover(gm.Point(-122.4194, 37.7749, crs=4326), zoom=10)[0]
>>> assert cell is not None
>>> child = cell.children()[0]
>>> assert child is not None
>>> cell.contains(child)
True
",
        example_intersects: r">>> import gometry as gm
>>> cell = gm.tile_cover(gm.Point(-122.4194, 37.7749, crs=4326), zoom=10)[0]
>>> assert cell is not None
>>> parent = cell.parent()
>>> assert parent is not None
>>> cell.intersects(parent)
True
",
        repr: tile,
        cell_int: |tile| tile.cell.id(),
    }
}
