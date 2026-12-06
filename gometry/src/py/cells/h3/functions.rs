use crate::grid::spherical_arc::H3BoundingWindow;
use crate::grid::spherical_arc::h3_boundary::h3_cell_contains_windows;
use crate::py::cells::coverage_ops::{
    GridCoverError, SortedCells, collect_cover_ids, parse_max_cells,
};
use crate::py::cells::engine::grid_overlap_cover_dispatch;
use crate::py::cells::h3::register::build_coverage;
use crate::py::cells::h3::{
    CellIndex, LatLng, PyH3Cell, Resolution, h3_cell_array, h3_resolution, parse_h3_index,
};
use crate::py::cells::{
    Bound, CellArrayError, CellRule, GeometryError, GridKind, H3_MAX_RESOLUTION, Py, PyAny,
    PyCellArray, PyResult, Python, bounding_query_region, dispatch_grid_cell_array,
    grid_cover_dispatch, h3, pyfunction,
};
use crate::py::errors::InvalidGeometryError;

/// Return all twelve H3 pentagons at one resolution.
///
/// Parameters
/// ----------
/// resolution : int
///     H3 resolution from 0 through 15.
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
    let resolution = h3::parse_h3_resolution(resolution)?;
    Ok(h3_cell_array(resolution.pentagons()))
}

/// Return the 122 resolution-zero H3 base cells.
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

/// Build H3 cells from points, coordinate rows, or parallel lon/lat columns.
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
///
/// resolution : int or sequence of int
///     H3 resolution (0-15; finer at higher values). A scalar broadcasts to
///     every row; an array supplies one resolution per row.
///
/// Returns
/// -------
/// CellArray of H3Cell
///     One cell per input coordinate.
///
/// Raises
/// ------
/// GeometryError
///     If ``resolution`` is out of range or every argument is scalar.
/// InvalidGeometryError
///     If a coordinate is non-finite or coordinate columns differ in length.
///
/// See Also
/// --------
/// H3Cell : Build a single cell.
/// h3_cover : Cover a geometry with H3 cells.
///
/// Examples
/// --------
/// >>> import gometry as gm
/// >>> cells = gm.h3_cells([-122.4, -122.3], [37.8, 37.7], resolution=7)
/// >>> (len(cells), cells.token[0])
/// (2, '87283080cffffff')
#[pyfunction]
#[pyo3(
    signature = (values, lat = None, *, resolution),
    text_signature = "(values, lat=None, *, resolution)"
)]
pub(super) fn h3_cells(
    py: Python<'_>,
    values: &Bound<'_, PyAny>,
    lat: Option<&Bound<'_, PyAny>>,
    resolution: &Bound<'_, PyAny>,
) -> PyResult<PyCellArray> {
    dispatch_grid_cell_array(
        py,
        values,
        lat,
        resolution,
        GridKind::H3Cell,
        "H3Cell",
        "resolution",
        |value| {
            let depth = CellArrayError::depth(
                value,
                "H3 resolution",
                "resolution",
                0,
                i64::from(H3_MAX_RESOLUTION),
            )?;
            Ok(Resolution::try_from(depth).expect("validated H3 resolution fits its domain"))
        },
        |lon, lat, resolution| {
            let (lon, lat) = crate::grid::canonical_lonlat(lon, lat);
            let latlng = LatLng::new(lat, lon)
                .map_err(|error| CellArrayError::Geometry(error.to_string()))?;
            Ok(PyH3Cell {
                cell: latlng.to_cell(resolution),
            })
        },
    )
}

/// Return the deepest single H3 cell containing a geometry or lon/lat bounds.
///
/// Walks a necessary ancestor path, then proves the complete region against
/// every ordered native H3 edge. Vertex ownership is not a containment proof;
/// when the finest candidate cannot be proved, a coarser proven ancestor is
/// returned.
///
/// Parameters
/// ----------
/// value : Geometry, GeometryArray, or sequence of float
///     A geometry/array (non-WGS84 frames reproject), or a bare lon/lat
///     ``(minx, miny, maxx, maxy)`` bounds.
///
/// Returns
/// -------
/// H3Cell
///     The deepest cell whose region contains the whole bounds.
///
/// Raises
/// ------
/// InvalidGeometryError
///     If the geometry is empty or coordinates leave the lon/lat domain.
/// GeometryError
///     If no single H3 cell contains the bounds, or bare bounds are not
///     ordered min <= max.
///
/// Examples
/// --------
/// >>> import gometry as gm
/// >>> berlin = gm.box(13.3, 52.4, 13.5, 52.6, space=gm.Space(crs=4326))
/// >>> gm.h3_bounding_cell(berlin).resolution
/// 2
#[pyfunction]
pub(super) fn h3_bounding_cell(value: &Bound<'_, PyAny>) -> PyResult<PyH3Cell> {
    let query = bounding_query_region(value)?;
    let bounds = query.bounds;
    let ordinary = H3BoundingWindow {
        west: bounds.minx(),
        south: bounds.miny(),
        east: bounds.maxx(),
        north: bounds.maxy(),
    };
    let (windows, window_count) = if query.crosses_antimeridian || bounds.minx() > bounds.maxx() {
        (
            [
                H3BoundingWindow {
                    west: bounds.minx(),
                    south: bounds.miny(),
                    east: 180.0,
                    north: bounds.maxy(),
                },
                H3BoundingWindow {
                    west: -180.0,
                    south: bounds.miny(),
                    east: bounds.maxx(),
                    north: bounds.maxy(),
                },
            ],
            2,
        )
    } else {
        ([ordinary, ordinary], 1)
    };
    let max_res = h3_resolution(H3_MAX_RESOLUTION)?;
    let corner_capacity = windows
        .len()
        .checked_mul(4)
        .expect("two H3 longitude windows have at most eight corners");
    let mut corners = Vec::with_capacity(corner_capacity);
    for window in windows.iter().take(window_count) {
        for (lon, lat) in [
            (window.west, window.south),
            (window.east, window.south),
            (window.east, window.north),
            (window.west, window.north),
        ] {
            corners.push(h3_corner_cell(lon, lat, max_res)?);
        }
    }
    let Some(mut candidate) = corners.first().copied() else {
        return Err(InvalidGeometryError::new_err(
            "bounding cell requires a non-empty geometry",
        ));
    };
    while corners.iter().any(|&cell| cell != candidate) {
        let current = u8::from(candidate.resolution());
        if current == 0 {
            return Err(GeometryError::new_err(
                "no single H3 cell contains the bounds (they straddle the resolution-0 grid)",
            ));
        }
        let parent_depth = current
            .checked_sub(1)
            .expect("non-root H3 corner cell has a parent resolution");
        let resolution = h3_resolution(parent_depth)?;
        for corner in &mut corners {
            *corner = corner
                .parent(resolution)
                .ok_or_else(|| GeometryError::new_err("no single H3 cell contains the bounds"))?;
        }
        candidate = *corners
            .first()
            .expect("H3 bounding-cell corner set remains nonempty");
    }
    let windows = windows
        .get(..window_count)
        .expect("H3 bounding-cell window count fits its two-slot array");
    loop {
        if h3_cell_contains_windows(candidate, windows) {
            return Ok(PyH3Cell { cell: candidate });
        }
        let current = u8::from(candidate.resolution());
        if current == 0 {
            return Err(GeometryError::new_err(
                "no single H3 cell contains the bounds (they straddle the resolution-0 grid)",
            ));
        }
        let parent_depth = current
            .checked_sub(1)
            .expect("non-root H3 candidate has a parent resolution");
        candidate = candidate
            .parent(h3_resolution(parent_depth)?)
            .ok_or_else(|| GeometryError::new_err("no single H3 cell contains the bounds"))?;
    }
}

fn h3_corner_cell(lon: f64, lat: f64, resolution: Resolution) -> PyResult<CellIndex> {
    let (lon, lat) = crate::grid::canonical_lonlat(lon, lat);
    Ok(LatLng::new(lat, lon)
        .map_err(|error| GeometryError::new_err(error.to_string()))?
        .to_cell(resolution))
}

pub(in crate::py::cells) fn h3_cell_from_xy(
    lon: f64,
    lat: f64,
    resolution: Resolution,
) -> PyResult<PyH3Cell> {
    let (lon, lat) = crate::grid::canonical_lonlat(lon, lat);
    let latlng =
        LatLng::new(lat, lon).map_err(|error| GeometryError::new_err(error.to_string()))?;
    Ok(PyH3Cell {
        cell: latlng.to_cell(resolution),
    })
}

pub(in crate::py::cells) fn h3_cell_index(cell: &Bound<'_, PyAny>) -> PyResult<CellIndex> {
    parse_h3_index(cell, |value| {
        value
            .cast_exact::<PyH3Cell>()
            .ok()
            .map(|cell| cell.get().cell)
    })
}

/// Cover a geometry with H3 cells at ``resolution``.
///
/// The result is a ``CellArray`` of cells satisfying ``cell_rule``. Keep the
/// source geometry separately and use the free ``gm.*`` predicates for exact
/// geometry questions.
///
/// Parameters
/// ----------
/// geom : Geometry, GeometryArray, or iterable of Geometry or None
///     Geometry to cover (WGS84 lon/lat or projected). An array or iterable
///     returns one group per input row; ``None`` produces a missing group and
///     a present empty geometry produces an empty group.
///
/// resolution : int
///     H3 resolution (``0``-``15``; finer at higher values).
///
/// cell_rule : {'within', 'center', 'overlap', 'bbox'}, default 'overlap'
///     Which cells to materialize, strictest to loosest. ``'within'``: only
///     cells entirely inside — cells the area fully owns. ``'center'``:
///     cells whose center is inside — unique assignment, balanced point
///     binning. ``'overlap'``: every cell touching the geometry — a
///     complete-coverage superset, the safe default for candidate keys.
///     ``'bbox'``: every cell meeting the geometry's envelope, one window per
///     part and split at the antimeridian — loosest and fastest.
///     The rule never affects the exact predicates.
///
/// max_cells : int or None, default 1000000
///     Hard cap on returned cells and retained result allocation. Discarded
///     candidates do not consume it; array calls apply it cumulatively across
///     groups. Pass ``None`` for unlimited output (bounded only by memory).
///
/// Returns
/// -------
/// CellArray or ListArray of CellArray
///     A scalar returns its coverage; an array returns one cell group per row.
///
/// Raises
/// ------
/// GeometryError
///     If the geometry, resolution, or a coverage parameter is invalid.
/// InvalidGeometryError
///     If the geometry is empty or coordinates leave the lon/lat domain.
/// ResourceLimitError
///     If the covering would exceed ``max_cells``.
///
/// See Also
/// --------
/// h3_cells : Build H3 cells from lon/lat columns.
///
/// Examples
/// --------
/// >>> import gometry as gm
/// >>> p = gm.Point(-122.4194, 37.7749, space=gm.Space(crs=4326))
/// >>> cov = gm.h3_cover(p, resolution=7)
/// >>> (len(cov), cov.token)
/// (1, ['872830828ffffff'])
#[pyfunction]
#[pyo3(
    signature = (geom, resolution, *, cell_rule = CellRule::Overlap, max_cells = crate::grid::GRID_MAX_CELLS),
    text_signature = "(geom, resolution, *, cell_rule='overlap', max_cells=1000000)"
)]
pub(super) fn h3_cover(
    py: Python<'_>,
    geom: &Bound<'_, PyAny>,
    resolution: &Bound<'_, PyAny>,
    cell_rule: CellRule,
    #[pyo3(from_py_with = parse_max_cells)] max_cells: Option<usize>,
) -> PyResult<Py<PyAny>> {
    let resolution = h3::parse_h3_resolution(resolution)?;
    let build = |geometry: &crate::PyGeometry, effective_max_cells| {
        let cells = build_coverage(geometry, resolution, cell_rule, effective_max_cells)?;
        Ok(collect_cover_ids(
            SortedCells::from_sorted(cells)
                .into_vec()
                .into_iter()
                .map(u64::from),
        ))
    };
    if cell_rule == CellRule::Overlap {
        grid_overlap_cover_dispatch(
            py,
            geom,
            GridKind::H3Cell,
            max_cells,
            |point| {
                let (longitude, latitude) = crate::grid::canonical_lonlat(point.x, point.y);
                LatLng::new(latitude, longitude)
                    .map(|point| u64::from(point.to_cell(resolution)))
                    .map_err(|error| {
                        GridCoverError::Native(crate::geometry::GeometryErrorKind::message(
                            error.to_string(),
                        ))
                    })
            },
            build,
        )
    } else {
        grid_cover_dispatch(py, geom, GridKind::H3Cell, max_cells, build)
    }
}
