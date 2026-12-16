use crate::geometry::space::GeometryModel;
use crate::geometry::{CoordSeq, Dimension, Shape};
use crate::grid::cell::GridCell;
use crate::grid::cell_set::compact_with_floor;
use crate::grid::s2::bounding;
use crate::grid::s2::cell::Cell as S2GeomCell;
use crate::grid::s2::cellid::{CellId, S2Level};
use crate::grid::s2::projection::MAX_LEVEL as S2_MAX_LEVEL;
use crate::py::cells::coverage_ops::{
    GridCoverError, GridSourceAdmission, SortedCells, admit_grid_geometry,
};
use crate::py::cells::engine::grid_source_bounds;
use crate::py::cells::grid_outline::{
    full_spherical_outline, polygonize_spherical_outline, union_spherical_shapes,
};
use crate::py::cells::s2::parse::{S2LevelBudget, S2TargetCells, parse_s2_target_cells};
use crate::py::cells::s2::{PyS2Cell, parse_s2_adaptive_budget, parse_s2_fixed_budget, register};
use crate::py::cells::{
    Bound, CellArrayError, CellRule, GeometryError, GridKind, Py, PyAny, PyCellArray, PyResult,
    Python, bounding_query_bounds, coverage_ops, dispatch_grid_cell_array, grid_cover_dispatch,
    parse_error, pyfunction,
};
use crate::py::support::native_geometry_column;
use crate::{PyGeometry, Typed};
/// Build S2 cells from points, coordinate rows, or parallel lon/lat columns.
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
/// level : int or sequence of int
///     S2 cell level (0-30; finer at higher values). A scalar broadcasts to
///     every row; an array supplies one level per row.
///
/// Returns
/// -------
/// CellArray of S2Cell
///     One cell per input coordinate.
///
/// Raises
/// ------
/// GeometryError
///     If ``level`` is out of range or every argument is scalar.
/// InvalidGeometryError
///     If a coordinate is non-finite or columns differ in length.
///
/// See Also
/// --------
/// S2Cell : Build a single cell.
/// s2_cover : Cover a geometry with S2 cells.
///
/// Examples
/// --------
/// >>> import gometry as gm
/// >>> len(gm.s2_cells([21.0, 22.0], [52.0, 53.0], level=10))
/// 2
#[pyfunction]
#[pyo3(
    signature = (values, lat = None, *, level),
    text_signature = "(values, lat=None, *, level)"
)]
pub(crate) fn s2_cells(
    py: Python<'_>,
    values: &Bound<'_, PyAny>,
    lat: Option<&Bound<'_, PyAny>>,
    level: &Bound<'_, PyAny>,
) -> PyResult<PyCellArray> {
    dispatch_grid_cell_array(
        py,
        values,
        lat,
        level,
        GridKind::S2Cell,
        "S2Cell",
        "level",
        |value| {
            let depth =
                CellArrayError::depth(value, "S2 level", "level", 0, i64::from(S2_MAX_LEVEL))?;
            Ok(S2Level::try_new(depth).expect("validated S2 level fits its domain"))
        },
        |lon, lat, level| {
            Ok(PyS2Cell {
                cell: CellId::from_lonlat(lon, lat).leaf_parent(level),
            })
        },
    )
}

#[expect(
    clippy::used_underscore_items,
    reason = "the leading underscore is the Python convention for a module-private helper, and pickle stores these names in its stream, so the name is a wire contract rather than a Rust style choice"
)]
/// Rebuild a pickled S2Cell from its 64-bit id (internal; see
/// ``S2Cell.__reduce__``).
#[pyfunction]
pub(crate) fn _unpickle_s2_cell_v1(
    #[pyo3(from_py_with = crate::strict_u64)] id: u64,
) -> PyResult<PyS2Cell> {
    CellId::from_raw(id)
        .map(|cell| PyS2Cell { cell })
        .ok_or_else(|| {
            parse_error(
                format!("invalid S2 cell id {id}"),
                crate::error::ParseFormat::S2,
            )
        })
}

/// Return the deepest S2 cell that **provably** contains a geometry's lon/lat bounding box.
///
/// Sibling-consistent with ``geohash_bounding_cell`` / ``tile_bounding_cell`` /
/// ``h3_bounding_cell``: non-point inputs collapse to their lon/lat envelope,
/// including the selected interior and spherical arc extrema. A Planar segment
/// uses its whole literal longitude span, not the shorter arc between its ends.
/// The deepest cell that can be proven to cover that rectangle is returned.
/// Near cell boundaries the result may be one level coarser than the theoretical
/// deepest (always containing). A single point yields its exact level-30 leaf;
/// a multipoint uses its bounding box (same path as any multi-vertex region —
/// not a leaf-LCA of the vertices alone). Regions that span multiple cube faces
/// have no single containing cell and raise.
///
/// Parameters
/// ----------
/// value : Geometry, GeometryArray, or sequence of float
///     A geometry/array (non-WGS84 frames reproject), or a bare lon/lat
///     ``(minx, miny, maxx, maxy)`` bounds.
///
/// Returns
/// -------
/// S2Cell
///     The deepest cell that provably contains the geometry's bounding box;
///     near boundaries may be coarser than theoretical deepest (always
///     containing).
///
/// Raises
/// ------
/// InvalidGeometryError
///     If the geometry is empty or coordinates leave the lon/lat domain.
/// GeometryError
///     If no single S2 cell contains the bounds, or bare bounds are not
///     ordered min <= max.
///
/// Examples
/// --------
/// >>> import gometry as gm
/// >>> berlin = gm.box(13.3, 52.4, 13.5, 52.6, space=gm.Space(crs=4326))
/// >>> gm.s2_bounding_cell(berlin).level
/// 8
#[pyfunction]
pub(crate) fn s2_bounding_cell(value: &Bound<'_, PyAny>) -> PyResult<PyS2Cell> {
    use crate::exact_geometry;
    use crate::py::errors::InvalidGeometryError;

    // Kernel routes single-point → L30 leaf and multi-point/region → R18 bbox.
    if let Some(geometry) = exact_geometry(value) {
        let admitted = admit_grid_geometry(geometry)?;
        let shape = admitted.shape.as_ref();
        if shape.is_empty() {
            return Err(InvalidGeometryError::new_err(
                "bounding cell requires a non-empty geometry",
            ));
        }
        return bounding_source(shape, admitted.frame.model());
    }
    if let Some(column) = native_geometry_column(value)? {
        let array = column.array().clone();
        let model = array.frame.model();
        let result = value.py().detach(move || {
            let admission = match GridSourceAdmission::new_for_array(&array) {
                Ok(admission) => admission,
                Err(error) => return Err(GridCoverError::Native(error)),
            };
            admission.admit_bounding_collection(&array)
        });
        let collection = result?;
        return bounding_source(&collection, model);
    }
    let bounds = bounding_query_bounds(value)?;
    bounding_cell_result(bounding::bounding_cell_bbox(bounds))
}

fn bounding_source(shape: &Shape, model: GeometryModel) -> PyResult<PyS2Cell> {
    // A Full member contributes no vertices. Resolve selected support before
    // counting coordinates, or Full plus one point looks like a lone site.
    if shape.topological_dimension() != Dimension::Point {
        let bounds = grid_source_bounds(shape, model)?;
        return bounding_cell_result(bounds.and_then(bounding::bounding_cell_bbox));
    }
    bounding_cell_result(bounding::bounding_cell(shape))
}

fn bounding_cell_result(cell: Option<CellId>) -> PyResult<PyS2Cell> {
    cell.map(|cell| PyS2Cell { cell }).ok_or_else(|| {
        GeometryError::new_err(
            "no single S2 cell contains the bounds (they span multiple face cells)",
        )
    })
}

/// Dissolve S2 cell boundaries using the shared spherical topology owner.
pub(crate) fn s2_dissolve(cells: &[CellId]) -> Result<Typed, CellArrayError> {
    // S2 descendants tile their parent. Remove covered descendants in cell
    // space before decoding corners, but retain the supplied outline levels
    // for cells without a present ancestor.
    let cells = compact_with_floor(cells.to_vec(), S2_MAX_LEVEL);
    let cells = cells.as_slice();
    let Some(first) = cells.first() else {
        return Err(CellArrayError::Geometry(
            "a coverage needs at least one cell to dissolve into a polygon".to_owned(),
        ));
    };
    let space = <CellId as GridCell>::geometry_space()?;
    if let [only] = cells {
        let shape = S2GeomCell::from_id(*only).boundary_shape()?;
        return Ok(Typed(PyGeometry::with_frame(shape, space)));
    }
    let level = first.level();
    if !cells.iter().all(|cell| cell.level() == level) {
        // Unequal-depth neighbors share partial edges, so ID adjacency cannot
        // cancel their outline without the spherical overlay owner.
        let shapes = cells
            .iter()
            .map(|cell| S2GeomCell::from_id(*cell).boundary_shape())
            .collect::<Result<Vec<_>, _>>()?;
        return Ok(union_spherical_shapes(&shapes, space)?);
    }
    // At one level, descendant-range and CellId order are the same.
    let is_member = |cell: CellId| cells.binary_search(&cell).is_ok();
    let mut outline = Vec::with_capacity(cells.len().saturating_mul(2));
    let mut outside = None;
    for &cell in cells {
        let [first, second, third, fourth] = S2GeomCell::from_id(cell).vertices_lonlat();
        let edges = [[first, second], [second, third], [third, fourth], [
            fourth, first,
        ]];
        for (neighbor, [start, end]) in cell.edge_neighbors().into_iter().zip(edges) {
            if is_member(neighbor) {
                continue;
            }
            if outside.is_none() {
                outside = Some(S2GeomCell::from_id(neighbor).center_lonlat());
            }
            outline.push(CoordSeq::try_from_points(&[start, end])?);
        }
    }
    match outside {
        Some(outside) => Ok(polygonize_spherical_outline(outline, outside, space)?),
        None => Ok(full_spherical_outline(space)?),
    }
}

/// Cover a geometry with fixed-level or adaptively refined S2 cells.
///
/// Omit ``level`` to adapt refinement to ``target_cells`` and the optional
/// level range. Supplying ``level`` fixes the output depth; non-default
/// adaptive controls cannot be combined with it.
///
/// Coverage tests the geometry after WGS 84 normalization. It is not a
/// complete filter for independently assigned point IDs. Use `SpatialIndex`
/// in the source Space to find matching rows.
///
/// Parameters
/// ----------
/// geom : Geometry, GeometryArray, or iterable of Geometry or None
///     Geometry to cover (WGS84 lon/lat or projected). An array or iterable
///     returns one group per input row; ``None`` produces a missing group and
///     a present empty geometry produces an empty group.
///
/// level : int, optional
///     Fixed S2 cell level (``0``-``30``; finer at higher values). The level is
///     never coarsened to fit the output cap. Omit it for adaptive refinement.
///
/// target_cells : int, default 8
///     Approximate adaptive refinement target; the minimum admissible cover
///     can exceed this value.
///
/// min_level : int or None, default None
///     Coarsest adaptive S2 level allowed; omission uses level ``0``.
///
/// max_level : int or None, default None
///     Finest adaptive S2 level allowed; omission uses level ``30``.
///
/// level_mod : {1, 2, 3}, default 1
///     Restrict adaptive output levels to increments from ``min_level``.
///
/// cell_rule : {'within', 'center', 'overlap', 'bbox'}, default 'overlap'
///     Select cells wholly inside, cells whose center is covered, all cells
///     touching the geometry (including the boundary), or cells meeting a
///     part's envelope (split at the antimeridian), respectively.
///
/// max_cells : int or None, default 1000000
///     Hard cap on returned cells, applied cumulatively across array groups.
///     In fixed-level mode an insufficient cap raises; adaptive mode may
///     coarsen only within its requested level range. Pass ``None`` for an
///     unlimited cover.
///
/// Returns
/// -------
/// CellArray or ListArray of CellArray
///     A scalar returns its coverage; an array returns one cell group per row.
///
/// Raises
/// ------
/// GeometryError
///     If the geometry, level, or a coverage parameter is invalid, if fixed
///     and non-default adaptive controls are combined, or if the cover exceeds
///     ``max_cells``.
/// InvalidGeometryError
///     If a scalar geometry is empty or coordinates leave the lon/lat domain.
///
/// See Also
/// --------
/// s2_cells : Build S2 cells from lon/lat columns.
/// s2_cover : Cover with fixed or adaptive levels.
///
/// Examples
/// --------
/// >>> import gometry as gm
/// >>> p = gm.Point(-122.4194, 37.7749, space=gm.Space(crs=4326))
/// >>> cov = gm.s2_cover(p, level=12)
/// >>> cell = cov[0]
/// >>> assert cell is not None
/// >>> (len(cov), cell.token)
/// (1, '8085809')
#[pyfunction]
#[pyo3(
    signature = (geom, level = None, *, target_cells = S2TargetCells::Default, min_level = None, max_level = None, level_mod = 1, cell_rule = CellRule::Overlap, max_cells = Some(1_000_000)),
    text_signature = "(geom, level=None, *, target_cells=8, min_level=None, max_level=None, level_mod=1, cell_rule='overlap', max_cells=1000000)"
)]
pub(crate) fn s2_cover(
    py: Python<'_>,
    geom: &Bound<'_, PyAny>,
    #[pyo3(from_py_with = crate::strict_optional_i64)] level: Option<i64>,
    #[pyo3(from_py_with = parse_s2_target_cells)] target_cells: S2TargetCells,
    #[pyo3(from_py_with = crate::strict_optional_i64)] min_level: Option<i64>,
    #[pyo3(from_py_with = crate::strict_optional_i64)] max_level: Option<i64>,
    #[pyo3(from_py_with = crate::strict_i64)] level_mod: i64,
    cell_rule: CellRule,
    #[pyo3(from_py_with = coverage_ops::parse_max_cells)] max_cells: Option<usize>,
) -> PyResult<Py<PyAny>> {
    let budget = if let Some(level) = level {
        if !target_cells.is_default(py)?
            || min_level.is_some()
            || max_level.is_some()
            || level_mod != 1
        {
            return Err(GeometryError::new_err(
                "fixed S2 level cannot be combined with adaptive cover controls",
            ));
        }
        parse_s2_fixed_budget(level, max_cells)?
    } else {
        parse_s2_adaptive_budget(
            py,
            target_cells,
            min_level.unwrap_or(0),
            max_level.unwrap_or(30),
            level_mod,
            max_cells,
        )?
    };
    s2_cover_with_budget(py, geom, budget, cell_rule)
}

fn s2_cover_with_budget(
    py: Python<'_>,
    geom: &Bound<'_, PyAny>,
    budget: S2LevelBudget,
    cell_rule: CellRule,
) -> PyResult<Py<PyAny>> {
    grid_cover_dispatch(
        py,
        geom,
        GridKind::S2Cell,
        budget.max_cells,
        |geometry, effective_max_cells| {
            let effective_budget = S2LevelBudget {
                max_cells: effective_max_cells,
                ..budget
            };
            let cells = register::build_coverage(geometry, effective_budget, cell_rule)?;
            Ok(coverage_ops::collect_cover_ids(
                SortedCells::from_sorted(cells)
                    .into_vec()
                    .into_iter()
                    .map(CellId::raw),
            ))
        },
    )
}
