use pyo3::exceptions::PyTypeError;
use pyo3::{IntoPyObjectExt as _, PyErr};

use crate::boundary::FloatInput;
use crate::geographic::{GeographicFrame, GeographicSupportEnvelope, lonlat as geographic};
use crate::geometry::space::GeometryModel;
use crate::grid::CoverBudgetExceeded;
use crate::grid::coverer::RectCell;
use crate::py::cells::coverage_ops::{
    GridCoverError, GridSourceAdmission, SortedCells, admit_grid_geometry, planar_window,
};
use crate::py::cells::input::geometry_iterable_array;
use crate::py::cells::{Bound, GridKind, Point, Py, PyAny, PyCellArray, PyResult, Python, Shape};
use crate::py::errors::{GeometryError, InvalidGeometryError};
use crate::py::list_array::ListArray;
use crate::py::support::native_geometry_column;
use crate::{Bounds, PyGeometry, Typed, exact_geometry, expected_geometry_or_array};

/// Resolve a bounding-cell query into validated lon/lat bounds: a Geometry
/// or `GeometryArray` (grid input policy — non-WGS84 frames reproject), or a
/// bare ``(minx, miny, maxx, maxy)`` lon/lat iterable.
pub(super) fn bounding_query_bounds(value: &Bound<'_, PyAny>) -> PyResult<crate::geometry::Bounds> {
    Ok(bounding_query_region(value)?.bounds)
}

/// The complete geographic extent used by a single-cell query.
///
/// A west-of-east extent is a narrow antimeridian window, not the 358 degree
/// planar envelope.  Keeping that fact beside the bounds prevents each grid
/// family from silently choosing a different seam interpretation.
#[derive(Clone, Copy, Debug)]
pub(super) struct BoundingQueryRegion {
    pub(super) bounds: crate::geometry::Bounds,
    pub(super) crosses_antimeridian: bool,
}

impl BoundingQueryRegion {
    /// Rectangular grid cells may touch the seam but cannot straddle it.
    /// Spell an eastern endpoint as +180; a seam-only query uses the same
    /// -180 owner as the point factories.
    pub(super) fn rectangular(self) -> Self {
        let b = self.bounds;
        let (west, east) = if b.minx().to_bits() == 180.0_f64.to_bits() {
            (-180.0, if b.maxx() >= 180.0 { -180.0 } else { b.maxx() })
        } else if b.minx() > b.maxx() && b.maxx().to_bits() == (-180.0_f64).to_bits() {
            (b.minx(), 180.0)
        } else {
            return self;
        };
        Self {
            bounds: Bounds::new_raw(west, b.miny(), east, b.maxy()),
            crosses_antimeridian: false,
        }
    }
}

pub(super) fn grid_source_bounds(
    shape: &crate::geometry::Shape,
    model: GeometryModel,
) -> PyResult<Option<crate::geometry::Bounds>> {
    match model {
        GeometryModel::Spherical => crate::geometry::spherical_shape_bounds(
            shape,
            crate::geographic::GeographicFrame::crs84(),
        )
        .map_err(PyErr::from),
        // A selected complement may include both poles with no seam edge.
        // Full has no ring coordinates at all, even inside a collection.
        GeometryModel::Chart => {
            let frame = GeographicFrame::crs84();
            Ok(GeographicSupportEnvelope::try_from_shape(frame, shape)
                .map_err(crate::error::Error::from)?
                .bounds(frame))
        },
        GeometryModel::Planar
            if shape.topological_dimension() == crate::geometry::Dimension::Point =>
        {
            Ok(crate::geometry::geographic_crossing_bounds(shape))
        },
        GeometryModel::Planar => Ok(shape.bounds().map(planar_window)),
    }
}

pub(super) fn bounding_query_region(value: &Bound<'_, PyAny>) -> PyResult<BoundingQueryRegion> {
    if let Some(geometry) = exact_geometry(value) {
        let admitted = admit_grid_geometry(geometry)?;
        let shape = admitted.shape.as_ref();
        let model = admitted.frame.model();
        let bounds = grid_source_bounds(shape, model)?;
        let crosses_antimeridian = bounds.is_some_and(|bounds| bounds.minx() > bounds.maxx());
        return bounds.map_or_else(
            || {
                Err(InvalidGeometryError::new_err(
                    "bounding cell requires a non-empty geometry",
                ))
            },
            |bounds| {
                Ok(BoundingQueryRegion {
                    bounds,
                    crosses_antimeridian,
                })
            },
        );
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
        let shape = result?;
        let bounds = grid_source_bounds(&shape, model)?;
        let crosses_antimeridian = bounds.is_some_and(|bounds| bounds.minx() > bounds.maxx());
        return bounds.map_or_else(
            || {
                Err(InvalidGeometryError::new_err(
                    "bounding cell requires a non-empty geometry",
                ))
            },
            |bounds| {
                Ok(BoundingQueryRegion {
                    bounds,
                    crosses_antimeridian,
                })
            },
        );
    }
    let values = match crate::float_values_exact(
        value.py(),
        value,
        "bounds",
        FloatInput::Parameter,
        4,
        |got| GeometryError::new_err(format!("bounds must contain exactly 4 values, got {got}")),
    ) {
        Ok(values) => values,
        Err(error)
            if error.is_instance_of::<PyTypeError>(value.py())
                && !crate::has_iter_protocol(value) =>
        {
            return Err(PyTypeError::new_err(
                "expected a Geometry, GeometryArray, or (minx, miny, maxx, maxy) bounds",
            ));
        },
        Err(error) => return Err(error),
    };
    if let [minx, miny, maxx, maxy] = values.as_slice() {
        if !(minx <= maxx && miny <= maxy) {
            return Err(GeometryError::new_err(
                "bounds must be ordered (minx <= maxx, miny <= maxy)",
            ));
        }
        geographic::validate_lonlat_xy(*minx, *miny)?;
        geographic::validate_lonlat_xy(*maxx, *maxy)?;
        return Ok(BoundingQueryRegion {
            bounds: Bounds::new_raw(*minx, *miny, *maxx, *maxy),
            crosses_antimeridian: false,
        });
    }
    Err(PyTypeError::new_err(
        "expected a Geometry, GeometryArray, or (minx, miny, maxx, maxy) bounds",
    ))
}

/// Scalar/array coverage dispatch shared by all four grid families.
///
/// A scalar returns a flat cell array. An array returns one ragged cell row per
/// input geometry; missing source rows remain missing ListArray rows.
pub(crate) fn grid_cover_dispatch<'py>(
    py: Python<'py>,
    geom: &Bound<'py, PyAny>,
    kind: GridKind,
    max_cells: Option<usize>,
    build: impl Fn(&PyGeometry, Option<usize>) -> Result<Vec<u64>, GridCoverError>
    + Send
    + pyo3::marker::Ungil,
) -> PyResult<Py<PyAny>> {
    grid_cover_dispatch_inner(
        py,
        geom,
        kind,
        max_cells,
        None::<fn(Point) -> Option<u64>>,
        build,
    )
}

/// Overlap covers may fail from distinct proven Chart or Planar contacts.
///
/// This is an error-only proof before whole-image admission, not a partial cover.
/// Other rules enter the ordinary dispatcher without this capability.
pub(in crate::py::cells) fn grid_overlap_cover_dispatch<'py>(
    py: Python<'py>,
    geom: &Bound<'py, PyAny>,
    kind: GridKind,
    max_cells: Option<usize>,
    containing_cell: impl Fn(Point) -> Option<u64> + Send + pyo3::marker::Ungil,
    build: impl Fn(&PyGeometry, Option<usize>) -> Result<Vec<u64>, GridCoverError>
    + Send
    + pyo3::marker::Ungil,
) -> PyResult<Py<PyAny>> {
    grid_cover_dispatch_inner(py, geom, kind, max_cells, Some(containing_cell), build)
}

fn grid_cover_dispatch_inner<'py>(
    py: Python<'py>,
    geom: &Bound<'py, PyAny>,
    kind: GridKind,
    max_cells: Option<usize>,
    containing_cell: Option<impl Fn(Point) -> Option<u64> + Send + pyo3::marker::Ungil>,
    build: impl Fn(&PyGeometry, Option<usize>) -> Result<Vec<u64>, GridCoverError>
    + Send
    + pyo3::marker::Ungil,
) -> PyResult<Py<PyAny>> {
    let operation = match kind {
        GridKind::H3Cell => "h3_cover",
        GridKind::S2Cell => "s2_cover",
        GridKind::Tile => "tile_cover",
        GridKind::GeohashCell => "geohash_cover",
    };
    if let Some(geometry) = exact_geometry(geom) {
        let geometry = geometry.clone();
        let result = py.detach(move || {
            geometry.reject_curves(operation)?;
            let admission = match GridSourceAdmission::new(&geometry.frame) {
                Ok(admission) => admission,
                Err(error) => return Err(GridCoverError::Native(error)),
            };
            let admitted = if let Some(containing_cell) = &containing_cell {
                admission.admit_geometry_with_witnesses(&geometry, max_cells, containing_cell)
            } else {
                admission.admit_geometry(&geometry)
            };
            admitted
                .and_then(|admitted| build(&admitted, max_cells))
                .map(|coverage| PyCellArray::from_ids(kind, coverage))
        });
        return result?.into_py_any(py);
    }
    let array = match native_geometry_column(geom)? {
        Some(column) => Some(column.array().clone()),
        None => geometry_iterable_array(geom)?,
    };
    let Some(array) = array else {
        return Err(expected_geometry_or_array());
    };
    let missing = array.missing().cloned();
    let groups = py.detach(move || {
        let admission = match GridSourceAdmission::new_for_array(&array) {
            Ok(admission) => admission,
            Err(error) => return Err(GridCoverError::Native(error)),
        };
        let result = if let Some(containing_cell) = &containing_cell
            && max_cells.is_some()
            && admission.needs_continuum_witnesses(&array)
        {
            // Continuum admission and coverage advance together so a proved
            // failure precedes later source errors. Point columns and maps
            // needing no witnesses retain batch execution/prefix recovery.
            let rows = array.logical_rows().map(|row| match row {
                crate::geometry::storage::LogicalRow::Missing { .. } => Ok(None),
                crate::geometry::storage::LogicalRow::Present { logical, row } => {
                    crate::geometry::GeometryErrorKind::reject_curves(
                        row.extended_kind(),
                        operation,
                    )
                    .and_then(|()| row.with_shape(Clone::clone))
                    .map(|shape| Some(PyGeometry::with_frame(shape, array.frame.clone())))
                    .map_err(|error| GridCoverError::NativeRow {
                        row: logical,
                        error,
                    })
                },
            });
            cover_array_rows_with_admission(
                rows,
                max_cells,
                |geometry, remaining| {
                    admission.admit_geometry_with_witnesses(&geometry, remaining, containing_cell)
                },
                build,
            )
        } else {
            admission
                .admit_array_shapes(&array, Some(operation))
                .and_then(|shapes| {
                    let admitted =
                        shapes
                            .into_iter()
                            .enumerate()
                            .map(|(logical, shape)| match shape {
                                Err(error) => Err(error),
                                Ok(None) => Ok(None),
                                Ok(Some(shape)) => {
                                    GridSourceAdmission::geometry_in_wgs84(shape, &array.frame)
                                        .map(Some)
                                        .map_err(|error| error.at_row(logical))
                                },
                            });
                    cover_array_rows(admitted, max_cells, build)
                })
        }?;
        let (ids, offsets) = result.finish();
        ListArray::from_cell_flat(kind, ids, offsets, missing).map_err(GridCoverError::from)
    });
    groups?.into_py_any(py)
}

fn cover_array_rows(
    admitted: impl ExactSizeIterator<Item = Result<Option<PyGeometry>, GridCoverError>>,
    max_cells: Option<usize>,
    build: impl Fn(&PyGeometry, Option<usize>) -> Result<Vec<u64>, GridCoverError>,
) -> Result<crate::CsrBuilder<u64>, GridCoverError> {
    cover_array_rows_with_admission(admitted, max_cells, |geometry, _| Ok(geometry), build)
}

fn cover_array_rows_with_admission(
    rows: impl ExactSizeIterator<Item = Result<Option<PyGeometry>, GridCoverError>>,
    max_cells: Option<usize>,
    admit: impl Fn(PyGeometry, Option<usize>) -> Result<PyGeometry, GridCoverError>,
    build: impl Fn(&PyGeometry, Option<usize>) -> Result<Vec<u64>, GridCoverError>,
) -> Result<crate::CsrBuilder<u64>, GridCoverError> {
    let mut produced = 0_usize;
    let mut out = crate::CsrBuilder::with_capacity(0, rows.len());
    for (logical, geometry) in rows.enumerate() {
        let ids = match geometry? {
            None => Vec::new(),
            Some(geometry) => {
                let remaining = remaining_cover_budget(produced, max_cells)?;
                let geometry = admit(geometry, remaining).map_err(|error| error.at_row(logical))?;
                // Scalar factories reject empty sources, but an array retains
                // row alignment. Both this row and a missing row have an empty
                // CSR window; Groups validity distinguishes their meanings.
                if geometry.shape.is_empty() {
                    Vec::new()
                } else {
                    if remaining == Some(0) {
                        return Err(GridCoverError::Budget(CoverBudgetExceeded::new(
                            max_cells.expect("finite budget"),
                        )));
                    }
                    let ids = build(&geometry, remaining).map_err(|error| error.at_row(logical))?;
                    produced = checked_cover_batch_len(produced, ids.len(), max_cells)?;
                    ids
                }
            },
        };
        out.push_row(ids)?;
    }
    Ok(out)
}

fn checked_cover_batch_len(
    produced: usize,
    row_len: usize,
    max_cells: Option<usize>,
) -> Result<usize, CoverBudgetExceeded> {
    let produced = produced.saturating_add(row_len);
    crate::grid::ensure_cover_budget(produced, max_cells)?;
    Ok(produced)
}

fn remaining_cover_budget(
    produced: usize,
    max_cells: Option<usize>,
) -> Result<Option<usize>, CoverBudgetExceeded> {
    max_cells
        .map(|limit| {
            limit
                .checked_sub(produced)
                .ok_or_else(|| CoverBudgetExceeded::new(limit))
        })
        .transpose()
}

/// Dissolve a rectangular-grid coverage into one Chart-space outline
/// (shared cell edges removed). Single-part results collapse to a plain
/// `Polygon`.
pub(super) fn coverage_to_polygon(shapes: &[Shape]) -> Result<Typed, super::CellArrayError> {
    if shapes.is_empty() {
        return Err(super::CellArrayError::Geometry(
            "a coverage needs at least one cell to dissolve into a polygon".to_owned(),
        ));
    }
    let dissolved = Shape::union_all(shapes, crate::geometry::Strictness::Lenient)?;
    let shape = match dissolved {
        Shape::MultiPolygon(polygons) if polygons.len() == 1 => {
            Shape::Polygon(polygons.into_iter().next().expect("one polygon"))
        },
        shape @ (Shape::Point(_)
        | Shape::MultiPoint(_)
        | Shape::LineString(_)
        | Shape::MultiLineString(_)
        | Shape::Polygon(_)
        | Shape::MultiPolygon(_)
        | Shape::GeometryCollection(_)
        | Shape::Empty(..)) => shape,
        crate::geometry::Shape::Extended(extended) => {
            return Err(crate::geometry::GeometryErrorKind::curve_or_surface(
                "this operation",
                extended.kind(),
            )
            .into());
        },
    };
    Ok(super::grid_outline::publish_chart_grid_union(
        shape,
        "grid coverage",
    )?)
}

/// Topology-driven dissolve for a uniform-depth rect-grid coverage (geohash /
/// tiles): an edge is interior iff the cell across it is in the set, so only
/// outline edges are emitted and fully-interior cells cost no geometry. Returns
/// `None` to defer to the union fallback — for a mixed-depth set (where
/// same-depth adjacency can't cancel) or a degenerate outline. `cells` is
/// sorted by `C`'s `Ord` (every coverage constructor sorts), so membership is a
/// binary search. The antimeridian and geohash pole rows are emitted as
/// boundary edges (`edge_neighbors` returns `None` there), so the Chart
/// polygonizer splits the outline at ±180 / closes the lat=±90 edge without a
/// special case.
pub(super) fn rect_dissolve<C: RectCell>(
    cells: &SortedCells<C>,
) -> Result<Option<Typed>, super::CellArrayError> {
    let Some(first) = cells.as_slice().first() else {
        return Ok(None);
    };
    let depth = first.depth();
    if !cells.as_slice().iter().all(|cell| cell.depth() == depth) {
        return Ok(None);
    }
    // Four corners per in-memory cell cannot overflow `usize`.
    let mut outline = Vec::with_capacity(cells.as_slice().len().wrapping_mul(4));
    for cell in cells.as_slice() {
        let bounds = cell.bounds();
        // CCW corners: (minx,miny) -> (maxx,miny) -> (maxx,maxy) -> (minx,maxy).
        let corners = [
            Point::new_raw_xy(bounds.minx(), bounds.miny()),
            Point::new_raw_xy(bounds.maxx(), bounds.miny()),
            Point::new_raw_xy(bounds.maxx(), bounds.maxy()),
            Point::new_raw_xy(bounds.minx(), bounds.maxy()),
        ];
        // edge_neighbors() is [south, east, north, west], matching the cyclic
        // corner pairs, including the closing north-west -> south-west edge.
        let [south_west, south_east, north_east, north_west] = corners;
        let closed_corners = [south_west, south_east, north_east, north_west, south_west];
        for (neighbor, endpoints) in cell
            .edge_neighbors()
            .into_iter()
            .zip(closed_corners.array_windows::<2>())
        {
            let interior =
                neighbor.is_some_and(|across| cells.as_slice().binary_search(&across).is_ok());
            if !interior {
                outline.push(crate::geometry::CoordSeq::try_from_points(endpoints)?);
            }
        }
    }
    Ok(super::grid_outline::polygonize_chart_outline(outline)?)
}

/// Dissolve present geohash or tile cells from `CellArray.to_polygon`.
///
/// The caller already skipped missing rows and may pass an arbitrary logical
/// selection. Sort and dedup for topology membership, then [`rect_dissolve`]
/// runs the uniform-depth edge-cancel pass. Mixed-depth, degenerate, or
/// empty-outline sets fall back to the antimeridian-aware boundary union.
/// Empty input reaches `coverage_to_polygon`, which raises the documented
/// `GeometryError`.
pub(super) fn rect_cells_to_polygon<C: RectCell>(
    cells: Vec<C>,
) -> Result<Typed, super::CellArrayError> {
    let cells = SortedCells::new(cells);
    if let Some(typed) = rect_dissolve(&cells)? {
        return Ok(typed);
    }
    let shapes = cells
        .as_slice()
        .iter()
        .map(|cell| {
            let shape = crate::geometry::geographic_bounds_to_shape(
                cell.bounds(),
                crate::geographic::GeographicFrame::crs84(),
            )?;
            shape
                .split_antimeridian()
                .map_err(super::CellArrayError::from)
        })
        .collect::<Result<Vec<_>, super::CellArrayError>>()?;
    coverage_to_polygon(&shapes)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::geometry::space::Space;

    #[test]
    fn grouped_cover_budget_is_cumulative_and_overflow_safe() {
        let limit = crate::grid::GRID_MAX_CELLS;
        assert_eq!(
            checked_cover_batch_len(limit - 1, 1, Some(limit)).expect("at budget"),
            limit
        );
        let over = checked_cover_batch_len(limit, 1, Some(limit))
            .expect_err("combined rows exceed budget");
        assert!(over.to_string().contains("max_cells"));
        // Unlimited: no rejection even for a huge cumulative count.
        assert_eq!(
            checked_cover_batch_len(usize::MAX - 1, 1, None).expect("unlimited"),
            usize::MAX
        );
    }

    #[test]
    fn remaining_row_budget_shrinks_without_capping_unlimited_batches() {
        assert_eq!(remaining_cover_budget(3, Some(5)).unwrap(), Some(2));
        assert_eq!(remaining_cover_budget(5, Some(5)).unwrap(), Some(0));
        assert_eq!(remaining_cover_budget(usize::MAX, None).unwrap(), None);
        let over = remaining_cover_budget(6, Some(5)).expect_err("produced past the cap");
        assert!(over.to_string().contains("max_cells"));
    }

    #[test]
    fn first_row_budget_beats_later_invalid_latitude() {
        let admitted = vec![
            Ok(Some(crate::PyGeometry::wgs84(
                crate::geometry::Shape::Point(crate::geometry::Point::new_raw_xy(13.4, 52.5)),
            ))),
            Ok(Some(crate::PyGeometry::wgs84(
                crate::geometry::Shape::Point(crate::geometry::Point::new_raw_xy(0.0, 95.0)),
            ))),
        ];
        let error = cover_array_rows(admitted.into_iter(), Some(1), |_, _| Ok(vec![0, 1]))
            .err()
            .expect("row 0 must exhaust max_cells before row 1 lonlat");
        let GridCoverError::Budget(budget) = error else {
            panic!("expected budget error, got {error:?}");
        };
        assert!(budget.to_string().contains("max_cells"), "{budget}");
    }

    #[test]
    fn later_row_domain_after_successful_row_retains_geographic_diagnostic() {
        let array = crate::PyGeometryArray::packed_points(
            crate::geometry::CoordSeq::try_from_vecs(vec![13.4, 0.0], vec![52.5, 95.0], None, None)
                .unwrap(),
            Space::default(),
        )
        .unwrap();
        let admission = GridSourceAdmission::new(&array.frame).unwrap();
        let rows = admission
            .admit_array_shapes(&array, None)
            .expect("batch admission returns indexed row errors");
        let error = rows[1].as_ref().expect_err("row 1 invalid latitude");
        let GridCoverError::Row { row, error } = error else {
            panic!("expected row-native lonlat error, got {error:?}");
        };
        assert_eq!(*row, 1);
        let GridCoverError::Geographic(diagnostic) = error.as_ref() else {
            panic!("expected geographic lonlat error, got {error:?}");
        };
        assert_eq!(diagnostic.location.coordinate, 0);
        assert_eq!(diagnostic.native.x, 0.0);
        assert_eq!(diagnostic.native.y, 95.0);
        assert!(matches!(
            diagnostic.source,
            crate::geographic::GeographicError::LatitudeOutOfRange { value: 95.0 }
        ));
    }

    #[test]
    fn missing_and_empty_present_rows_are_empty_groups() {
        let rows = cover_array_rows(
            vec![
                Ok(Some(crate::PyGeometry::wgs84(
                    crate::geometry::Shape::empty_polygon(),
                ))),
                Ok(None),
                Ok(Some(crate::PyGeometry::wgs84(
                    crate::geometry::Shape::Point(crate::geometry::Point::new_raw_xy(1.0, 2.0)),
                ))),
            ]
            .into_iter(),
            None,
            |_, _| Ok(vec![7]),
        )
        .expect("empty and missing are groups");
        assert_eq!(rows.finish(), (vec![7], vec![0, 0, 0, 1]));
    }
}
