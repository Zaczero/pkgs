//! Grid factory and rectangular-grid cell-array helpers.
use pyo3::prelude::*;

use crate::error::{Error, ResourceError};
use crate::geographic::{
    GeographicDiagnostic, GeographicFrame, GeographicViewError, ScalarGeographicView,
    lonlat as geographic,
};
use crate::geometry::space::GeometryModel;
use crate::geometry::storage::{
    ArrayRows, GeometryArrayStorage, LogicalRow, PackedStorage, StorageLayout, ValidityMask,
};
use crate::geometry::{GeometryKind, Shape, SpaceShapeTransform, TopologyDomain};
use crate::grid::cell::{HierarchicalCell, RectGridCell};
use crate::grid::coverer::{self, RectCoverRule};
use crate::grid::source_query::GridSourceOwner;
use crate::grid::{CoverBudgetExceeded, CoverError, normalize_grid_source};
use crate::py::cells::CellRule;
use crate::py::errors;
use crate::py::errors::{GeometryError, InvalidGeometryError};
use crate::{PyGeometry, PyGeometryArray, Space, crs, crs_arc};

/// Canonical `Ord` order and uniqueness for geometric cell-set operations.
///
/// This is deliberately separate from hierarchical normalization, which uses
/// each grid's descendant range-key order.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct SortedCells<C>(Vec<C>);

impl<C: Ord> SortedCells<C> {
    pub(crate) fn new(mut cells: Vec<C>) -> Self {
        if !cells.array_windows::<2>().all(|[a, b]| a < b) {
            cells.sort_unstable();
            cells.dedup();
        }
        Self(cells)
    }

    pub(crate) fn from_sorted(cells: Vec<C>) -> Self {
        // Producers use this fast path only after proving strict order, but
        // keep the boundary total so a future producer cannot ship an invalid
        // SortedCells value in release builds.
        if !cells.array_windows::<2>().all(|[a, b]| a < b) {
            return Self::new(cells);
        }
        Self(cells)
    }

    pub(crate) fn into_vec(self) -> Vec<C> {
        self.0
    }

    pub(crate) fn as_slice(&self) -> &[C] {
        &self.0
    }
}

pub(crate) trait RectCoverSpec {
    type Cell: RectGridCell + HierarchicalCell;

    fn roots() -> Vec<Self::Cell>;
    fn id(cell: &Self::Cell) -> u64;
}

/// Native cover-factory error. Converted to `PyErr` only after the detach
/// closure drops membership geometry, working shapes, and prior cell rows.
#[derive(Debug)]
pub(crate) enum GridCoverError {
    Native(Error),
    NativeRow { row: usize, error: Error },
    Row { row: usize, error: Box<Self> },
    Budget(CoverBudgetExceeded),
    Empty(&'static str),
    EmptyPoint,
    Type,
    TileLatitude(f64),
    Geographic(Box<GeographicDiagnostic>),
    H3Capacity,
}

impl From<Error> for GridCoverError {
    fn from(error: Error) -> Self {
        Self::Native(error)
    }
}

impl From<ResourceError> for GridCoverError {
    fn from(error: ResourceError) -> Self {
        Self::Native(error.into())
    }
}

impl From<CoverError> for GridCoverError {
    fn from(error: CoverError) -> Self {
        match error {
            CoverError::Preparation(error) => Self::Native(error),
            CoverError::Budget(error) => Self::Budget(error),
        }
    }
}

impl From<CoverBudgetExceeded> for GridCoverError {
    fn from(error: CoverBudgetExceeded) -> Self {
        Self::Budget(error)
    }
}

impl From<GeographicViewError> for GridCoverError {
    fn from(error: GeographicViewError) -> Self {
        Self::Geographic(error)
    }
}

impl From<GridCoverError> for PyErr {
    fn from(error: GridCoverError) -> Self {
        grid_cover_error_py(error)
    }
}

fn grid_cover_error_py(error: GridCoverError) -> PyErr {
    match error {
        GridCoverError::Native(error) => error.into(),
        GridCoverError::NativeRow { row, error } => crate::note_array_row(error.into(), row),
        GridCoverError::Row { row, error } => {
            crate::note_array_row(grid_cover_error_py(*error), row)
        },
        GridCoverError::Budget(error) => cover_budget_err(error),
        GridCoverError::Empty(label) => empty_coverage_err(label),
        GridCoverError::EmptyPoint => {
            InvalidGeometryError::new_err("cannot build a cell for an empty Point")
        },
        GridCoverError::Type => errors::geometry_type_err("expected Point geometry"),
        GridCoverError::TileLatitude(lat) => InvalidGeometryError::new_err(format!(
            "latitude {lat} is outside the square Web Mercator tile grid ±85.05112878 degrees"
        )),
        GridCoverError::Geographic(diagnostic) => {
            let error = geographic::geographic_admission_error(&diagnostic);
            drop(diagnostic);
            error.into()
        },
        GridCoverError::H3Capacity => {
            GeometryError::new_err("H3 coverage traversal exceeded its representable capacity")
        },
    }
}

impl GridCoverError {
    pub(crate) fn at_row(self, row: usize) -> Self {
        Self::Row {
            row,
            error: Box::new(self),
        }
    }
}

/// One grid operation's source admission plan.
///
/// CRS-free coordinates are already admitted WGS84 lon/lat and therefore have
/// no invented frame or transform plan. Tagged coordinates use the complete
/// source [`Space`] to build one shape transform to OGC:CRS84, retaining the
/// source model and runtime snapshot. Planar coordinates keep their literal
/// longitude spellings; Chart and Spherical coordinates use their canonical
/// geographic aliases before grid classification.
pub(crate) struct GridSourceAdmission {
    transformer: Option<SpaceShapeTransform>,
}

impl GridSourceAdmission {
    pub(crate) fn new(frame: &Space) -> crate::error::Result<Self> {
        let Some(_) = frame.crs_ref() else {
            return Ok(Self { transformer: None });
        };
        let target_frame = crate::Frame::new(Some(crs_arc("OGC:CRS84")), None)?;
        let target = Space::new(target_frame, frame.model())?;
        let transformer =
            SpaceShapeTransform::new(frame, target, crs::TransformOptions::default(), None, false)?;
        Ok(Self {
            transformer: Some(transformer),
        })
    }

    pub(crate) fn new_for_array(array: &PyGeometryArray) -> crate::error::Result<Self> {
        let has_present = array.len() != 0
            && array
                .missing()
                .is_none_or(|missing| missing.present_count() != 0);
        if has_present {
            Self::new(&array.frame)
        } else {
            Ok(Self { transformer: None })
        }
    }

    /// Whether this array can need selected-continuum budget witnesses.
    ///
    /// Admitted point columns, exact identities and CRS-free input retain their
    /// existing batch admission. This uses only retained storage/plan metadata.
    pub(crate) fn needs_continuum_witnesses(&self, array: &PyGeometryArray) -> bool {
        array.storage().uniform_kind() != Some(crate::geometry::GeometryKind::Point)
            && self
                .transformer
                .as_ref()
                .is_some_and(|transformer| !transformer.exactly_representable_identity())
    }

    fn transform_shapes(
        transformer: &SpaceShapeTransform,
        source_rows: &[(usize, Shape)],
    ) -> Result<Vec<Shape>, GridCoverError> {
        let shapes = source_rows.iter().map(|(_, shape)| shape.clone()).collect();
        let rows = ArrayRows::admit(
            std::sync::Arc::new(GeometryArrayStorage::Mixed(shapes)),
            None,
            StorageLayout::LogicalRows,
        )?;
        let transformed = transformer
            .transform_rows(&rows)
            .map_err(|failure| match failure {
                crate::error::BatchError::Batch(error) => GridCoverError::Native(error),
                crate::error::BatchError::Row { row, error } => GridCoverError::NativeRow {
                    row: source_rows
                        .get(row)
                        .map(|(logical, _)| *logical)
                        .expect("shape transform row belongs to the admitted source rows"),
                    error,
                },
            })?;
        transformed
            .logical_rows()
            .map(|row| match row {
                LogicalRow::Present { logical, row } => {
                    row.with_shape(Clone::clone)
                        .map_err(|error| GridCoverError::NativeRow {
                            row: source_rows
                                .get(logical)
                                .map(|(source, _)| *source)
                                .expect("transformed row belongs to the admitted source rows"),
                            error,
                        })
                },
                LogicalRow::Missing { .. } => {
                    unreachable!("the staged transform source has no missing rows")
                },
            })
            .collect()
    }

    fn normalize_shape_for_model(
        shape: &Shape,
        model: GeometryModel,
    ) -> Result<Shape, GridCoverError> {
        let normalized = if model == GeometryModel::Planar {
            shape.clone()
        } else {
            normalize_grid_source(shape)
        };
        crate::geographic::admit_coordinates(GeographicFrame::crs84(), &normalized)?;
        if model == GeometryModel::Chart {
            ScalarGeographicView::try_new(GeographicFrame::crs84(), &normalized)?;
        }
        Ok(normalized)
    }

    pub(crate) fn geometry_in_wgs84(
        shape: Shape,
        source_space: &Space,
    ) -> Result<PyGeometry, GridCoverError> {
        let frame = crate::Frame::new(Some(crs_arc("OGC:CRS84")), None)?;
        let space = Space::new(frame, source_space.model())?;
        Ok(PyGeometry::with_frame(shape, space))
    }

    pub(crate) fn admit_geometry(
        self,
        geometry: &PyGeometry,
    ) -> Result<PyGeometry, GridCoverError> {
        let shape = if let Some(transformer) = &self.transformer {
            transformer.transform(geometry.shape.shape())?
        } else {
            geometry.shape.shape().clone()
        };
        let normalized = Self::normalize_shape_for_model(&shape, geometry.frame.model())?;
        Self::geometry_in_wgs84(normalized, &geometry.frame)
    }

    /// Admit one row, allowing exact selected points to prove an overlap budget.
    ///
    /// Cell identities are deduplicated within the row. The caller supplies the
    /// remaining operation-wide allowance; no allocation uses that upper bound.
    /// A policy restart discards this provisional set. Insufficient evidence
    /// continues the same held Source preparation and never publishes a prefix.
    pub(crate) fn admit_geometry_with_witnesses(
        &self,
        geometry: &PyGeometry,
        remaining: Option<usize>,
        containing_cell: &impl Fn(crate::Point) -> Result<u64, GridCoverError>,
    ) -> Result<PyGeometry, GridCoverError> {
        use std::ops::ControlFlow;

        let model = geometry.frame.model();
        // This proof uses only written original endpoints. If even their
        // occurrence count fits, a witness pass cannot establish exhaustion.
        let witness_budget = remaining.filter(|&remaining| {
            self.transformer.is_some()
                && !crate::geometry::ShapeCountQuery::default()
                    .coordinates_at_most(geometry.shape.shape(), remaining)
        });
        let shape = if let (Some(transformer), Some(remaining)) =
            (&self.transformer, witness_budget)
        {
            match transformer.transform_with_geometry_witnesses(geometry.shape.shape(), || {
                let mut cells = std::collections::BTreeSet::new();
                move |point| {
                    let cell = Self::normalize_shape_for_model(&Shape::Point(point), model)
                        .and_then(|shape| match shape {
                            Shape::Point(point) => containing_cell(point),
                            Shape::MultiPoint(_)
                            | Shape::LineString(_)
                            | Shape::MultiLineString(_)
                            | Shape::Polygon(_)
                            | Shape::MultiPolygon(_)
                            | Shape::GeometryCollection(_)
                            | Shape::Empty(..) => {
                                unreachable!("point normalization preserves its kind")
                            },
                            crate::geometry::Shape::Extended(extended) => {
                                Err(crate::geometry::GeometryErrorKind::curve_or_surface(
                                    "this operation",
                                    extended.kind(),
                                )
                                .into())
                            },
                        });
                    match cell {
                        Err(error) => ControlFlow::Break(error),
                        Ok(cell) => {
                            cells.insert(cell);
                            if cells.len() > remaining {
                                ControlFlow::Break(GridCoverError::Budget(
                                    CoverBudgetExceeded::new(remaining),
                                ))
                            } else {
                                ControlFlow::Continue(())
                            }
                        },
                    }
                }
            })? {
                ControlFlow::Break(error) => return Err(error),
                ControlFlow::Continue(shape) => shape,
            }
        } else if let Some(transformer) = &self.transformer {
            transformer.transform(geometry.shape.shape())?
        } else {
            geometry.shape.shape().clone()
        };
        let normalized = Self::normalize_shape_for_model(&shape, model)?;
        Self::geometry_in_wgs84(normalized, &geometry.frame)
    }

    /// Stage shapes in logical row order. Covers supply their operation name
    /// and require simple features; bounding-cell queries use true bounds instead.
    pub(crate) fn admit_array_shapes(
        self,
        array: &PyGeometryArray,
        cover_operation: Option<&str>,
    ) -> Result<Vec<Result<Option<Shape>, GridCoverError>>, GridCoverError> {
        let present_count = array
            .missing()
            .map_or_else(|| array.len(), ValidityMask::present_count);
        let mut source_rows = Vec::with_capacity(present_count);
        let mut rejected = None;
        for row in array.row_operation().present_rows() {
            let logical = row.logical();
            if let Some(operation) = cover_operation
                && let Err(error) = crate::geometry::GeometryErrorKind::reject_curves(
                    row.row().extended_kind(),
                    operation,
                )
            {
                // Admit the valid prefix; its cover can fail before this row.
                rejected = Some((logical, error));
                break;
            }
            let shape =
                row.row()
                    .with_shape(Clone::clone)
                    .map_err(|error| GridCoverError::NativeRow {
                        row: logical,
                        error,
                    })?;
            source_rows.push((logical, shape));
        }
        let mut output = Vec::with_capacity(array.len());
        output.resize_with(array.len(), || Ok(None));
        if let Some((row, error)) = rejected {
            *output
                .get_mut(row)
                .expect("source logical row fits admission output") =
                Err(GridCoverError::NativeRow { row, error });
        }
        let model = array.frame.model();
        let mut transformed = if let Some(transformer) = &self.transformer
            && !source_rows.is_empty()
        {
            match Self::transform_shapes(transformer, &source_rows) {
                Ok(transformed) => Some(transformed.into_iter()),
                Err(GridCoverError::NativeRow { row, error }) => {
                    let rank = source_rows
                        .iter()
                        .position(|(logical, _)| *logical == row)
                        .expect("transform failure row came from the source batch");
                    let source_prefix = source_rows
                        .get(..rank)
                        .expect("transform failure rank belongs to source rows");
                    let prefix = Self::transform_shapes(transformer, source_prefix)?;
                    for ((logical, _), shape) in source_prefix.iter().zip(prefix) {
                        *output
                            .get_mut(*logical)
                            .expect("source logical row fits admission output") =
                            Self::normalize_shape_for_model(&shape, model)
                                .map(Some)
                                .map_err(|error| error.at_row(*logical));
                    }
                    *output
                        .get_mut(row)
                        .expect("transform failure row fits admission output") =
                        Err(GridCoverError::NativeRow { row, error });
                    return Ok(output);
                },
                Err(error) => return Err(error),
            }
        } else {
            None
        };
        for (logical, source) in source_rows {
            let shape = transformed.as_mut().map_or(source, |shapes| {
                shapes.next().expect("one transformed shape per source row")
            });
            *output
                .get_mut(logical)
                .expect("source logical row fits admission output") =
                Self::normalize_shape_for_model(&shape, model)
                    .map(Some)
                    .map_err(|error| error.at_row(logical));
        }
        Ok(output)
    }

    pub(crate) fn admit_bounding_collection(
        self,
        array: &PyGeometryArray,
    ) -> Result<Shape, GridCoverError> {
        let mut parts = Vec::new();
        for shape in self.admit_array_shapes(array, None)? {
            if let Some(shape) = shape?
                && !shape.is_empty()
            {
                parts.push(shape);
            }
        }
        match parts.len() {
            0 => Err(crate::geometry::GeometryErrorKind::message(
                "bounding cell requires a non-empty geometry",
            )
            .into()),
            1 => Ok(parts.pop().expect("one shape")),
            _ => Ok(Shape::geometry_collection(parts)?),
        }
    }

    pub(crate) fn admit_point_columns(
        array: &PyGeometryArray,
    ) -> Result<(Vec<f64>, Vec<f64>), GridCoverError> {
        // The direct packed lane already guarantees one coordinate per present
        // row. A view over mixed storage proves that from its visible rows,
        // never from unselected shapes or missing-row placeholders.
        if !matches!(
            array.storage(),
            GeometryArrayStorage::Packed(PackedStorage::Points { .. })
        ) {
            for row in array.row_owner().logical_rows() {
                if let LogicalRow::Present { logical, row } = row {
                    if row.kind() != GeometryKind::Point {
                        return Err(GridCoverError::Type.at_row(logical));
                    }
                    if row.is_empty() {
                        return Err(GridCoverError::EmptyPoint.at_row(logical));
                    }
                }
            }
        }
        let admission = Self::new_for_array(array)?;
        let present_count = array
            .missing()
            .map_or_else(|| array.len(), ValidityMask::present_count);
        let mut xs = Vec::with_capacity(present_count);
        let mut ys = Vec::with_capacity(present_count);
        let transformed = admission
            .transformer
            .as_ref()
            .map(|transformer| transformer.transform_rows(array.row_owner()))
            .transpose()
            .map_err(|failure| match failure {
                crate::error::BatchError::Batch(error) => GridCoverError::Native(error),
                crate::error::BatchError::Row { row, error } => {
                    GridCoverError::NativeRow { row, error }
                },
            })?;
        // The point-array kernel retains source height, gathers, missing rows and
        // target admission. Only the completed geographic XY leaves this owner.
        let rows = transformed.as_ref().unwrap_or_else(|| array.row_owner());
        for row in rows.logical_rows() {
            if let LogicalRow::Present { logical, row } = row {
                let point = row.point().ok_or(GridCoverError::Type)?;
                geographic::validate_lonlat_xy(point.x, point.y).map_err(|error| {
                    GridCoverError::NativeRow {
                        row: logical,
                        error,
                    }
                })?;
                xs.push(point.x);
                ys.push(point.y);
            }
        }
        Ok((xs, ys))
    }
}

impl Drop for GridSourceAdmission {
    fn drop(&mut self) {
        // Internal grid operations own this reprojection. Consume its
        // execution diagnostic when the admission operation ends, including
        // native errors and early returns; it is never a public warning.
        if let Some(execution) = self
            .transformer
            .as_ref()
            .and_then(SpaceShapeTransform::execution)
        {
            drop(execution.take_diagnostic());
        }
    }
}

/// Admit one scalar grid source at its internal operation boundary.
pub(crate) fn admit_grid_geometry(geometry: &PyGeometry) -> PyResult<PyGeometry> {
    let admission = GridSourceAdmission::new(&geometry.frame).map_err(PyErr::from)?;
    admission.admit_geometry(geometry).map_err(PyErr::from)
}

pub(crate) fn collect_cover_ids(values: impl IntoIterator<Item = u64>) -> Vec<u64> {
    values.into_iter().collect()
}

/// Build canonical cell ids from one admitted selected source. The working
/// shape is consumed only by bbox-window construction; callers own source and
/// tile-domain admission before this operation.
pub(crate) fn build_rect_coverage_ids<S>(
    membership: &PyGeometry,
    cover_shape: &Shape,
    depth: u8,
    cell_rule: CellRule,
    max_cells: Option<usize>,
) -> Result<Vec<u64>, GridCoverError>
where
    S: RectCoverSpec,
{
    let domain = crate::geometry::topology_domain(&membership.frame)?;
    if cell_rule == CellRule::Bbox {
        let windows = if let TopologyDomain::Spherical(frame) = domain {
            spherical_envelope_windows(membership.shape.as_ref(), frame)?
        } else {
            envelope_windows(cover_shape)
        };
        let covered = coverer::cover_windows(&windows, S::roots(), depth, max_cells)?;
        return Ok(SortedCells::from_sorted(collect_cover_ids(
            covered.into_iter().map(|cell| S::id(&cell)),
        ))
        .into_vec());
    }
    let owner = GridSourceOwner::build(membership.shape.as_ref(), domain)?;
    let mut query = owner.query()?;
    let rule = match cell_rule {
        CellRule::Overlap => RectCoverRule::Overlap,
        CellRule::Within => RectCoverRule::Within,
        CellRule::Center => RectCoverRule::Center,
        CellRule::Bbox => unreachable!("bbox covers its envelope windows under overlap"),
    };
    if rule == RectCoverRule::Within && !query.has_area() {
        return Ok(Vec::new());
    }
    let covered = coverer::cover(&mut query, rule, S::roots(), depth, max_cells)?;
    Ok(SortedCells::from_sorted(collect_cover_ids(
        covered.into_iter().map(|cell| S::id(&cell)),
    ))
    .into_vec())
}

/// Bounds each spherical source component using its selected normal-arc support.
///
/// Seam-crossing longitude intervals become two ordered CRS84 windows; Full
/// and pole-enclosing support retain their full-longitude bounds.
pub(crate) fn spherical_envelope_windows(
    source: &Shape,
    frame: GeographicFrame,
) -> Result<Vec<crate::geometry::Bounds>, GridCoverError> {
    let mut windows = Vec::new();
    let half_period = frame.longitude().half_period();
    source.try_for_each_first_component(&mut |component| {
        if let Some(bounds) = crate::geometry::spherical_shape_bounds(&component.to_shape(), frame)?
        {
            if bounds.minx() > bounds.maxx() {
                windows.push(crate::geometry::Bounds::new_raw(
                    bounds.minx(),
                    bounds.miny(),
                    half_period,
                    bounds.maxy(),
                ));
                windows.push(crate::geometry::Bounds::new_raw(
                    -half_period,
                    bounds.miny(),
                    bounds.maxx(),
                    bounds.maxy(),
                ));
            } else {
                windows.push(bounds);
            }
        }
        Ok::<_, Error>(())
    })?;
    Ok(windows)
}

/// Shared error and source-normalization helpers for grid factories.
pub(crate) fn empty_coverage_err(label: &str) -> PyErr {
    InvalidGeometryError::new_err(format!("{label} coverage requires a non-empty geometry"))
}

/// Convert a covering cell-budget overflow into the Python `GeometryError`
/// (the shared boundary mapping for every grid's `cover(...)` factory).
pub(crate) fn cover_budget_err(err: CoverBudgetExceeded) -> PyErr {
    errors::resource_limit_error(err.to_string(), "output_limit", "max_cells", err.limit)
}

/// Admit a positive integer-index output bound, or `None` for unlimited output.
///
/// A bound beyond representable output is nonbinding, not a requested allocation.
/// Compare at Python precision before narrowing; integer-provider errors propagate.
/// Pyfunction signatures own the omitted default.
pub(crate) fn parse_max_cells(value: &Bound<'_, PyAny>) -> PyResult<Option<usize>> {
    if value.is_none() {
        return Ok(None);
    }
    let integer = crate::py_index_object("max_cells", value)?;
    if integer.le(0)? {
        let error = errors::parameter_error("max_cells must be greater than zero", "max_cells");
        drop(error.value(value.py()).setattr("value", &integer));
        return Err(error);
    }
    if integer.gt(usize::MAX)? {
        Ok(None)
    } else {
        integer.extract().map(Some)
    }
}

pub(crate) fn cover_working_shape(frame: &Space, lonlat: &Shape) -> Result<Shape, GridCoverError> {
    let domain = crate::geometry::topology_domain(frame)?;
    // Cell membership observes XY only; this temporary working image never
    // publishes source ordinates.
    let lonlat = lonlat.force_2d()?;
    if let TopologyDomain::Chart(frame) = domain
        && crate::geometry::crosses_antimeridian_in_frame(&lonlat, frame)
    {
        Ok(lonlat.split_antimeridian_in_frame(frame)?)
    } else {
        Ok(lonlat)
    }
}

/// Derive the XY working image used for Chart bounds and tile-domain admission.
///
/// Non-bbox membership classification uses the admitted source's model-specific
/// query instead of this temporary shape.
pub(crate) fn coverage_factory_shapes(
    geometry: &PyGeometry,
    label: &'static str,
) -> Result<Shape, GridCoverError> {
    let shape = geometry.shape.as_ref();
    if shape.is_empty() {
        return Err(GridCoverError::Empty(label));
    }
    // `membership_geometry` is the admitted WGS84 source. Derive the working
    // image from that frame, never from the caller's pre-reprojection frame:
    // a projected source may become antimeridian-crossing only after this
    // conversion.
    cover_working_shape(&geometry.frame, shape)
}

/// The lon/lat windows `cell_rule='bbox'` covers: the envelope of every
/// atomic component of the admitted working shape, split in two where it
/// wraps the antimeridian. A Full member contributes the complete world
/// window. One merged envelope would flood the ground between distant parts,
/// and the band behind a seam split, with unrelated cells.
pub(crate) fn envelope_windows(cover_shape: &Shape) -> Vec<crate::geometry::Bounds> {
    if cover_shape.has_full_polygon() {
        return vec![crate::geometry::Bounds::new_raw(-180.0, -90.0, 180.0, 90.0)];
    }
    let mut windows = Vec::new();
    cover_shape
        .try_for_each_first_component(&mut |component| {
            let Some(bounds) = component.to_shape().bounds() else {
                return Ok(());
            };
            let (west, south, east, north) =
                (bounds.minx(), bounds.miny(), bounds.maxx(), bounds.maxy());
            if west > east {
                windows.push(crate::geometry::Bounds::new_raw(west, south, 180.0, north));
                windows.push(crate::geometry::Bounds::new_raw(-180.0, south, east, north));
            } else {
                windows.push(bounds);
            }
            Ok::<_, std::convert::Infallible>(())
        })
        .expect("component windows cannot fail");
    windows
}

/// [`envelope_windows`] as query shapes, for grids whose cells are not lon/lat
/// rectangles and so cover the windows under `'overlap'`.
pub(crate) fn envelope_window_shapes(cover_shape: &Shape) -> Result<Vec<Shape>, GridCoverError> {
    let windows = envelope_windows(cover_shape);
    let mut shapes = Vec::with_capacity(windows.len());
    for window in windows {
        shapes.push(bounds_query_shape(window)?);
    }
    Ok(shapes)
}

fn bounds_query_shape(bounds: crate::geometry::Bounds) -> crate::error::Result<Shape> {
    crate::geometry::geographic_bounds_chart(bounds, crate::geographic::GeographicFrame::crs84())
}

#[cfg(test)]
mod tests {
    use super::{GeometryModel, GridCoverError, GridSourceAdmission, SortedCells};
    use crate::crs::frame;
    use crate::error::ErrorKind;
    use crate::geographic::{GeographicFrame, ScalarGeographicView};
    use crate::geometry::space::Space;
    use crate::geometry::{CoordSeq, GeometryErrorKind, LineSeq, Point, Shape};
    use crate::grid::CoverError;
    use crate::{PyGeometry, PyGeometryArray, crs_arc};

    #[test]
    fn envelope_windows_preserve_distinct_occurrences_and_reduce_shared_owners() {
        fn line(west: f64, east: f64) -> Shape {
            Shape::LineString(
                LineSeq::segment(Point::new_raw_xy(west, 0.0), Point::new_raw_xy(east, 0.0))
                    .expect("valid test line"),
            )
        }

        let source = Shape::geometry_collection(vec![line(-5.0, -4.0), line(4.0, 5.0)])
            .expect("distinct envelope components");
        let mut expanded = Vec::new();
        source.for_each_component(&mut |component| {
            if let Some(bounds) = component.to_shape().bounds() {
                expanded.push(bounds);
            }
        });
        assert_eq!(super::envelope_windows(&source), expanded);

        let mut shared = line(-5.0, -4.0);
        for _ in 0..9 {
            shared = Shape::geometry_collection(vec![shared.clone(), shared])
                .expect("shared collection node");
        }
        let mut occurrences = 0;
        shared.for_each_component(&mut |_| occurrences += 1);
        assert_eq!(occurrences, 1 << 9);
        let mut first_owner_components = 0;
        shared
            .try_for_each_first_component(&mut |_| {
                first_owner_components += 1;
                Ok::<_, std::convert::Infallible>(())
            })
            .expect("component traversal cannot fail");
        assert_eq!(first_owner_components, 2);
        assert_eq!(super::envelope_windows(&shared).len(), 2);
    }

    #[test]
    fn canonicalizes_shuffled_duplicates() {
        let cells = SortedCells::new(vec![3, 1, 3, 2, 1]);
        assert_eq!(cells.as_slice(), &[1, 2, 3]);
    }

    #[test]
    fn preserves_already_canonical_input() {
        let cells = SortedCells::new(vec![1, 2, 3]);
        assert_eq!(cells.as_slice(), &[1, 2, 3]);
    }

    #[test]
    fn from_sorted_canonicalizes_an_invalid_producer() {
        let cells = SortedCells::from_sorted(vec![3, 1, 3, 2]);
        assert_eq!(cells.as_slice(), &[1, 2, 3]);
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native PROJ FFI")]
    fn scalar_empty_is_empty_coverage() {
        let geometry = crate::PyGeometry::wgs84(Shape::empty_polygon());
        let admission = GridSourceAdmission::new(&geometry.frame).unwrap();
        let admitted = admission.admit_geometry(&geometry).unwrap();
        let error = super::coverage_factory_shapes(&admitted, "H3").expect_err("empty scalar");
        assert!(matches!(error, GridCoverError::Empty("H3")), "{error:?}");
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native PROJ FFI")]
    fn invalid_lonlat_is_reported_by_geographic_admission() {
        let geometry = crate::PyGeometry::wgs84(Shape::Point(Point::new_raw_xy(0.0, 95.0)));
        let admission = GridSourceAdmission::new(&geometry.frame).unwrap();
        let error = admission
            .admit_geometry(&geometry)
            .expect_err("out of domain");
        let GridCoverError::Native(error) = error else {
            panic!("expected native coordinate admission error, got {error:?}");
        };
        assert!(matches!(
            error.kind(),
            ErrorKind::Geometry(GeometryErrorKind::Invalid(_))
        ));
        assert!(
            error
                .to_string()
                .contains("invalid longitude/latitude (0, 95)"),
            "{error}"
        );
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native PROJ FFI")]
    fn spherical_source_space_reaches_grid_classification() {
        let space = Space::new(
            crate::Frame::new(Some(crs_arc("EPSG:4326")), None).unwrap(),
            GeometryModel::Spherical,
        )
        .unwrap();
        let geometry =
            PyGeometry::with_frame(Shape::Point(Point::new_raw_xy(10.0, 20.0)), space.clone());
        let admitted = GridSourceAdmission::new(&geometry.frame)
            .unwrap()
            .admit_geometry(&geometry)
            .unwrap();
        assert_eq!(admitted.frame.model(), GeometryModel::Spherical);
        assert_eq!(admitted.frame.crs_str(), Some("OGC:CRS84"));
        assert_eq!(admitted.shape.shape(), geometry.shape.shape());

        let array =
            PyGeometryArray::from_shapes(vec![geometry.shape.shape().clone()], space).unwrap();
        let rows = GridSourceAdmission::new_for_array(&array)
            .unwrap()
            .admit_array_shapes(&array, None)
            .unwrap();
        let Some(Shape::Point(point)) = rows[0].as_ref().unwrap() else {
            panic!("the admitted point row remains present");
        };
        assert_eq!((point.x, point.y), (10.0, 20.0));
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native PROJ FFI")]
    fn point_column_admission_uses_physical_height_and_reports_missing_height_by_row() {
        let space = Space::planar(crate::Frame::Crs(frame::crs_arc_static("EPSG:4978")));
        // WGS84 geocentric coordinates of longitude0, geodetic latitude45,
        // height0. Suppressing source Z would instead yield latitude0.
        let point = Point::new_raw_axes(
            4_517_590.878_848_932,
            0.0,
            crate::geometry::ZOrdinate(Some(4_487_348.408_865_919)),
            crate::geometry::MOrdinate(None),
        );
        let array = PyGeometryArray::from_shapes(vec![Shape::Point(point)], space.clone()).unwrap();
        let (x, y) = GridSourceAdmission::admit_point_columns(&array).unwrap();
        assert_eq!(x, [0.0]);
        // This covers rounded metre inputs and binary64 geocentric inversion.
        assert!((y[0] - 45.0).abs() < 1.0e-10);

        let missing = PyGeometryArray::from_shapes(
            vec![Shape::Point(Point::new_raw_xy(point.x, point.y))],
            space,
        )
        .unwrap();
        let failure = GridSourceAdmission::admit_point_columns(&missing).unwrap_err();
        let GridCoverError::NativeRow { row, error } = failure else {
            panic!("missing physical height must retain its logical row: {failure:?}");
        };
        assert_eq!(row, 0);
        assert!(
            matches!(
                error.kind(),
                ErrorKind::Crs(crate::crs::CrsError::Transform { from, .. })
                    if from.as_ref() == "EPSG:4978"
            ) && error.to_string().contains("present physical Z"),
            "point-column admission retains the ordinary physical-height failure: {error:?}"
        );
    }

    #[rstest::rstest]
    #[case::unwrapped_segment(&[0.0, 360.0])]
    #[case::written_waypoints(&[0.0, 90.0, 180.0, 270.0, 360.0])]
    #[cfg_attr(miri, ignore = "Miri cannot execute native PROJ FFI")]
    fn source_error_prefix_keeps_the_literal_planar_bank(#[case] longitude: &[f64]) {
        let line = |points: &[Point]| {
            Shape::LineString(LineSeq::try_new(CoordSeq::try_from_points(points).unwrap()).unwrap())
        };
        let points = longitude
            .iter()
            .map(|&x| Point::new_raw_xy(x, 0.0))
            .collect::<Vec<_>>();
        let array = crate::PyGeometryArray::from_shapes(
            vec![
                line(&points),
                line(&[Point::new_raw_xy(0.0, 91.0), Point::new_raw_xy(10.0, 91.0)]),
            ],
            Space::planar(frame::Frame::Crs(frame::crs_arc_static("EPSG:4267"))),
        )
        .unwrap();
        let admission = GridSourceAdmission::new_for_array(&array).unwrap();
        let rows = admission.admit_array_shapes(&array, None).unwrap();

        let Some(prefix) = rows[0].as_ref().unwrap() else {
            panic!("the valid prefix row is present");
        };
        let Shape::LineString(prefix) = prefix else {
            panic!("the valid prefix retains its line type");
        };
        // This heightless equator lies outside the regional correction grids.
        // The geographic Planar result keeps literal longitude, including
        // separately written waypoints, when a later row fails admission.
        assert_eq!(prefix.iter().collect::<Vec<_>>(), points);
        assert!(matches!(
            rows[1].as_ref(),
            Err(GridCoverError::NativeRow { row: 1, .. })
        ));
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native PROJ FFI")]
    fn internal_admission_drop_consumes_live_transform_diagnostic() {
        let _guard = crate::crs::RUNTIME_STATE_TEST_LOCK.lock().unwrap();
        crate::crs::clear_cache();
        let geometry = crate::PyGeometry::with_frame(
            Shape::Point(Point::new_raw_xy(-104.0, 40.0)),
            Space::planar(frame::Frame::Crs(frame::crs_arc_static("EPSG:4267"))),
        );
        let admission = GridSourceAdmission::new(&geometry.frame).unwrap();
        let execution = admission
            .transformer
            .as_ref()
            .expect("tagged source has a transform")
            .execution()
            .expect("a nonidentity datum transform retains execution diagnostics");

        admission
            .transformer
            .as_ref()
            .expect("tagged source has a transform")
            .transform(geometry.shape.shape())
            .unwrap();
        assert!(execution.diagnostic().is_some());

        drop(admission);
        assert!(execution.diagnostic().is_none());
    }

    #[test]
    fn geographic_view_keeps_boxed_diagnostic() {
        let shape = Shape::Point(Point::new_raw_xy(0.0, 91.0));
        let error = ScalarGeographicView::try_new(GeographicFrame::crs84(), &shape)
            .expect_err("latitude is outside the physical axis");
        let mapped = GridCoverError::from(error);
        let GridCoverError::Geographic(diagnostic) = mapped else {
            panic!("expected geographic diagnostic, got {mapped:?}");
        };
        let message = diagnostic.to_string();
        assert!(
            message.contains("geographic shape") && message.contains("latitude 91"),
            "{message}"
        );
    }

    #[test]
    fn cover_error_preparation_is_native() {
        let error = GridCoverError::from(CoverError::Preparation(
            crate::geometry::GeometryErrorKind::message("prepared"),
        ));
        assert!(matches!(error, GridCoverError::Native(_)), "{error:?}");
    }
}
